//go:build integration && ci_optional && ci_batch_cephfs_kernel_mount

package cephfs_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/kernelmount"
	cephfssession "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/session"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

// The scenarios of this file compose the public kernel mount fixture with
// the existing subvolume, authorization, quota, snapshot and clone APIs.
// Every SUT is an ordinary container (busybox, or Python for an actor that
// keeps a descriptor) that receives the mounted tree through WithMount; only
// the fixtures hold Ceph credentials and mount privileges.

const kernelTenantSize = 64 << 20

// kernelTenant creates a namespace-isolated subvolume and grants access to
// it.
func kernelTenant(t *testing.T, ctx context.Context, fs *cephfs.Filesystem, name string, grants ...subvolume.AuthorizationConfig) (*subvolume.Subvolume, []*subvolume.Authorization) {
	t.Helper()
	volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: name, SizeBytes: kernelTenantSize, NamespaceIsolated: true})
	if err != nil {
		t.Fatal(err)
	}
	var out []*subvolume.Authorization
	for _, config := range grants {
		grant, err := volume.Authorize(ctx, config)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, grant)
	}
	return volume, out
}

// radosDigest reads the first object of inode (hex) from the grant's data
// pool namespace with the administrator's RADOS client and returns its
// SHA-256: an oracle independent of every CephFS client.
func radosDigest(t *testing.T, ctx context.Context, admin testcontainers.Container, grant *subvolume.Authorization, inode string) string {
	t.Helper()
	return harness.ExecOutput(t, ctx, admin, "sh", "-c", `rados -p "$1" -N "$2" get "$3" - | sha256sum | cut -d' ' -f1`, "sh", grant.DataPool, grant.PoolNamespace, inode+".00000000")
}

// writeMountPayload writes a 1 MiB payload of seed through the consumer and
// returns its SHA-256 and the file's inode in hex.
func writeMountPayload(t *testing.T, ctx context.Context, consumer testcontainers.Container, name, seed string) (string, string) {
	t.Helper()
	code, out := mountConsumerRun(t, ctx, consumer, mountPayloadScript(name, seed))
	fields := strings.Fields(out)
	if code != 0 || len(fields) != 2 {
		t.Fatalf("the consumer's write of %s exited %d: %s", name, code, out)
	}
	return fields[0], fields[1]
}

func consumerDigest(t *testing.T, ctx context.Context, consumer testcontainers.Container, name string) string {
	t.Helper()
	code, out := mountConsumerRun(t, ctx, consumer, `sha256sum /data/`+name+` | cut -d' ' -f1`)
	if code != 0 {
		t.Fatalf("the consumer's read of %s exited %d: %s", name, code, out)
	}
	return out
}

// testCephFSKernelMountTenants isolates two tenants. Each tenant's writer
// mounts only its own subvolume and its ordinary SUT writes a payload that
// RADOS reads back from the tenant's namespace. Tenant A's identity is
// refused at tenant B's root by the fixture's setup path, through a mount
// that reaches the MDS. A's tree is mounted twice more: read-only with A's
// writer, where the kernel refuses writes locally (EROFS), and read-write
// with A's read-only identity, where the server refuses the SUT's writes
// (EACCES) while reads succeed. Tenant B's mount, session and bytes are
// unchanged throughout and after A's mounts are released.
func testCephFSKernelMountTenants(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, admin, fs := kernelFilesystemCluster(t, ctx, ceph.AuthConfig{KeyType: ceph.CipherAES}, cephfs.Config{Name: "kmount"})
	volumeA, grantsA := kernelTenant(t, ctx, fs, "tenant-a", subvolume.AuthorizationConfig{ClientID: "a-writer", Access: "rw"},
		subvolume.AuthorizationConfig{ClientID: "a-reader", Access: "r"})
	volumeB, grantsB := kernelTenant(t, ctx, fs, "tenant-b", subvolume.AuthorizationConfig{ClientID: "b-writer", Access: "rw"})
	writerA, readerA, writerB := grantsA[0], grantsA[1], grantsB[0]

	release := func(ctx context.Context, m *kernelmount.Container) error {
		return releaseTenantMount(t, ctx, m.RecordID, m.Mount.MountPoint, func(ctx context.Context) error {
			return m.Terminate(ctx)
		})
	}
	startTenantMount := func(config kernelmount.Config) *kernelmount.Container {
		t.Helper()
		return startKernelMountWithCleanup(t, ctx, cluster, config, release)
	}
	mountB := startTenantMount(kernelmount.Config{Filesystem: fs, Client: writerB.Client, Root: volumeB.Path})
	mountA := startTenantMount(kernelmount.Config{Filesystem: fs, Client: writerA.Client, Root: volumeA.Path})
	sessionB := checkKernelMountIdentity(t, ctx, admin, fs, mountB, volumeB.Path, writerB.AuthID)
	sessionA := checkKernelMountIdentity(t, ctx, admin, fs, mountA, volumeA.Path, writerA.AuthID)
	sutB := startMountConsumer(t, ctx, mountB)
	sutA := startMountConsumer(t, ctx, mountA)
	digestB, inodeB := writeMountPayload(t, ctx, sutB, "payload", "ctg-tenant-b")
	digestA, inodeA := writeMountPayload(t, ctx, sutA, "payload", "ctg-tenant-a")
	if got := radosDigest(t, ctx, admin, writerA, inodeA); got != digestA {
		t.Fatalf("RADOS has %s for tenant A's payload, the SUT wrote %s", got, digestA)
	}
	if got := radosDigest(t, ctx, admin, writerB, inodeB); got != digestB {
		t.Fatalf("RADOS has %s for tenant B's payload, the SUT wrote %s", got, digestB)
	}
	if writerA.PoolNamespace == writerB.PoolNamespace {
		t.Fatalf("the tenants share RADOS namespace %q", writerA.PoolNamespace)
	}

	// Tenant A's identity at tenant B's root: the kernel client reaches the
	// MDS, which refuses the session for a root outside the identity's path
	// cap, and the fixture reports the refusal and leaves nothing behind.
	refusedConfig := kernelmount.Config{Filesystem: fs, Client: writerA.Client, Root: volumeB.Path, Timeout: 30 * time.Second}
	refused, err := kernelmount.Run(ctx, harness.StaticFacts(cluster).Images.Client, kernelmount.WithConfig(refusedConfig))
	if refused != nil {
		if terminateErr := refused.Terminate(ctx); terminateErr != nil {
			t.Fatalf("terminate the refused mount: %v", terminateErr)
		}
	}
	if !errors.Is(err, ceph.ErrNativeFailure) {
		t.Fatalf("tenant A's identity at tenant B's root returned %v, want ceph.ErrNativeFailure", err)
	}
	t.Logf("CEPHFS_KERNEL_TENANT_REFUSAL %v", err)
	sessions, err := cephfssession.List(ctx, fs)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range sessions {
		if s.EntityID == writerA.AuthID && s.Root == volumeB.Path {
			t.Fatalf("the refused mount left session %+v", s)
		}
	}

	// The mount's own read-only flag: the kernel refuses the write locally.
	frozen := startTenantMount(kernelmount.Config{Filesystem: fs, Client: writerA.Client, Root: volumeA.Path, ReadOnly: true})
	if !frozen.Mount.ReadOnly {
		t.Fatalf("the read-only mount reports a writable mount: %+v", frozen.Mount)
	}
	local := startMountConsumer(t, ctx, frozen)
	if got := consumerDigest(t, ctx, local, "payload"); got != digestA {
		t.Fatalf("the read-only mount reads %s, want %s", got, digestA)
	}
	if code, out := mountConsumerRun(t, ctx, local, `echo denied > /data/denied-local`); code == 0 || !strings.Contains(out, "Read-only file system") {
		t.Fatalf("a write through the read-only mount: exit %d: %s", code, out)
	}

	// The server's refusal: a writable mount with the read-only identity.
	restricted := startTenantMount(kernelmount.Config{Filesystem: fs, Client: readerA.Client, Root: volumeA.Path})
	if restricted.Mount.ReadOnly {
		t.Fatalf("the mount of the read-only identity is read-only: %+v", restricted.Mount)
	}
	checkKernelMountIdentity(t, ctx, admin, fs, restricted, volumeA.Path, readerA.AuthID)
	server := startMountConsumer(t, ctx, restricted)
	if got := consumerDigest(t, ctx, server, "payload"); got != digestA {
		t.Fatalf("the read-only identity reads %s, want %s", got, digestA)
	}
	code, created := mountConsumerRun(t, ctx, server, `echo denied > /data/denied-server`)
	if code == 0 || !strings.Contains(created, "Permission denied") {
		t.Fatalf("a create with the read-only identity: exit %d: %s", code, created)
	}
	code, overwritten := mountConsumerRun(t, ctx, server, `dd if=/dev/zero of=/data/payload bs=4096 count=1 conv=notrunc,fsync`)
	if code == 0 {
		t.Fatalf("an overwrite with the read-only identity succeeded: %s", overwritten)
	}
	t.Logf("CEPHFS_KERNEL_SERVER_DENIAL create=%q overwrite=%q", created, overwritten)
	if got := radosDigest(t, ctx, admin, writerA, inodeA); got != digestA {
		t.Fatalf("after the denied writes RADOS has %s for tenant A's payload, want %s", got, digestA)
	}
	if code, out := mountConsumerRun(t, ctx, sutA, `ls -a /data`); code != 0 || strings.Contains(out, "denied") {
		t.Fatalf("tenant A's tree after the denied writes: exit %d: %s", code, out)
	}

	// Release tenant A's consumers and mounts in order; tenant B keeps its
	// mount, session and bytes.
	for _, c := range []testcontainers.Container{server, local, sutA} {
		if err := c.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for _, m := range []*kernelmount.Container{restricted, frozen, mountA} {
		if err := release(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	waitSessionClosed(t, ctx, fs, sessionA.ID, time.Minute)
	if !sessionOpen(t, ctx, fs, sessionB.ID) {
		t.Fatalf("tenant B's session %d closed with tenant A's mounts", sessionB.ID)
	}
	if got := consumerDigest(t, ctx, sutB, "payload"); got != digestB {
		t.Fatalf("tenant B reads %s after tenant A's release, want %s", got, digestB)
	}
	if got := radosDigest(t, ctx, admin, writerB, inodeB); got != digestB {
		t.Fatalf("RADOS has %s for tenant B's payload after tenant A's release, want %s", got, digestB)
	}
	t.Logf("CEPHFS_KERNEL_TENANTS_RESULT a_session=%d a_dev=%s b_session=%d b_dev=%s a_namespace=%s b_namespace=%s", sessionA.ID, mountA.Mount.SuperblockDevice,
		sessionB.ID, mountB.Mount.SuperblockDevice, writerA.PoolNamespace, writerB.PoolNamespace)
}

// waitSessionClosed waits up to limit until session id is no longer listed
// and returns how long that took. Every listing runs under the deadline and
// one answered after it does not count.
func waitSessionClosed(t *testing.T, ctx context.Context, fs *cephfs.Filesystem, id uint64, limit time.Duration) time.Duration {
	t.Helper()
	started := time.Now()
	_, _, err := boundedPoll(ctx, realPollClock, limit, time.Second, func(probe context.Context) (bool, bool, error) {
		sessions, err := cephfssession.List(probe, fs)
		if err != nil {
			return false, false, err
		}
		gone := !slices.ContainsFunc(sessions, func(s cephfssession.Session) bool { return s.ID == id })
		return gone, gone, nil
	})
	if err != nil {
		t.Fatalf("MDS session %d is still listed after %s: %v", id, limit, err)
	}
	return time.Since(started)
}

const (
	// kernelQuotaSeed is what the actor writes under the generous limit.
	kernelQuotaSeed = 2 << 20
	// kernelQuotaLimit is the lowered byte quota of the subvolume.
	kernelQuotaLimit = 8 << 20
	// kernelQuotaChunk is one write and fsync of the actor.
	kernelQuotaChunk = 64 << 10
	// kernelQuotaOvershoot bounds the bytes the kernel client may still
	// acknowledge past the limit: it enforces the quota against the
	// recursive byte count that the MDS last sent it.
	kernelQuotaOvershoot = 32 << 20
)

// testCephFSKernelMountByteQuota keeps one kernel mount, one SUT process
// and its descriptor alive while the subvolume's existing byte quota is
// lowered and raised again with Subvolume.Resize. The actor acknowledges a
// seed under the generous limit, observes the lowered limit through the
// mount, writes and fsyncs chunks until EDQUOT within the overshoot bound,
// observes the raised limit and writes and fsyncs once more through the same
// descriptor. An administrator's libcephfs client reads the exact
// acknowledged bytes after each phase, and a control tenant writes while the
// subject is at its limit. The original quota is in place at the end.
func testCephFSKernelMountByteQuota(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, admin, fs := kernelFilesystemCluster(t, ctx, ceph.AuthConfig{KeyType: ceph.CipherAES}, cephfs.Config{Name: "kmount"})
	volume, grants := kernelTenant(t, ctx, fs, "quota", subvolume.AuthorizationConfig{ClientID: "quota-writer", Access: "rw"})
	control, controlGrants := kernelTenant(t, ctx, fs, "control", subvolume.AuthorizationConfig{ClientID: "control-writer", Access: "rw"})
	subject := startKernelMount(t, ctx, cluster, kernelmount.Config{Filesystem: fs, Client: grants[0].Client, Root: volume.Path})
	controlMount := startKernelMount(t, ctx, cluster, kernelmount.Config{Filesystem: fs, Client: controlGrants[0].Client, Root: control.Path})
	session := checkKernelMountIdentity(t, ctx, admin, fs, subject, volume.Path, grants[0].AuthID)
	sut := startKernelActorSUT(t, ctx, subject)
	controlSUT := startMountConsumer(t, ctx, controlMount)
	actor := startKernelActor(t, ctx, sut, "quota", "/data/file")
	requireActorOnMount(t, actor, subject)
	file := volume.Path + "/file"
	read := func(stage string, size int64) {
		t.Helper()
		got := cephFSAdmin(t, ctx, cluster, fs.FilesystemName, "read", "", "", "", file).Files[file]
		if got.Inode != actor.First.Identity.Inode || got.Size != size || got.SHA256 != byteQuotaDigest(size) {
			t.Fatalf("%s: the administrator reads %+v, want inode %d with %d pattern bytes", stage, got, actor.First.Identity.Inode, size)
		}
	}
	observe := func(want uint64) kernelActorReceipt {
		t.Helper()
		r := actor.do(t, ctx, 2*time.Minute, "observe", map[string]any{"dir": "/data", "name": "ceph.quota.max_bytes", "want": want, "timeout": 90})
		if r.Errno != 0 || r.TimedOut || r.Value != want || r.ObservedMS == nil {
			t.Fatalf("the actor did not observe max_bytes %d: %+v", want, r)
		}
		return r
	}
	quota := func(stage string, volume *subvolume.Subvolume, want int64) {
		t.Helper()
		info, err := subvolume.Info(ctx, fs, volume.Name, "")
		if err != nil || info.QuotaBytes != want {
			t.Fatalf("%s: subvolume %s has quota %+v (%v), want %d", stage, volume.Name, info, err, want)
		}
	}
	quota("before", volume, kernelTenantSize)
	restored := false
	t.Cleanup(func() {
		if restored {
			return
		}
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := volume.Resize(cleanup, kernelTenantSize); err != nil {
			t.Errorf("restore the byte quota of %s: %v", volume.Name, err)
		}
	})

	observe(kernelTenantSize)
	seeded := actor.do(t, ctx, 3*time.Minute, "series", map[string]any{"offset": 0, "chunk": kernelQuotaChunk, "limit": kernelQuotaSeed - kernelQuotaChunk, "overshoot": 0, "timeout": 120})
	if seeded.Errno != 0 || seeded.Failure != 0 || seeded.Acked != kernelQuotaSeed || seeded.Attempts != kernelQuotaSeed/kernelQuotaChunk {
		t.Fatalf("the seed under the generous limit: %+v", seeded)
	}
	read("seed", kernelQuotaSeed)

	if err := volume.Resize(ctx, kernelQuotaLimit); err != nil {
		t.Fatal(err)
	}
	quota("lowered", volume, kernelQuotaLimit)
	lowered := observe(kernelQuotaLimit)
	// A mount whose root carries the quota reports it as the size of the
	// filesystem, which a SUT without xattr tools can wait for.
	if size := strings.TrimSpace(harness.ExecOutput(t, ctx, sut, "sh", "-c", `df -kP /data | awk 'NR==2{print $2}'`)); size != strconv.Itoa(kernelQuotaLimit>>10) {
		t.Fatalf("the mount reports %s KiB after the quota was lowered, want %d", size, kernelQuotaLimit>>10)
	}
	limited := actor.do(t, ctx, 3*time.Minute, "series", map[string]any{"offset": kernelQuotaSeed, "chunk": kernelQuotaChunk, "limit": kernelQuotaLimit, "overshoot": kernelQuotaOvershoot, "timeout": 120})
	limit := lowered.Value
	attempts := seeded.Attempts + limited.Attempts
	series := byteQuotaSeries{Limit: &limit, Samples: lowered.Samples, ObservedMS: lowered.ObservedMS, ElapsedMS: limited.ElapsedMS,
		Acked: &limited.Acked, Attempts: attempts, Errno: &limited.Failure, Size: &limited.Size}
	if limited.Errno != 0 {
		t.Fatalf("the limited series: %+v", limited)
	}
	if err := judgeByteQuotaSeries(series, kernelQuotaLimit, kernelQuotaChunk, kernelQuotaOvershoot); err != nil {
		t.Fatalf("kernel byte quota: %v: %+v", err, limited)
	}
	read("denied", limited.Acked)
	if !sessionOpen(t, ctx, fs, session.ID) {
		t.Fatalf("the subject's session %d closed at its quota", session.ID)
	}
	if _, inode := writeMountPayload(t, ctx, controlSUT, "control", "ctg-quota-control"); inode == "" {
		t.Fatal("the control tenant's write returned no inode")
	}
	quota("control", control, kernelTenantSize)

	if err := volume.Resize(ctx, kernelTenantSize); err != nil {
		t.Fatal(err)
	}
	quota("raised", volume, kernelTenantSize)
	raised := observe(kernelTenantSize)
	relaxed := actor.do(t, ctx, 3*time.Minute, "pwrite", map[string]any{"offset": limited.Acked, "size": kernelQuotaChunk})
	if relaxed.Errno != 0 || relaxed.Written != kernelQuotaChunk {
		t.Fatalf("the write after the quota was raised: %+v", relaxed)
	}
	read("relaxed", limited.Acked+kernelQuotaChunk)
	restored = true
	if !sessionOpen(t, ctx, fs, session.ID) {
		t.Fatalf("the subject's session %d closed", session.ID)
	}
	actor.close(t, ctx)
	data, err := json.Marshal(map[string]any{"filesystem": fs.FilesystemName, "subvolume": volume.Path, "session": session, "mount": subject.Mount,
		"actor": actor.First.Identity, "generous": kernelTenantSize, "limit": kernelQuotaLimit, "chunk": kernelQuotaChunk, "overshoot_bound": kernelQuotaOvershoot,
		"seeded": seeded.Acked, "lowered_observed_ms": lowered.ObservedMS, "denied_errno": limited.Failure, "acked": limited.Acked,
		"overshoot": limited.Acked - kernelQuotaLimit, "raised_observed_ms": raised.ObservedMS, "relaxed_size": limited.Acked + kernelQuotaChunk,
		"scope": "max_bytes of a subvolume root enforced by the kernel client within the overshoot bound through one retained process and descriptor"})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("CEPHFS_KERNEL_BYTE_QUOTA_RECEIPT %s", data)
}

// testCephFSKernelMountFileQuota puts a file-count quota on a directory of
// a kernel-mounted subvolume whose recursive entries are known: the
// directory itself, a nested directory, a file in it and the actor's file
// (rfiles 2, rsubdirs 2, rentries 4). With max_files at the current entry
// count the actor's create in the nested directory is refused with EDQUOT,
// and with one more allowed entry the same process creates, writes and
// fsyncs it. The administrator's libcephfs client sets the quota, reads the
// counts and bytes and removes the quota again.
func testCephFSKernelMountFileQuota(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, admin, fs := kernelFilesystemCluster(t, ctx, ceph.AuthConfig{KeyType: ceph.CipherAES}, cephfs.Config{Name: "kmount"})
	volume, grants := kernelTenant(t, ctx, fs, "files", subvolume.AuthorizationConfig{ClientID: "files-writer", Access: "rw"})
	m := startKernelMount(t, ctx, cluster, kernelmount.Config{Filesystem: fs, Client: grants[0].Client, Root: volume.Path})
	session := checkKernelMountIdentity(t, ctx, admin, fs, m, volume.Path, grants[0].AuthID)
	sut := startKernelActorSUT(t, ctx, m)
	harness.ExecOutput(t, ctx, sut, "sh", "-c", `mkdir -p /data/tree/nested && printf nested > /data/tree/nested/a && sync /data/tree/nested/a`)
	actor := startKernelActor(t, ctx, sut, "files", "/data/tree/baseline")
	requireActorOnMount(t, actor, m)
	directory := volume.Path + "/tree"
	const entries = 4
	adminState := func(stage, mode string, value uint64, paths ...string) cephFSAdminResult {
		t.Helper()
		return cephFSAdmin(t, ctx, cluster, fs.FilesystemName, mode, directory, "ceph.quota.max_files", strconv.FormatUint(value, 10), paths...)
	}
	// The MDS propagates recursive counts lazily: wait until the
	// administrator reads the known tree.
	// Every reading runs under the wait's deadline, and one answered after
	// it does not count.
	baseline, _, err := boundedPoll(ctx, realPollClock, time.Minute, 2*time.Second, func(probe context.Context) (cephFSAdminResult, bool, error) {
		state, err := runCephFSAdmin(probe, cluster, fs.FilesystemName, "read", directory, "ceph.quota.max_files", "0")
		if err != nil {
			return state, false, err
		}
		return state, state.Dir["ceph.dir.rfiles"] == 2 && state.Dir["ceph.dir.rsubdirs"] == 2 && state.Dir["ceph.dir.rentries"] == entries && state.Dir["ceph.quota.max_files"] == 0, nil
	})
	if err != nil {
		t.Fatalf("the administrator reads %+v, want rfiles 2, rsubdirs 2, rentries %d and no file quota: %v", baseline.Dir, entries, err)
	}
	restored := false
	t.Cleanup(func() {
		if restored {
			return
		}
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		state := cephFSAdmin(t, cleanup, cluster, fs.FilesystemName, "set", directory, "ceph.quota.max_files", "0")
		if state.Dir["ceph.quota.max_files"] != 0 {
			t.Errorf("the file quota of %s stays %d", directory, state.Dir["ceph.quota.max_files"])
		}
	})
	observe := func(name string, want uint64) {
		t.Helper()
		r := actor.do(t, ctx, 2*time.Minute, "observe", map[string]any{"dir": "/data/tree", "name": name, "want": want, "timeout": 90})
		if r.Errno != 0 || r.TimedOut || r.Value != want {
			t.Fatalf("the actor did not observe %s %d: %+v", name, want, r)
		}
	}
	observe("ceph.dir.rentries", entries)

	limited := adminState("limited", "set", entries)
	if limited.Dir["ceph.quota.max_files"] != entries {
		t.Fatalf("set max_files: %+v", limited.Dir)
	}
	observe("ceph.quota.max_files", entries)
	payload := patternHex("ctg-files-created", 4096)
	denied := actor.do(t, ctx, 2*time.Minute, "create", map[string]any{"path": "/data/tree/nested/created", "hex": payload})
	if denied.Errno != int(syscall.EDQUOT) {
		t.Fatalf("a create at the file quota: %+v, want EDQUOT", denied)
	}
	created := directory + "/nested/created"
	if after := adminState("denied", "read", 0, created); after.Files[created].Errno != int(syscall.ENOENT) || after.Dir["ceph.dir.rentries"] != entries {
		t.Fatalf("after the denied create the administrator reads %+v", after)
	}

	relaxed := adminState("relaxed", "set", entries+1)
	if relaxed.Dir["ceph.quota.max_files"] != entries+1 {
		t.Fatalf("raise max_files: %+v", relaxed.Dir)
	}
	observe("ceph.quota.max_files", entries+1)
	made := actor.do(t, ctx, 2*time.Minute, "create", map[string]any{"path": "/data/tree/nested/created", "hex": payload})
	if made.Errno != 0 || made.Inode == 0 || made.Size != 4096 {
		t.Fatalf("a create after the file quota was raised: %+v", made)
	}
	if after := adminState("created", "read", 0, created); after.Files[created].Inode != made.Inode || after.Files[created].SHA256 != patternDigest("ctg-files-created", 4096) {
		t.Fatalf("after the create the administrator reads %+v", after)
	}

	removed := adminState("restore", "set", 0)
	if removed.Dir["ceph.quota.max_files"] != 0 {
		t.Fatalf("remove max_files: %+v", removed.Dir)
	}
	restored = true
	if !sessionOpen(t, ctx, fs, session.ID) {
		t.Fatalf("the mount's session %d closed", session.ID)
	}
	actor.close(t, ctx)
	t.Logf("CEPHFS_KERNEL_FILE_QUOTA_RESULT directory=%s entries=%d denied_errno=%d created_inode=%d session=%d actor=%+v", directory, entries, denied.Errno, made.Inode, session.ID, actor.First.Identity)
}

// testCephFSKernelMountSeededClone seeds a subvolume through a kernel mount,
// snapshots and clones it with the subvolume lifecycle and mounts the
// completed clone for a separate SUT. The clone starts with the seed's
// bytes; after the SUT changes the clone, the administrator reads the
// source and the snapshot unchanged. The clone's grant, the clone and the
// snapshot are then removed in that order, and the source keeps its bytes.
func testCephFSKernelMountSeededClone(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, admin, fs := kernelFilesystemCluster(t, ctx, ceph.AuthConfig{KeyType: ceph.CipherAES}, cephfs.Config{Name: "kmount"})
	source, grants := kernelTenant(t, ctx, fs, "seed-source", subvolume.AuthorizationConfig{ClientID: "seed-writer", Access: "rw"})
	if harness.CephFSSnapshotPathRefused(t, ctx, cluster, source) {
		return
	}
	sourceMount := startKernelMount(t, ctx, cluster, kernelmount.Config{Filesystem: fs, Client: grants[0].Client, Root: source.Path})
	checkKernelMountIdentity(t, ctx, admin, fs, sourceMount, source.Path, grants[0].AuthID)
	seeder := startMountConsumer(t, ctx, sourceMount)
	seed, _ := writeMountPayload(t, ctx, seeder, "seed", "ctg-seed")
	if code, out := mountConsumerRun(t, ctx, seeder, `mkdir /data/dir && printf nested-seed > /data/dir/nested && sync /data/dir/nested`); code != 0 {
		t.Fatalf("the seeder's nested write exited %d: %s", code, out)
	}
	nested := consumerDigest(t, ctx, seeder, "dir/nested")
	// The writes above returned after fsync and their processes exited:
	// nothing writes while the snapshot is taken.
	snapshot, err := source.CreateSnapshot(ctx, "seed")
	if err != nil {
		t.Fatal(err)
	}
	clone, err := snapshot.Clone(ctx, subvolume.CloneConfig{Name: "seed-clone"})
	if err != nil {
		t.Fatal(err)
	}
	cloned, err := clone.Wait(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cloneGrant, err := cloned.Authorize(ctx, subvolume.AuthorizationConfig{ClientID: "clone-writer", Access: "rw"})
	if err != nil {
		t.Fatal(err)
	}
	cloneMount := startKernelMount(t, ctx, cluster, kernelmount.Config{Filesystem: fs, Client: cloneGrant.Client, Root: cloned.Path})
	cloneSession := checkKernelMountIdentity(t, ctx, admin, fs, cloneMount, cloned.Path, cloneGrant.AuthID)
	sut := startMountConsumer(t, ctx, cloneMount)
	if got := consumerDigest(t, ctx, sut, "seed"); got != seed {
		t.Fatalf("the clone's SUT reads seed %s, the seeder wrote %s", got, seed)
	}
	if got := consumerDigest(t, ctx, sut, "dir/nested"); got != nested {
		t.Fatalf("the clone's SUT reads dir/nested %s, the seeder wrote %s", got, nested)
	}
	mutated, _ := writeMountPayload(t, ctx, sut, "seed", "ctg-clone-mutated")
	if code, out := mountConsumerRun(t, ctx, sut, `rm /data/dir/nested && sync /data/dir`); code != 0 {
		t.Fatalf("the clone's SUT removal exited %d: %s", code, out)
	}

	files := []string{source.Path + "/seed", source.Path + "/dir/nested", snapshot.Path + "/seed", snapshot.Path + "/dir/nested", cloned.Path + "/seed", cloned.Path + "/dir/nested"}
	state := cephFSAdmin(t, ctx, cluster, fs.FilesystemName, "read", "", "", "", files...)
	for path, want := range map[string]string{files[0]: seed, files[1]: nested, files[2]: seed, files[3]: nested, files[4]: mutated} {
		if got := state.Files[path]; got.SHA256 != want {
			t.Fatalf("the administrator reads %s as %+v, want %s", path, got, want)
		}
	}
	if got := state.Files[files[5]]; got.Errno != int(syscall.ENOENT) {
		t.Fatalf("the clone's removed file reads %+v, want ENOENT", got)
	}
	if got := consumerDigest(t, ctx, seeder, "seed"); got != seed {
		t.Fatalf("the source's SUT reads %s after the clone changed, want %s", got, seed)
	}

	// Release the clone side in order: SUT, mount, grant, clone, snapshot.
	if err := sut.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := harness.TerminateCephFS(t, ctx, cloneMount); err != nil {
		t.Fatal(err)
	}
	waitSessionClosed(t, ctx, fs, cloneSession.ID, time.Minute)
	if err := cloneGrant.Deauthorize(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cloneGrant.Client.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := cloned.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := snapshot.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	after := cephFSAdmin(t, ctx, cluster, fs.FilesystemName, "read", "", "", "", files[0], files[1])
	if after.Files[files[0]].SHA256 != seed || after.Files[files[1]].SHA256 != nested {
		t.Fatalf("the source after the clone's removal: %+v", after.Files)
	}
	if got := consumerDigest(t, ctx, seeder, "seed"); got != seed {
		t.Fatalf("the source's SUT reads %s after the clone's removal, want %s", got, seed)
	}
	t.Logf("CEPHFS_KERNEL_SEEDED_CLONE_RESULT source=%s snapshot=%s clone=%s seed=%s mutated=%s clone_session=%d", source.Path, snapshot.Path, cloned.Path, seed, mutated, cloneSession.ID)
}
