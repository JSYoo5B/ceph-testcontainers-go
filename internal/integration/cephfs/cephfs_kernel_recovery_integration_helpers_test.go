//go:build integration && ci_optional && ci_batch_cephfs_kernel_mount

package cephfs_test

import (
	"context"
	"encoding/json"
	"fmt"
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
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/testcontainers/testcontainers-go"
)

// testCephFSKernelMountMDSTakeover keeps two independent kernel mounts of
// one subvolume, each handed to its own SUT, across one rank-0 standby
// takeover. SUT A's process holds a POSIX fcntl write lock on [0, 4096) of a
// file through one descriptor; SUT B's process holds a descriptor of the same
// file, is refused the overlapping range, sees A's lock with F_GETLK and
// locks and unlocks the disjoint range [8192, 12288). The active MDS is
// stopped and failed. After the standby is active with its own GID and both
// original sessions are open on it again, and before A makes any request,
// B is still refused the overlapping range and sees the same lock. A then
// releases it, B acquires it and writes and fsyncs through its retained
// descriptor, A reads B's bytes through its own retained descriptor and the
// administrator reads them independently. Nothing is reopened or remounted.
// The stopped MDS is started again and rejoins as standby.
func testCephFSKernelMountMDSTakeover(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	cluster, admin, fs := kernelFilesystemCluster(t, ctx, ceph.AuthConfig{KeyType: ceph.CipherAES}, cephfs.Config{Name: "kmount", StandbyMDS: 1})
	before, err := fs.MDSStatus(ctx)
	if err != nil || len(before.Active) != 1 || len(before.Standby) != 1 || !before.Standby[0].Owned {
		t.Fatalf("one owned active and standby MDS required: %+v, %v", before, err)
	}
	old, successor := before.Active[0], before.Standby[0]
	var daemon *cephfs.MDS
	for _, member := range fs.MDSs() {
		if member.ID == old.Name {
			daemon = member
		}
	}
	if daemon == nil || old.GID == 0 || successor.GID == 0 || old.GID == successor.GID {
		t.Fatalf("missing distinct owned MDS generations: %+v", before)
	}
	volume, grants := kernelTenant(t, ctx, fs, "takeover", subvolume.AuthorizationConfig{ClientID: "takeover-writer", Access: "rw"})
	config := kernelmount.Config{Filesystem: fs, Client: grants[0].Client, Root: volume.Path}
	mountA := startKernelMount(t, ctx, cluster, config)
	mountB := startKernelMount(t, ctx, cluster, config)
	sessionA := checkKernelMountIdentity(t, ctx, admin, fs, mountA, volume.Path, grants[0].AuthID)
	sessionB := checkKernelMountIdentity(t, ctx, admin, fs, mountB, volume.Path, grants[0].AuthID)
	if sessionA.ID == sessionB.ID || mountA.Mount.SuperblockDevice == mountB.Mount.SuperblockDevice {
		t.Fatalf("the mounts share a client instance: %+v %+v", mountA.Mount, mountB.Mount)
	}
	holder := startKernelActor(t, ctx, startKernelActorSUT(t, ctx, mountA), "holder", "/data/lockfile")
	contender := startKernelActor(t, ctx, startKernelActorSUT(t, ctx, mountB), "contender", "/data/lockfile")
	requireActorOnMount(t, holder, mountA)
	requireActorOnMount(t, contender, mountB)
	if holder.First.Identity.Inode != contender.First.Identity.Inode {
		t.Fatalf("the actors opened different files: %+v %+v", holder.First.Identity, contender.First.Identity)
	}
	const limit = time.Minute
	op := func(a *kernelActor, op string, args map[string]any) kernelActorReceipt {
		t.Helper()
		return a.do(t, ctx, limit, op, args)
	}
	overlap := map[string]any{"start": 0, "len": 4096}
	disjoint := map[string]any{"start": 8192, "len": 4096}
	base := patternHex("ctg-takeover-base", 8192)
	updated := patternHex("ctg-takeover-updated", 8192)
	if r := op(holder, "pwrite", map[string]any{"offset": 0, "hex": base}); r.Errno != 0 || r.Written != 8192 {
		t.Fatalf("the holder's baseline write: %+v", r)
	}
	if r := op(holder, "lock", overlap); r.Errno != 0 {
		t.Fatalf("the holder's lock: %+v", r)
	}
	preDenied := op(contender, "lock", overlap)
	preLock := op(contender, "getlk", overlap)
	if !fcntlConflictResult(preDenied.Errno) || preLock.Errno != 0 {
		t.Fatalf("the contender before the takeover: lock %+v, F_GETLK %+v", preDenied, preLock)
	}
	if err := sameFcntlTakeoverLock(preLock.Lock, preLock.Lock); err != nil {
		t.Fatal(err)
	}
	if r, u := op(contender, "lock", disjoint), op(contender, "unlock", disjoint); r.Errno != 0 || u.Errno != 0 {
		t.Fatalf("the contender's disjoint range: lock %+v, unlock %+v", r, u)
	}

	// The trigger: stop the active MDS and fail its GID.
	// On a failure the stopped MDS is started again before the actors, SUTs
	// and mounts are released, so a failed takeover does not leave their
	// teardown without an MDS. Starting it does not unfence anything. The
	// fallback is armed before the stop, which can take effect even when it
	// returns an error, and stays armed until a start succeeds; it starts
	// the container only when Docker does not report it running.
	restarted := false
	t.Cleanup(func() {
		if restarted {
			return
		}
		cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		state, err := daemon.State(cleanup)
		if err != nil {
			t.Errorf("read the state of MDS %s: %v", old.Name, err)
			return
		}
		if state.Running {
			return
		}
		if err := daemon.Start(cleanup); err != nil {
			t.Errorf("start the stopped MDS %s again: %v", old.Name, err)
			return
		}
		t.Logf("CEPHFS_KERNEL_MDS_RESTARTED %s by the cleanup", old.Name)
	})
	zero := time.Duration(0)
	if err := daemon.Stop(ctx, &zero); err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.Ceph(ctx, "mds", "fail", strconv.FormatUint(old.GID, 10)); err != nil {
		t.Fatal(err)
	}
	after, _, err := boundedPoll(ctx, realPollClock, 2*time.Minute, 500*time.Millisecond, func(probe context.Context) (*cephfs.FilesystemStatus, bool, error) {
		status, err := fs.MDSStatus(probe)
		if err != nil {
			return status, false, nil
		}
		return status, len(status.Active) == 1 && status.Active[0].Name == successor.Name && status.Active[0].GID == successor.GID && status.Active[0].State == "up:active", nil
	})
	if err != nil || after.FilesystemID != before.FilesystemID || after.Active[0].Rank != 0 {
		t.Fatalf("standby takeover: %+v, %v", after, err)
	}
	// The original kernel clients reconnected: their sessions, with the same
	// global IDs and addresses, are open on the successor.
	var reconnected []cephfssession.Session
	for _, s := range []cephfssession.Session{sessionA, sessionB} {
		got := cephFSRetainedSession(t, ctx, fs, s.ID, 0)
		if got.Address != s.Address || got.Hostname != s.Hostname {
			t.Fatalf("session %d after the takeover is %+v, before it was %+v", s.ID, got, s)
		}
		reconnected = append(reconnected, got)
	}

	// The holder has made no request since the takeover.
	postDenied := op(contender, "lock", overlap)
	postLock := op(contender, "getlk", overlap)
	if err := fcntlTakeoverConflict(cephFSActorReceipt{Errno: preDenied.Errno}, cephFSActorReceipt{Errno: postDenied.Errno}); err != nil {
		t.Fatal(err)
	}
	if postLock.Errno != 0 {
		t.Fatalf("F_GETLK after the takeover: %+v", postLock)
	}
	if err := sameFcntlTakeoverLock(preLock.Lock, postLock.Lock); err != nil {
		t.Fatal(err)
	}
	unlocked := op(holder, "unlock", overlap)
	granted := op(contender, "lock", overlap)
	if unlocked.Errno != 0 || granted.Errno != 0 {
		t.Fatalf("unlock then acquire: %+v, %+v", unlocked, granted)
	}
	if r := op(contender, "pwrite", map[string]any{"offset": 0, "hex": updated}); r.Errno != 0 || r.Written != 8192 {
		t.Fatalf("the contender's write through its retained descriptor: %+v", r)
	}
	want := patternDigest("ctg-takeover-updated", 8192)
	if r := op(holder, "pread", map[string]any{"offset": 0, "size": 8193}); r.Errno != 0 || r.Size != 8192 || r.SHA256 != want {
		t.Fatalf("the holder's read through its retained descriptor: %+v, want %s", r, want)
	}
	path := volume.Path + "/lockfile"
	if got := cephFSAdmin(t, ctx, cluster, fs.FilesystemName, "read", "", "", "", path).Files[path]; got.Inode != holder.First.Identity.Inode || got.Size != 8192 || got.SHA256 != want {
		t.Fatalf("the administrator reads %+v, want inode %d with %s", got, holder.First.Identity.Inode, want)
	}
	if r := op(contender, "unlock", overlap); r.Errno != 0 {
		t.Fatalf("the contender's unlock: %+v", r)
	}
	holder.close(t, ctx)
	contender.close(t, ctx)

	if err := daemon.Start(ctx); err != nil {
		t.Fatal(err)
	}
	restarted = true
	if _, _, err := boundedPoll(ctx, realPollClock, 2*time.Minute, 500*time.Millisecond, func(probe context.Context) (bool, bool, error) {
		status, err := fs.MDSStatus(probe)
		if err != nil {
			return false, false, nil
		}
		rejoined := slices.ContainsFunc(status.Standby, func(m cephfs.MDSDaemonStatus) bool { return m.Name == old.Name && m.GID != old.GID && m.Owned })
		return rejoined, rejoined, nil
	}); err != nil {
		t.Fatal("the stopped MDS did not rejoin as standby:", err)
	}
	receipt, err := json.Marshal(map[string]any{"filesystem": fs.FilesystemName, "root": volume.Path, "before_mds": old, "successor": successor, "after_mds": after.Active[0],
		"mount_a": mountA.Mount, "mount_b": mountB.Mount, "sessions_before": []cephfssession.Session{sessionA, sessionB}, "sessions_after": reconnected,
		"holder": holder.First.Identity, "contender": contender.First.Identity, "pre_denied_errno": preDenied.Errno, "pre_lock": preLock.Lock,
		"post_denied_errno": postDenied.Errno, "post_lock": postLock.Lock, "preserved": "kernel mounts, sessions, processes, descriptors and the fcntl lock; nothing reopened"})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("CEPHFS_KERNEL_TAKEOVER_RECEIPT %s", receipt)
}

// testCephFSKernelMountEviction fences one kernel client and recovers by a
// new mount. The stale mount's SUT process writes and fsyncs a baseline
// through a descriptor it keeps. override.AddBlocklist then adds an owned
// blocklist entry for the exact address and nonce of the stale client's MDS
// session; the MDS removes that session, while a bystander mount of the same
// identity from the same engine address keeps its session and I/O. The
// stale descriptor's read, write and fsync and a fresh lookup through the
// stale mount are recorded and its write must fail. The fixture mounts with
// the kernel's default recover_session=no, so the stale client stays
// fenced; recovery is a new mount, whose SUT reads the baseline and writes
// a marker that the stale process then fails to overwrite. The stale actor,
// SUT and mount are released before the owned entry is removed; entries
// that Ceph itself added are reported and left.
func testCephFSKernelMountEviction(t *testing.T) {
	for _, policy := range []string{"", "clean"} {
		for _, mode := range harness.NetworkModes(t, "bridge", "host") {
			name := policy
			if name == "" {
				name = "default"
			}
			t.Run(mode.Name+"-"+name, func(t *testing.T) {
				var opts []testcontainers.ContainerCustomizer
				if mode.Host {
					opts = append(opts, ceph.WithHostNetwork())
				}
				compareEviction(t, policy, opts...)
			})
		}
	}
}
func compareEviction(t *testing.T, policy string, opts ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	cluster, admin, fs := kernelFilesystemCluster(t, ctx, ceph.AuthConfig{KeyType: ceph.CipherAES}, cephfs.Config{Name: "kmount"}, opts...)
	volume, grants := kernelTenant(t, ctx, fs, "evict", subvolume.AuthorizationConfig{ClientID: "evict-writer", Access: "rw"})
	config := kernelmount.Config{Filesystem: fs, Client: grants[0].Client, Root: volume.Path}
	bystander := startKernelMount(t, ctx, cluster, config)
	staleConfig := config
	staleConfig.RecoverSession = policy
	staleConfig.Timeout = 45 * time.Second
	stale := startKernelMount(t, ctx, cluster, staleConfig)
	if slices.Contains(strings.Split(stale.Mount.Options, ","), "recover_session=clean") != (policy == "clean") {
		t.Fatalf("the fixture mounted with recover_session=clean: %s", stale.Mount.Options)
	}
	staleSession := checkKernelMountIdentity(t, ctx, admin, fs, stale, volume.Path, grants[0].AuthID)
	bystanderSession := checkKernelMountIdentity(t, ctx, admin, fs, bystander, volume.Path, grants[0].AuthID)
	staleSUT := startKernelActorSUT(t, ctx, stale)
	actor := startKernelActor(t, ctx, staleSUT, "stale", "/data/baseline")
	requireActorOnMount(t, actor, stale)
	baseline := patternHex("ctg-evict-baseline", 8192)
	if r := actor.do(t, ctx, time.Minute, "pwrite", map[string]any{"offset": 0, "hex": baseline}); r.Errno != 0 || r.Written != 8192 {
		t.Fatalf("the stale actor's baseline: %+v", r)
	}
	baselinePath, markerPath := volume.Path+"/baseline", volume.Path+"/marker"
	if got := cephFSAdmin(t, ctx, cluster, fs.FilesystemName, "read", "", "", "", baselinePath).Files[baselinePath]; got.SHA256 != patternDigest("ctg-evict-baseline", 8192) {
		t.Fatalf("the administrator reads the baseline as %+v", got)
	}
	other := startMountConsumer(t, ctx, bystander)

	peerSUT := startKernelActorSUT(t, ctx, bystander)
	peer := startKernelActor(t, ctx, peerSUT, "peer", "/data/baseline")
	region := map[string]any{"start": 0, "len": 4096}
	if r := actor.do(t, ctx, time.Minute, "lock", region); r.Errno != 0 {
		t.Fatalf("lock: %+v", r)
	}
	if r := peer.do(t, ctx, time.Minute, "lock", region); !fcntlConflictResult(r.Errno) {
		t.Fatalf("missing contention: %+v", r)
	}
	observer := harness.ObserveCluster(cluster)
	entriesBefore, err := observer.BlocklistEntries(ctx)
	if err != nil {
		t.Fatal(err)
	}
	// The fence is lifted only after the stale side is released, in the
	// same order on success and on failure. Cleanups run in reverse, so this
	// one, registered after the actor's, SUT's and mount's own, releases
	// them first; when one of them cannot be released, the fence stays and
	// the retained resource is reported. A failed step is final and is not
	// retried: a second call can report success without the first outcome,
	// such as kernelmount's Terminate after an ambiguous unmount removed
	// its helper.
	released := 0
	var releaseErr error
	releaseStale := func(ctx context.Context) error {
		steps := []struct {
			name    string
			release func() error
		}{
			{"actor", func() error { return actor.stop(ctx) }},
			{"SUT", func() error { return staleSUT.Terminate(ctx) }},
			{"mount", func() error { return harness.TerminateCephFS(t, ctx, stale) }},
		}
		for ; releaseErr == nil && released < len(steps); released++ {
			if err := steps[released].release(); err != nil {
				releaseErr = fmt.Errorf("the stale %s is retained: %w", steps[released].name, err)
				break
			}
			t.Logf("CEPHFS_KERNEL_STALE_RELEASED %s", steps[released].name)
		}
		return releaseErr
	}
	fence, err := override.AddBlocklist(ctx, cluster, staleSession.Address, 30*time.Minute)
	fenceRestored := false
	t.Cleanup(func() {
		if fenceRestored || fence == nil {
			return
		}
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		if err := releaseStale(cleanup); err != nil {
			t.Errorf("the owned blocklist entry %s stays: %v", fence.Address(), err)
			return
		}
		if err := fence.Restore(cleanup); err != nil {
			t.Errorf("restore the owned blocklist entry: %v", err)
			return
		}
		t.Logf("CEPHFS_KERNEL_FENCE_RESTORED %s after the stale side", fence.Address())
	})
	if err != nil {
		t.Fatal(err)
	}
	entries, err := observer.BlocklistEntries(ctx)
	if err != nil || !slices.ContainsFunc(entries, func(e ceph.BlocklistEntry) bool { return !e.Range && e.Address == fence.Address() }) {
		t.Fatalf("the blocklist lacks the owned entry %s: %+v, %v", fence.Address(), entries, err)
	}
	// The MDS removes the session of the fenced address.
	started := time.Now()
	_, _, err = boundedPoll(ctx, realPollClock, 2*time.Minute, time.Second, func(probe context.Context) (bool, bool, error) {
		sessions, err := cephfssession.List(probe, fs)
		gone := !slices.ContainsFunc(sessions, func(s cephfssession.Session) bool { return s.Address == staleSession.Address })
		return gone, gone, err
	})
	if err != nil {
		t.Fatal(err)
	}
	removedAfter := time.Since(started)
	t.Logf("CEPHFS_KERNEL_EVICTED session=%d address=%s entry=%s after=%s", staleSession.ID, staleSession.Address, fence.Address(), removedAfter.Round(time.Second))
	if !sessionOpen(t, ctx, fs, bystanderSession.ID) {
		t.Fatalf("the bystander's session %d went with the fenced one", bystanderSession.ID)
	}
	if _, inode := writeMountPayload(t, ctx, other, "bystander", "ctg-evict-bystander"); inode == "" {
		t.Fatal("the bystander's write returned no inode")
	}

	// The stale descriptor and the stale mount.
	staleRead := actor.do(t, ctx, 2*time.Minute, "pread", map[string]any{"offset": 0, "size": 8193})
	if r := peer.do(t, ctx, time.Minute, "lock", region); r.Errno != 0 {
		t.Fatalf("peer after eviction: %+v", r)
	}
	if err := peer.stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := peerSUT.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("kernel=%s options=%s original=%s read=%+v", harness.ExecOutput(t, ctx, staleSUT, "uname", "-r"), stale.Mount.Options, stale.Mount.SessionAddress, staleRead)
	if got := consumerDigest(t, ctx, other, "baseline"); got != patternDigest("ctg-evict-baseline", 8192) {
		t.Fatalf("peer baseline %s", got)
	}
	if policy == "clean" {
		// New path I/O drives session establishment. A failed read on the
		// stale descriptor alone need not open an MDS session.
		code, out, e := harness.SessionExec(ctx, staleSUT, "sha256sum", "/data/baseline")
		if e != nil || (code == 0 && !strings.HasPrefix(out, patternDigest("ctg-evict-baseline", 8192))) || (code != 0 && !strings.Contains(out, "Input/output error") && !strings.Contains(out, "I/O error")) {
			t.Fatalf("fresh read %d %s %v", code, out, e)
		}
		t.Logf("fresh open with old descriptor: %d %s", code, out)
		digest, _ := writeMountPayload(t, ctx, staleSUT, "reconnected", "ctg-clean")
		if consumerDigest(t, ctx, other, "reconnected") != digest {
			t.Fatal("fresh write not visible")
		}
		current, _, err := boundedPoll(ctx, realPollClock, 2*time.Minute, time.Second, func(probe context.Context) (cephfssession.Session, bool, error) {
			s, e := stale.CurrentSession(probe)
			return s, e == nil && s.Address != staleSession.Address, nil
		})
		observed, _, observeErr := stale.Observe(ctx)
		if err != nil || observeErr != nil || observed.MountID != stale.Mount.MountID || observed.SessionAddress != staleSession.Address || !fencedErrno(staleRead.Errno) {
			t.Fatalf("reconnect %+v %+v %v %v read=%+v", current, observed, err, observeErr, staleRead)
		}
		t.Logf("reconnected session=%d endpoint=%s", current.ID, current.Address)
		if err := actor.stop(ctx); err != nil {
			t.Fatal(err)
		}
		if consumerDigest(t, ctx, staleSUT, "baseline") != patternDigest("ctg-evict-baseline", 8192) {
			t.Fatal("lost baseline")
		}
	} else {
		staleWrite := actor.do(t, ctx, 2*time.Minute, "pwrite", map[string]any{"offset": 0, "hex": patternHex("ctg-evict-stale", 4096)})
		staleLookup := actor.do(t, ctx, 2*time.Minute, "stat", map[string]any{"path": "/data/marker-lookup"})
		kernel := strings.TrimSpace(harness.ExecOutput(t, ctx, staleSUT, "uname", "-r"))
		t.Logf("CEPHFS_KERNEL_STALE kernel=%s recover_session=no read=%d/%q write=%d/%q lookup=%d/%q", kernel, staleRead.Errno, staleRead.Error, staleWrite.Errno, staleWrite.Error, staleLookup.Errno, staleLookup.Error)
		// With recover_session=no the kernel client keeps the fenced state, and
		// its operations fail with EACCES (Linux 6.8, as qualified) or EIO.
		if !fencedErrno(staleWrite.Errno) || !fencedErrno(staleLookup.Errno) {
			t.Fatalf("the fenced client's write %+v or lookup %+v did not fail with EACCES or EIO", staleWrite, staleLookup)
		}

	}
	// Deliberate recovery: a new mount, a new client instance.
	replacement := startKernelMount(t, ctx, cluster, config)
	replacementSession := checkKernelMountIdentity(t, ctx, admin, fs, replacement, volume.Path, grants[0].AuthID)
	if replacementSession.ID == staleSession.ID || replacementSession.Address == staleSession.Address {
		t.Fatalf("the replacement reuses the fenced client: %+v %+v", replacementSession, staleSession)
	}
	healthy := startMountConsumer(t, ctx, replacement)
	if got := consumerDigest(t, ctx, healthy, "baseline"); got != patternDigest("ctg-evict-baseline", 8192) {
		t.Fatalf("the replacement reads the baseline as %s", got)
	}
	marker, _ := writeMountPayload(t, ctx, healthy, "marker", "ctg-evict-marker")
	if policy == "" {
		staleOverwrite := actor.do(t, ctx, 2*time.Minute, "overwrite", map[string]any{"path": "/data/marker", "hex": patternHex("ctg-evict-corrupt", 4096)})
		if !fencedErrno(staleOverwrite.Errno) {
			t.Fatalf("the fenced client overwrote the marker: %+v", staleOverwrite)
		}
	}
	state := cephFSAdmin(t, ctx, cluster, fs.FilesystemName, "read", "", "", "", baselinePath, markerPath)
	if state.Files[baselinePath].SHA256 != patternDigest("ctg-evict-baseline", 8192) || state.Files[markerPath].SHA256 != marker {
		t.Fatalf("the administrator reads %+v, want the baseline and marker %s", state.Files, marker)
	}

	// Release the stale side before the owned entry: actor, SUT, mount.
	if err := releaseStale(ctx); err != nil {
		t.Fatal(err)
	}
	entriesHeld, err := observer.BlocklistEntries(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := fence.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	fenceRestored = true
	entriesAfter, err := observer.BlocklistEntries(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var cephCreated []string
	for _, e := range entriesHeld {
		if e.Address == fence.Address() {
			if slices.ContainsFunc(entriesAfter, func(a ceph.BlocklistEntry) bool { return a.Address == e.Address }) {
				t.Fatalf("the owned entry %s stays after Restore", e.Address)
			}
			continue
		}
		if !slices.ContainsFunc(entriesAfter, func(a ceph.BlocklistEntry) bool { return a.Address == e.Address }) {
			t.Fatalf("Restore removed entry %s, which the test does not own", e.Address)
		}
		if !slices.ContainsFunc(entriesBefore, func(b ceph.BlocklistEntry) bool { return b.Address == e.Address }) {
			cephCreated = append(cephCreated, e.Address)
		}
	}
	t.Logf("CEPHFS_KERNEL_BLOCKLIST owned=%s ceph_created=%v before=%d after=%d", fence.Address(), cephCreated, len(entriesBefore), len(entriesAfter))

	if !sessionOpen(t, ctx, fs, bystanderSession.ID) || !sessionOpen(t, ctx, fs, replacementSession.ID) {
		t.Fatalf("the bystander's %d or the replacement's %d session closed", bystanderSession.ID, replacementSession.ID)
	}
	if got := consumerDigest(t, ctx, other, "marker"); got != marker {
		t.Fatalf("the bystander reads the marker as %s, want %s", got, marker)
	}
	for _, c := range []testcontainers.Container{healthy, other} {
		if err := c.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("CEPHFS_KERNEL_EVICTION_RESULT stale_session=%d stale_address=%s stale_dev=%s replacement_session=%d bystander_session=%d actor=%+v", staleSession.ID,
		staleSession.Address, stale.Mount.SuperblockDevice, replacementSession.ID, bystanderSession.ID, actor.First.Identity)
}

// fencedErrno reports whether errno is a result of an operation of a fenced
// kernel client with recover_session=no.
func fencedErrno(errno int) bool { return errno == int(syscall.EACCES) || errno == int(syscall.EIO) }
