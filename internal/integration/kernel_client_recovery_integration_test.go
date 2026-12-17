//go:build integration && ci_optional && ci_batch_kernel_client_recovery

//ci: timeout=50m job-timeout=60 image-roles=essential,client,cephfs

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/wait"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/kernelmount"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
)

const (
	ownerLossVictimEnv = "CTG_KERNEL_OWNER_LOSS_VICTIM"
	ownerLossDirEnv    = "CTG_KERNEL_OWNER_LOSS_DIR"
	ownerLossPool      = "krbd"
	ownerLossFS        = "kmount"
	ownerLossConsumer  = "busybox:1.37.0"
	// The probe reads the engine's kernel state from the host PID
	// namespace; it changes nothing.
	ownerLossProbeImage = "busybox:1.37.0"
	// ownerLossTimeout is the fixtures' Timeout: after the cluster is gone,
	// the kernel client gives up on it after this long, which bounds every
	// release.
	ownerLossTimeout = 30 * time.Second
)

// ownerLossCheckpoint is what a victim reports before it is killed: the
// records it confirmed and, for hand-off, its consumers.
type ownerLossCheckpoint struct {
	Mode      string                   `json:"mode"`
	Mapping   string                   `json:"mapping"`
	Mount     string                   `json:"mount"`
	Device    kernelclient.RBDMapping  `json:"device"`
	Mounted   kernelclient.CephFSMount `json:"mounted"`
	Consumers []string                 `json:"consumers"`
	Payload   string                   `json:"payload"`
}

// The victims: confirmed creation, SUT hand-off with consumers that hold the
// device and the mount, and a map and a mount that are still in the kernel
// when the owner dies, because their pool is full or their OSDs paused.
var ownerLossModes = []string{"creation", "handoff", "uncertain-krbd", "uncertain-cephfs"}

// TestKernelClientOwnerLoss SIGKILLs separate go test processes that own
// kernel RBD mappings and CephFS kernel mounts of their own clusters, lets
// Ryuk remove their helpers, consumers and clusters, and requires a later
// Recover without their handles to release exactly what they left, after a
// refused conflicting allocation and a retained busy device, while this
// process's own live mapping and mount of a same-named image and filesystem
// stay. A victim in this process's own cluster, whose helpers are removed,
// is recovered while the live mapping and mount of the same image and
// filesystem keep their identity, watcher and I/O, and the record of a gone
// owner whose device ID a new mapping of the same image reuses is retired
// without touching the replacement. Each release is confirmed from the
// engine kernel independently, and a fresh mapping and mount do bounded I/O
// afterwards.
func TestKernelClientOwnerLoss(t *testing.T) {
	if mode := os.Getenv(ownerLossVictimEnv); mode != "" {
		runOwnerLossVictim(t, mode, os.Getenv(ownerLossDirEnv))
		return
	}
	if os.Getenv("TESTCONTAINERS_RYUK_DISABLED") == "true" {
		t.Fatal("owner-loss recovery needs Ryuk enabled")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Minute)
	defer cancel()
	cluster, admin, fs, client := ownerLossCluster(t, ctx)
	helperImage := harness.StaticFacts(cluster).Images.Client

	// The live concurrent owner: this process's mapping and mount of the
	// same image and filesystem names as the victims'.
	live := ownerLossMap(t, ctx, cluster, client, "subject", false)
	liveMount := ownerLossMount(t, ctx, cluster, fs, client)
	t.Cleanup(func() { ownerLossTerminate(t, live, liveMount) })
	if live.Device.Image != "subject" || liveMount.Mount.Type != "ceph" {
		t.Fatalf("live fixtures %+v %+v", live.Device, liveMount.Mount)
	}

	work := t.TempDir()
	for _, mode := range ownerLossModes {
		t.Run(mode, func(t *testing.T) {
			dir := filepath.Join(work, mode)
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			checkpoint := killOwnerLossVictim(t, ctx, dir, mode)
			waitConsumersGone(t, ctx, checkpoint.Consumers)
			left := waitOwnerGone(t, ctx, helperImage, live.RecordID, liveMount.RecordID)
			report, _ := json.Marshal(left.Resources)
			t.Logf("OWNER_LOSS_INVENTORY %s %s", mode, report)
			switch mode {
			case "creation", "handoff":
				requireOrphaned(t, ctx, helperImage, left, checkpoint)
				requireConflictRefused(t, ctx, cluster, client)
			default:
				requireUncertain(t, left, strings.TrimPrefix(mode, "uncertain-"))
			}
			if mode == "handoff" {
				requireRetainedWhileHeld(t, ctx, helperImage, checkpoint)
			}
			recovered := recoverAll(t, ctx, helperImage)
			report, _ = json.Marshal(recovered.Resources)
			t.Logf("OWNER_LOSS_RECOVERED %s %s", mode, report)
			for _, r := range recovered.Resources {
				if r.ID == live.RecordID || r.ID == liveMount.RecordID {
					if r.Outcome != kernelclient.OutcomeOwned || r.Action != "none" {
						t.Fatalf("Recover acted on the live owner's resource %+v", r)
					}
				}
			}
			requireKernelAbsent(t, ctx, checkpoint)
			requireLiveIntact(t, ctx, live, liveMount)
			_ = admin
		})
	}

	// A victim in this process's own cluster, of the live owner's image and
	// filesystem: its owner is gone once its helpers, which hold the leases,
	// are removed, as Ryuk removes the helpers of a killed owner, while the
	// cluster keeps running. The live mapping and mount are the bystanders
	// of the victim's cluster and image.
	t.Run("same-cluster bystander", func(t *testing.T) {
		victim := ownerLossMap(t, ctx, cluster, client, "subject", false)
		victimMount := ownerLossMount(t, ctx, cluster, fs, client)
		t.Cleanup(func() { ownerLossAbandoned(t, helperImage, victim.Terminate, victimMount.Terminate) })
		switch {
		case victim.Device.ClusterFSID != live.Device.ClusterFSID || victim.Device.ImageID != live.Device.ImageID:
			t.Fatalf("the victim %+v does not map the live owner's image %+v", victim.Device, live.Device)
		case victim.Device.ClientID == live.Device.ClientID || victim.Device.Device == live.Device.Device:
			t.Fatalf("the victim %+v shares the live owner's client or device %+v", victim.Device, live.Device)
		case victimMount.Mount.SuperblockDevice == liveMount.Mount.SuperblockDevice || !strings.Contains(victimMount.Mount.Options, "fsid="+live.Device.ClusterFSID):
			t.Fatalf("the victim's mount %+v is not a separate mount of the live owner's filesystem %+v", victimMount.Mount, liveMount.Mount)
		}
		for _, helper := range []testcontainers.Container{victim.Container, victimMount.Container} {
			if err := helper.Terminate(ctx); err != nil {
				t.Fatal(err)
			}
		}
		point := ownerLossCheckpoint{Mode: "same-cluster", Mapping: victim.RecordID, Device: victim.Device, Mount: victimMount.RecordID, Mounted: victimMount.Mount}
		left := waitOwnerGone(t, ctx, helperImage, live.RecordID, liveMount.RecordID)
		requireOrphaned(t, ctx, helperImage, left, point)
		recovered := recoverAll(t, ctx, helperImage)
		report, _ := json.Marshal(recovered.Resources)
		t.Logf("OWNER_LOSS_SAME_CLUSTER %s", report)
		for _, r := range recovered.Resources {
			switch r.ID {
			case live.RecordID, liveMount.RecordID:
				if r.Outcome != kernelclient.OutcomeOwned || r.Action != "none" {
					t.Fatalf("Recover acted on a bystander of the victim's cluster %+v", r)
				}
			case victim.RecordID, victimMount.RecordID:
				if r.Outcome != kernelclient.OutcomeReleased || r.Action != "release" {
					t.Fatalf("Recover did not release the victim's resource %+v", r)
				}
			}
		}
		requireKernelAbsent(t, ctx, point)
		requireLiveIntact(t, ctx, live, liveMount)
		status, err := rbd.ImageClients(ctx, cluster, ownerLossPool, "", "subject")
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(status.Watchers, func(w rbd.ImageWatcher) bool { return fmt.Sprintf("client%d", w.ClientID) == live.Device.ClientID }) {
			t.Fatalf("the live owner's watcher %s went with the victim: %+v", live.Device.ClientID, status.Watchers)
		}
		consumer, err := testcontainers.Run(ctx, ownerLossConsumer, testcontainers.WithEntrypoint("sleep", "infinity"),
			live.WithDevice("/dev/xvdb"), liveMount.WithMount("/data"))
		testcontainers.CleanupContainer(t, consumer)
		if err != nil {
			t.Fatal(err)
		}
		out := ownerLossExec(t, ctx, consumer, `set -e; yes bystander | head -c 1048576 > /tmp/p
dd if=/tmp/p of=/dev/xvdb bs=1048576 conv=fsync 2>/dev/null; dd if=/tmp/p of=/data/bystander bs=1048576 conv=fsync 2>/dev/null
a=$(sha256sum /tmp/p | cut -d' ' -f1); b=$(dd if=/dev/xvdb bs=1048576 count=1 2>/dev/null | sha256sum | cut -d' ' -f1); c=$(sha256sum /data/bystander | cut -d' ' -f1)
[ "$a" = "$b" ] && [ "$a" = "$c" ] && echo "$a"`)
		t.Logf("OWNER_LOSS_BYSTANDER_IO device=%s mount=%s payload=%s", live.Device.Path, liveMount.Mount.SuperblockDevice, out)
		if err := consumer.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
	})

	// The gone owner's device is unmapped outside the fixtures, and a new
	// mapping of the same image by the same identity gets its device ID,
	// /dev/rbdN name and block numbers: only the kernel client ID differs.
	// The record must not claim the replacement.
	t.Run("recycled replacement", func(t *testing.T) {
		victim := ownerLossMap(t, ctx, cluster, client, "subject", false)
		t.Cleanup(func() { ownerLossAbandoned(t, helperImage, victim.Terminate) })
		if err := victim.Container.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
		harness.RemoveKernelRBDDevice(t, ctx, victim.Device.Device)
		replacement := ownerLossMap(t, ctx, cluster, client, "subject", false)
		defer func() {
			if err := replacement.Terminate(context.WithoutCancel(ctx)); err != nil {
				t.Errorf("terminate the replacement: %v", err)
			}
		}()
		reused, old := replacement.Device, victim.Device
		if reused.Device != old.Device || reused.Path != old.Path || reused.Major != old.Major || reused.Minor != old.Minor || reused.ClientID == old.ClientID {
			t.Fatalf("the replacement %+v does not reuse the gone owner's device %+v with another client", reused, old)
		}
		inventory, err := kernelclient.Inspect(ctx, helperImage)
		if err != nil {
			t.Fatal(err)
		}
		if r := resourceOf(inventory, victim.RecordID); r == nil || r.Outcome != kernelclient.OutcomeReleased {
			t.Fatalf("the gone owner's record beside the replacement is %+v", r)
		}
		if r := resourceOf(inventory, replacement.RecordID); r == nil || r.Outcome != kernelclient.OutcomeOwned {
			t.Fatalf("the replacement's record is %+v", r)
		}
		recovered := recoverAll(t, ctx, helperImage)
		report, _ := json.Marshal(recovered.Resources)
		t.Logf("OWNER_LOSS_RECYCLED device=%s path=%s gone=%s replacement=%s %s", reused.Device, reused.Path, old.ClientID, reused.ClientID, report)
		if r := resourceOf(recovered, victim.RecordID); r == nil || r.Outcome != kernelclient.OutcomeReleased || r.Action != "retired" {
			t.Fatalf("Recover did not retire the gone owner's record: %+v", r)
		}
		if r := resourceOf(recovered, replacement.RecordID); r == nil || r.Outcome != kernelclient.OutcomeOwned || r.Action != "none" {
			t.Fatalf("Recover acted on the replacement: %+v", r)
		}
		if observed, err := replacement.Observe(ctx); err != nil || *observed != reused {
			t.Fatalf("the replacement changed: %+v, %v", observed, err)
		}
		if !ownerLossKernel(t, ctx).hasDevice(reused) {
			t.Fatalf("the kernel lost the replacement %+v", reused)
		}
		requireLiveIntact(t, ctx, live, liveMount)
	})

	t.Run("competing reclaimers", func(t *testing.T) {
		var wg sync.WaitGroup
		results := make([]error, 2)
		inventories := make([]*kernelclient.Inventory, 2)
		for i := range results {
			wg.Add(1)
			go func() {
				defer wg.Done()
				inventories[i], results[i] = kernelclient.Recover(ctx, helperImage)
			}()
		}
		wg.Wait()
		for i, err := range results {
			if err != nil && !errors.Is(err, kernelclient.ErrBusy) {
				t.Fatalf("reclaimer %d: %v", i, err)
			}
			if inventories[i] == nil {
				continue
			}
			for _, r := range inventories[i].Resources {
				if r.Action != "none" || r.Outcome != kernelclient.OutcomeOwned {
					t.Fatalf("reclaimer %d acted on %+v with nothing to recover", i, r)
				}
			}
		}
		t.Logf("OWNER_LOSS_COMPETING %v %v", results[0], results[1])
		requireLiveIntact(t, ctx, live, liveMount)
	})

	t.Run("fresh fixtures", func(t *testing.T) {
		fresh := ownerLossMap(t, ctx, cluster, client, "fresh", false)
		freshMount := ownerLossMount(t, ctx, cluster, fs, client)
		defer ownerLossTerminate(t, fresh, freshMount)
		consumer, err := testcontainers.Run(ctx, ownerLossConsumer, testcontainers.WithEntrypoint("sleep", "infinity"),
			fresh.WithDevice("/dev/xvdb"), freshMount.WithMount("/data"))
		testcontainers.CleanupContainer(t, consumer)
		if err != nil {
			t.Fatal(err)
		}
		out := ownerLossExec(t, ctx, consumer, `set -e; yes fresh | head -c 1048576 > /tmp/p
dd if=/tmp/p of=/dev/xvdb bs=1048576 conv=fsync 2>/dev/null; dd if=/tmp/p of=/data/fresh bs=1048576 conv=fsync 2>/dev/null
a=$(sha256sum /tmp/p | cut -d' ' -f1); b=$(dd if=/dev/xvdb bs=1048576 count=1 2>/dev/null | sha256sum | cut -d' ' -f1); c=$(sha256sum /data/fresh | cut -d' ' -f1)
[ "$a" = "$b" ] && [ "$a" = "$c" ] && echo "$a"`)
		t.Logf("OWNER_LOSS_FRESH device=%s mount=%s payload=%s", fresh.Device.Path, freshMount.Mount.SuperblockDevice, out)
		if err := consumer.Terminate(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

func ownerLossCluster(t *testing.T, ctx context.Context) (*ceph.Container, testcontainers.Container, *cephfs.Filesystem, *ceph.ClientConfig) {
	t.Helper()
	image, base := harness.IntegrationImages(t)
	cluster, admin := harness.NewServiceClusterRun(t, harness.CEPHFSRun, image, append(base,
		ceph.WithAuth(ceph.AuthConfig{KeyType: ceph.CipherAES}), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)),
		cephfs.WithFilesystems(cephfs.Config{Name: ownerLossFS}))...)
	fs := cephfs.Filesystems(cluster)[0]
	if err := fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: ownerLossPool, Application: "rbd", Replicas: 1, MinSize: 1, PGNum: 8}); err != nil {
		t.Fatal(err)
	}
	if err := rbd.InitPool(ctx, cluster, ownerLossPool); err != nil {
		t.Fatal(err)
	}
	for _, image := range []string{"subject", "fresh", "held"} {
		harness.ExecOutput(t, ctx, admin, "rbd", "create", ownerLossPool+"/"+image, "--size", "64")
	}
	client, err := cluster.CreateClient(ctx, "kernel-owner", ceph.ClientCaps{Mon: "profile rbd, allow r", MDS: "allow rw", OSD: "allow rwx"})
	if err != nil {
		t.Fatal(err)
	}
	return cluster, admin, fs, client
}

func ownerLossMap(t *testing.T, ctx context.Context, cluster *ceph.Container, client *ceph.ClientConfig, image string, exclusive bool) *krbd.Container {
	t.Helper()
	m, err := krbd.Run(ctx, harness.StaticFacts(cluster).Images.Client, krbd.WithConfig(krbd.Config{Cluster: cluster, Client: client,
		Pool: ownerLossPool, Image: image, Exclusive: exclusive, Timeout: ownerLossTimeout}))
	if err != nil {
		if m != nil {
			_ = m.Terminate(context.WithoutCancel(ctx))
		}
		if harness.KernelGateUnavailable(err, "rbd.bus") {
			t.Skip("the engine kernel has no RBD driver registered:", err)
		}
		t.Fatal(err)
	}
	return m
}

func ownerLossMount(t *testing.T, ctx context.Context, cluster *ceph.Container, fs *cephfs.Filesystem, client *ceph.ClientConfig) *kernelmount.Container {
	t.Helper()
	m, err := kernelmount.Run(ctx, harness.StaticFacts(cluster).Images.Client, kernelmount.WithConfig(kernelmount.Config{Filesystem: fs,
		Client: client, Timeout: ownerLossTimeout}))
	if err != nil {
		if m != nil {
			_ = m.Terminate(context.WithoutCancel(ctx))
		}
		if harness.KernelGateUnavailable(err, "cephfs.filesystem") {
			t.Skip("the engine kernel has no ceph filesystem type registered:", err)
		}
		t.Fatal(err)
	}
	return m
}

func ownerLossTerminate(t *testing.T, m *krbd.Container, mounted *kernelmount.Container) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	if err := harness.TerminateCephFS(t, ctx, mounted); err != nil {
		t.Errorf("terminate the mount: %v", err)
	}
	if err := m.Terminate(ctx); err != nil {
		t.Errorf("terminate the mapping: %v", err)
	}
}

// ownerLossAbandoned is the cleanup of a fixture whose helper a subtest
// removed: its Terminate can no longer reach the helper, so what a failed
// subtest left is recovered here.
func ownerLossAbandoned(t *testing.T, img string, terminate ...func(context.Context, ...testcontainers.TerminateOption) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	for _, f := range terminate {
		_ = f(ctx)
	}
	if _, err := kernelclient.Recover(ctx, img); err != nil {
		t.Errorf("recover what the subtest left: %v", err)
	}
}

func ownerLossExec(t *testing.T, ctx context.Context, ctr testcontainers.Container, script string) string {
	t.Helper()
	code, r, err := ctr.Exec(ctx, []string{"sh", "-c", script}, tcexec.Multiplexed())
	if err != nil {
		t.Fatal(err)
	}
	out, _ := io.ReadAll(r)
	if code != 0 {
		t.Fatalf("exit %d: %s", code, out)
	}
	return strings.TrimSpace(string(out))
}

// runOwnerLossVictim is the disposable owner. It reports its checkpoint and
// then waits to be killed; it never cleans up.
func runOwnerLossVictim(t *testing.T, mode, dir string) {
	ctx := context.Background()
	cluster, admin, fs, client := ownerLossCluster(t, ctx)
	point := ownerLossCheckpoint{Mode: mode}
	switch mode {
	case "creation", "handoff":
		m := ownerLossMap(t, ctx, cluster, client, "subject", false)
		mounted := ownerLossMount(t, ctx, cluster, fs, client)
		point.Mapping, point.Device, point.Mount, point.Mounted = m.RecordID, m.Device, mounted.RecordID, mounted.Mount
		if mode == "handoff" {
			consumer, err := testcontainers.Run(ctx, ownerLossConsumer, testcontainers.WithEntrypoint("sh", "-c", "exec 3</dev/xvdb; sleep infinity"),
				m.WithDevice("/dev/xvdb"), mounted.WithMount("/data"))
			if err != nil {
				t.Fatal(err)
			}
			point.Payload = ownerLossExec(t, ctx, consumer, `set -e; yes victim | head -c 1048576 > /tmp/p
dd if=/tmp/p of=/dev/xvdb bs=1048576 conv=fsync 2>/dev/null; dd if=/tmp/p of=/data/victim bs=1048576 conv=fsync 2>/dev/null; sha256sum /tmp/p | cut -d' ' -f1`)
			point.Consumers = []string{consumer.GetContainerID()}
		}
	case "uncertain-krbd", "uncertain-cephfs":
		// With the pool over its object quota, the map waits to watch the
		// image header after its reads complete; with the OSDs paused, the
		// mount waits for the MDS to journal its session. Each waits until
		// Timeout, and a short one lets the kernel end the command soon
		// after the owner is gone.
		if mode == "uncertain-krbd" {
			harness.ExecOutput(t, ctx, admin, "sh", "-c", `ceph osd pool set-quota `+ownerLossPool+` max_objects 1 &&
for i in $(seq 120); do ceph osd pool ls detail | grep "'`+ownerLossPool+`'" | grep -q full && exit 0; sleep 1; done; exit 1`)
		} else {
			harness.ExecOutput(t, ctx, admin, "ceph", "osd", "set", "pause")
		}
		done := make(chan error, 1)
		go func() {
			var err error
			if mode == "uncertain-krbd" {
				_, err = krbd.Run(ctx, harness.StaticFacts(cluster).Images.Client, krbd.WithConfig(krbd.Config{Cluster: cluster, Client: client,
					Pool: ownerLossPool, Image: "held", Timeout: 30 * time.Second}))
			} else {
				_, err = kernelmount.Run(ctx, harness.StaticFacts(cluster).Images.Client, kernelmount.WithConfig(kernelmount.Config{Filesystem: fs,
					Client: client, Timeout: 30 * time.Second}))
			}
			done <- err
		}()
		awaitKernelCommand(t, ctx, strings.TrimPrefix(mode, "uncertain-"), done)
	default:
		t.Fatalf("unknown victim mode %s", mode)
	}
	data, _ := json.Marshal(point)
	if err := os.WriteFile(filepath.Join(dir, "checkpoint.json"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	select {}
}

// awaitKernelCommand returns once the engine holds an intent record of kind,
// which exists only while its map or mount is in the kernel. It fails if
// that command ends first.
func awaitKernelCommand(t *testing.T, ctx context.Context, kind string, done <-chan error) {
	t.Helper()
	probe, err := testcontainers.Run(ctx, ownerLossProbeImage, testcontainers.WithEntrypoint("sleep", "infinity"),
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) { h.PidMode = "host"; h.Privileged = true }))
	testcontainers.CleanupContainer(t, probe)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.After(2 * time.Minute)
	for {
		select {
		case err := <-done:
			t.Fatalf("the kernel command ended before the victim was killed: %v", err)
		case <-deadline:
			t.Fatal("no kernel command was in progress")
		case <-time.After(time.Second):
		}
		out := ownerLossExec(t, ctx, probe, `grep -l '"phase": "intent"' /proc/1/root/run/ctg-kernel-clients/state/records/*.json 2>/dev/null | xargs -r grep -l '"kind": "`+kind+`"'; true`)
		if strings.TrimSpace(out) != "" {
			return
		}
	}
}

// killOwnerLossVictim starts a victim, SIGKILLs its process group at its
// checkpoint and returns the checkpoint. The controller's own deadline kills
// it in any case.
func killOwnerLossVictim(t *testing.T, ctx context.Context, dir, mode string) ownerLossCheckpoint {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestKernelClientOwnerLoss$", "-test.v", "-test.timeout=15m")
	cmd.Env = append(os.Environ(), ownerLossVictimEnv+"="+mode, ownerLossDirEnv+"="+dir)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	output := &bytes.Buffer{}
	cmd.Stdout, cmd.Stderr = output, output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	waited := false
	defer func() {
		if !waited {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			_ = <-exited
		}
	}()
	deadline := time.After(10 * time.Minute)
	for {
		select {
		case err := <-exited:
			waited = true
			t.Fatalf("the %s victim exited before its checkpoint: %v\n%s", mode, err, output)
		case <-deadline:
			t.Fatalf("the %s victim did not reach its checkpoint\n%s", mode, output)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Second):
		}
		data, err := os.ReadFile(filepath.Join(dir, "checkpoint.json"))
		if err != nil {
			continue
		}
		var point ownerLossCheckpoint
		if err := json.Unmarshal(data, &point); err != nil {
			t.Fatal(err)
		}
		if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
		_ = <-exited
		waited = true
		t.Logf("OWNER_LOSS_KILLED %s %s", mode, data)
		return point
	}
}

// waitOwnerGone waits until Ryuk removed the victim's helpers: every record
// but the live owner's is no longer owned and no command holds the lock.
func waitOwnerGone(t *testing.T, ctx context.Context, img string, live ...string) *kernelclient.Inventory {
	t.Helper()
	deadline := time.Now().Add(4 * time.Minute)
	for {
		inventory, err := kernelclient.Inspect(ctx, img)
		switch {
		case errors.Is(err, kernelclient.ErrBusy):
			t.Logf("OWNER_LOSS_BUSY %v", err)
		case err != nil:
			t.Fatal(err)
		default:
			gone := true
			for _, r := range inventory.Resources {
				if !slices.Contains(live, r.ID) && (r.Outcome == kernelclient.OutcomeOwned || r.Outcome == kernelclient.OutcomePending) {
					gone = false
				}
			}
			if gone {
				return inventory
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the victim's helpers outlived the reaper window: %v", err)
		}
		time.Sleep(5 * time.Second)
	}
}

// waitConsumersGone waits until Ryuk removed the victim's consumers. Ryuk
// removes the victim's containers in no fixed order: a record is no longer
// owned once its helper is gone, while a consumer can still hold the
// device and the mount.
func waitConsumersGone(t *testing.T, ctx context.Context, ids []string) {
	t.Helper()
	if len(ids) == 0 {
		return
	}
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = docker.Close() }()
	deadline := time.Now().Add(4 * time.Minute)
	for _, id := range ids {
		for {
			_, err := docker.ContainerInspect(ctx, id, mobycl.ContainerInspectOptions{})
			if errdefs.IsNotFound(err) {
				break
			}
			if ctx.Err() != nil {
				t.Fatal(ctx.Err())
			}
			if time.Now().After(deadline) {
				t.Fatalf("the victim's consumer %s outlived the reaper window: %v", id, err)
			}
			time.Sleep(2 * time.Second)
		}
	}
}

func resourceOf(inventory *kernelclient.Inventory, id string) *kernelclient.Resource {
	for i := range inventory.Resources {
		if inventory.Resources[i].ID == id {
			return &inventory.Resources[i]
		}
	}
	return nil
}

func requireOrphaned(t *testing.T, ctx context.Context, img string, inventory *kernelclient.Inventory, point ownerLossCheckpoint) {
	t.Helper()
	inventory, err := harness.InspectAfterConsumers(t, ctx, img, inventory, kernelclient.KindCephFSMount, point.Mount, point.Mounted.MountPoint)
	if err != nil {
		t.Fatal(err)
	}
	m, mounted := resourceOf(inventory, point.Mapping), resourceOf(inventory, point.Mount)
	if m == nil || mounted == nil || m.Outcome != kernelclient.OutcomeOrphaned || mounted.Outcome != kernelclient.OutcomeOrphaned {
		t.Fatalf("the victim's mapping %+v and mount %+v are not orphaned", m, mounted)
	}
	if m.RBD == nil || m.RBD.ClientID != point.Device.ClientID || m.RBD.Device != point.Device.Device {
		t.Fatalf("the orphaned mapping %+v is not the victim's %+v", m.RBD, point.Device)
	}
	if mounted.CephFS == nil || mounted.CephFS.SuperblockDevice != point.Mounted.SuperblockDevice {
		t.Fatalf("the orphaned mount %+v is not the victim's %+v", mounted.CephFS, point.Mounted)
	}
}

// requireUncertain requires the record of a creation the victim never
// confirmed, and no destructive verdict on it.
func requireUncertain(t *testing.T, inventory *kernelclient.Inventory, kind string) {
	t.Helper()
	for _, r := range inventory.Resources {
		if string(r.Kind) == kind && r.Phase == "intent" {
			if r.Outcome != kernelclient.OutcomeReleased && r.Outcome != kernelclient.OutcomeAmbiguous && r.Outcome != kernelclient.OutcomeOrphaned {
				t.Fatalf("the unconfirmed %s record %+v", kind, r)
			}
			t.Logf("OWNER_LOSS_UNCERTAIN %s %s %s", kind, r.Outcome, r.Detail)
			return
		}
	}
	t.Fatalf("no unconfirmed %s record: the victim died outside the creation boundary", kind)
}

// requireConflictRefused requires a new mapping to refuse while a gone
// owner's resources are unresolved, without leaving anything behind.
func requireConflictRefused(t *testing.T, ctx context.Context, cluster *ceph.Container, client *ceph.ClientConfig) {
	t.Helper()
	m, err := krbd.Run(ctx, harness.StaticFacts(cluster).Images.Client, krbd.WithConfig(krbd.Config{Cluster: cluster, Client: client,
		Pool: ownerLossPool, Image: "fresh"}))
	if m != nil {
		if terminateErr := m.Terminate(ctx); terminateErr != nil {
			t.Fatalf("terminate the refused mapping: %v", terminateErr)
		}
	}
	if !errors.Is(err, kernelclient.ErrUnresolved) {
		t.Fatalf("a new mapping beside orphaned resources returned %v, want ErrUnresolved", err)
	}
	t.Logf("OWNER_LOSS_REFUSED %v", err)
}

// requireRetainedWhileHeld opens the orphaned device in a holder container
// and requires Recover to retain the mapping without unmapping it, and the
// mount to stay too, since it is released only before the device.
func requireRetainedWhileHeld(t *testing.T, ctx context.Context, img string, point ownerLossCheckpoint) {
	t.Helper()
	holder, err := testcontainers.Run(ctx, ownerLossConsumer, testcontainers.WithEntrypoint("sh", "-ec", "exec 3</dev/xvdb; echo device-open; sleep infinity"),
		testcontainers.WithWaitStrategy(wait.ForLog("device-open").WithStartupTimeout(time.Minute)),
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) {
			h.Devices = append(h.Devices, container.DeviceMapping{PathOnHost: point.Device.Path, PathInContainer: "/dev/xvdb", CgroupPermissions: "r"})
		}))
	testcontainers.CleanupContainer(t, holder)
	if err != nil {
		t.Fatal(err)
	}
	inventory, err := kernelclient.Recover(ctx, img)
	var unresolved *kernelclient.UnresolvedError
	if !errors.As(err, &unresolved) {
		t.Fatalf("Recover with a held device returned %v", err)
	}
	m := resourceOf(inventory, point.Mapping)
	if m == nil || m.Outcome != kernelclient.OutcomeRetained {
		t.Fatalf("the held mapping %+v is not retained", m)
	}
	t.Logf("OWNER_LOSS_RETAINED %v", err)
	if !ownerLossKernel(t, ctx).hasDevice(point.Device) {
		t.Fatal("Recover unmapped a held device")
	}
	if err := holder.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
}

func recoverAll(t *testing.T, ctx context.Context, img string) *kernelclient.Inventory {
	t.Helper()
	inventory, err := kernelclient.Recover(ctx, img)
	if err != nil {
		t.Fatalf("Recover: %v", err)
	}
	return inventory
}

// ownerLossKernelState is the engine kernel's own view, read from the host
// PID namespace without the owner records.
type ownerLossKernelState struct {
	devices map[string]string // id -> client_id
	mounts  map[string]bool   // superblock device of ceph mounts
}

func (s ownerLossKernelState) hasDevice(d kernelclient.RBDMapping) bool {
	return s.devices[d.Device] == d.ClientID
}

func ownerLossKernel(t *testing.T, ctx context.Context) ownerLossKernelState {
	t.Helper()
	probe, err := testcontainers.Run(ctx, ownerLossProbeImage, testcontainers.WithEntrypoint("sleep", "infinity"),
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) { h.PidMode = "host"; h.Privileged = true }))
	testcontainers.CleanupContainer(t, probe)
	if err != nil {
		t.Fatal(err)
	}
	out := ownerLossExec(t, ctx, probe, `for d in /sys/bus/rbd/devices/*; do [ -e "$d/client_id" ] && echo "rbd ${d##*/} $(cat $d/client_id)"; done
for f in /proc/[0-9]*/mountinfo; do cat "$f" 2>/dev/null; done | awk '{for (i = 1; i <= NF; i++) if ($i == "-") { if ($(i+1) == "ceph") print "ceph", $3; break }}' | sort -u; true`)
	state := ownerLossKernelState{devices: map[string]string{}, mounts: map[string]bool{}}
	for _, line := range strings.Split(out, "\n") {
		f := strings.Fields(line)
		switch {
		case len(f) == 3 && f[0] == "rbd":
			state.devices[f[1]] = f[2]
		case len(f) == 2 && f[0] == "ceph":
			state.mounts[f[1]] = true
		}
	}
	if err := probe.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	return state
}

// requireKernelAbsent confirms from the kernel that the victim's mapping and
// mount are gone.
func requireKernelAbsent(t *testing.T, ctx context.Context, point ownerLossCheckpoint) {
	t.Helper()
	state := ownerLossKernel(t, ctx)
	t.Logf("OWNER_LOSS_KERNEL devices=%v ceph_mounts=%v", state.devices, state.mounts)
	if point.Mapping != "" && state.hasDevice(point.Device) {
		t.Fatalf("the victim's device %s of %s is still mapped", point.Device.Path, point.Device.ClientID)
	}
	if point.Mount != "" && state.mounts[point.Mounted.SuperblockDevice] {
		t.Fatalf("the victim's mount %s is still in a mount namespace", point.Mounted.SuperblockDevice)
	}
}

func requireLiveIntact(t *testing.T, ctx context.Context, live *krbd.Container, liveMount *kernelmount.Container) {
	t.Helper()
	if observed, err := live.Observe(ctx); err != nil || *observed != live.Device {
		t.Fatalf("the live owner's mapping changed: %+v, %v", observed, err)
	}
	if observed, _, err := liveMount.Observe(ctx); err != nil || observed.MountID != liveMount.Mount.MountID {
		t.Fatalf("the live owner's mount changed: %+v, %v", observed, err)
	}
	state := ownerLossKernel(t, ctx)
	if !state.hasDevice(live.Device) || !state.mounts[liveMount.Mount.SuperblockDevice] {
		t.Fatalf("the kernel lost the live owner's resources: %v %v", state.devices, state.mounts)
	}
}
