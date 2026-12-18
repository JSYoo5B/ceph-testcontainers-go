//go:build integration && ci_optional && (ci_batch_krbd_fixture || ci_batch_krbd_filesystem)

package rbd_test

import (
	"context"
	"encoding/json"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
	"github.com/testcontainers/testcontainers-go"
)

// The live growth scenarios keep three sizes apart: the image size that
// the cluster records, the size of the kernel mapping that the engine
// kernel's RBD bus reports, and the capacity of the block device that the
// SUT opens. A filesystem on the device is a fourth, which only the SUT's
// own resize changes.

// imageSize is the size of the image that the cluster records, through
// librbd.
func imageSize(t *testing.T, ctx context.Context, admin testcontainers.Container, spec string) int64 {
	t.Helper()
	var info struct {
		Size int64 `json:"size"`
	}
	if err := json.Unmarshal([]byte(harness.ExecOutput(t, ctx, admin, "rbd", "info", "--format", "json", spec)), &info); err != nil || info.Size <= 0 {
		t.Fatalf("rbd info %s: %v", spec, err)
	}
	return info.Size
}

// deviceCapacity is the capacity in bytes of the block device at path, as
// the process in ctr that opens it sees it.
func deviceCapacity(t *testing.T, ctx context.Context, ctr testcontainers.Container, path string) int64 {
	t.Helper()
	out := harness.ExecOutput(t, ctx, ctr, "blockdev", "--getsize64", path)
	size, err := strconv.ParseInt(out, 10, 64)
	if err != nil {
		t.Fatalf("blockdev --getsize64 %s printed %q: %v", path, out, err)
	}
	return size
}

// sameMapping reports whether two observations name one kernel mapping:
// device, block numbers, image, snapshot and kernel client, whatever its
// size.
func sameMapping(a, b kernelclient.RBDMapping) bool {
	a.SizeBytes, b.SizeBytes = 0, 0
	return a == b
}

// waitMappingSize waits until the fixture's mapping reports size bytes and
// requires it to stay the mapping that Run confirmed.
func waitMappingSize(t *testing.T, ctx context.Context, m *krbd.Container, size int64) kernelclient.RBDMapping {
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for {
		observed, err := m.Observe(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !sameMapping(*observed, m.Device) {
			t.Fatalf("the mapping %+v is not the one Run confirmed, %+v", *observed, m.Device)
		}
		if observed.SizeBytes == size {
			return *observed
		}
		if time.Now().After(deadline) {
			t.Fatalf("the mapping still reports %d bytes, want %d", observed.SizeBytes, size)
		}
		time.Sleep(time.Second)
	}
}

// waitDeviceCapacity waits until the block device at path in ctr has size
// bytes.
func waitDeviceCapacity(t *testing.T, ctx context.Context, ctr testcontainers.Container, path string, size int64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for {
		got := deviceCapacity(t, ctx, ctr, path)
		if got == size {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the device %s still has %d bytes, want %d", path, got, size)
		}
		time.Sleep(time.Second)
	}
}

// liveRounds reads the rounds that a live workload has completed. A
// workload replaces the count after each round, so no count yet means none;
// a count it cannot read whole fails the test.
func liveRounds(t *testing.T, ctx context.Context, ctr testcontainers.Container) int {
	t.Helper()
	out := harness.ExecOutput(t, ctx, ctr, "sh", "-c", "if [ -e /tmp/rounds ]; then cat /tmp/rounds; else echo 0; fi")
	rounds, err := strconv.Atoi(out)
	if err != nil {
		t.Fatalf("the workload's rounds read %q: %v", out, err)
	}
	return rounds
}

// waitLiveRounds waits until the workload has completed more than after
// rounds and requires it to be still running.
func waitLiveRounds(t *testing.T, ctx context.Context, ctr testcontainers.Container, after int) int {
	t.Helper()
	deadline := time.Now().Add(2 * time.Minute)
	for {
		if rc, done := harness.BackgroundExit(t, ctx, ctr, "live"); done {
			t.Fatalf("the live workload ended with %s before it was stopped", rc)
		}
		if rounds := liveRounds(t, ctx, ctr); rounds > after {
			return rounds
		}
		if time.Now().After(deadline) {
			t.Fatalf("the live workload completed no round after round %d", after)
		}
		time.Sleep(time.Second)
	}
}

// stopLive stops the live workload at its next round and requires it to
// end without a failed round.
func stopLive(t *testing.T, ctx context.Context, ctr testcontainers.Container) int {
	t.Helper()
	harness.ExecOutput(t, ctx, ctr, "touch", "/tmp/stop")
	if rc := harness.WaitBackground(t, ctx, ctr, "live", 3*time.Minute); rc != "0" {
		t.Fatalf("the live workload exited %s", rc)
	}
	return liveRounds(t, ctx, ctr)
}

// removeProbe removes a container that a check started, under a deadline
// of its own: the caller's may be spent, and a removal must neither hang
// the check nor pass unconfirmed. It returns the removal's error.
func removeProbe(ctx context.Context, probe testcontainers.Container) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	return probe.Terminate(cleanup)
}
