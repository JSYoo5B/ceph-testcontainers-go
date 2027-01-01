package harness

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// kernelRBDBusImage writes to the engine kernel's RBD bus from a privileged
// container; it needs only a shell.
const kernelRBDBusImage = "busybox:1.37.0"

// RemoveKernelRBDDevice unmaps the kernel RBD device with the bus ID id
// through the engine kernel's RBD bus, outside every fixture and owner
// record, as an operator's unmap would, and requires the device to be gone.
// The kernel then hands the ID, the /dev/rbdN name and the block numbers to
// the next mapping.
func RemoveKernelRBDDevice(t *testing.T, ctx context.Context, id string) {
	t.Helper()
	bus, err := testcontainers.Run(ctx, kernelRBDBusImage, testcontainers.WithEntrypoint("sleep", "infinity"),
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) { h.Privileged = true }))
	testcontainers.CleanupContainer(t, bus, testcontainers.StopTimeout(0))
	if err != nil {
		t.Fatal(err)
	}
	// A kernel with single_major, the default, takes removals only on
	// remove_single_major.
	code, r, err := bus.Exec(ctx, []string{"sh", "-c", `set -e; f=/sys/bus/rbd/remove
[ -e /sys/bus/rbd/remove_single_major ] && f=/sys/bus/rbd/remove_single_major
echo "$1" > "$f"; ! [ -e "/sys/bus/rbd/devices/$1" ]`, "sh", id}, tcexec.Multiplexed())
	if err != nil {
		t.Fatal(err)
	}
	out, _ := io.ReadAll(r)
	if code != 0 {
		t.Fatalf("remove kernel RBD device %s: exit %d: %s", id, code, strings.TrimSpace(string(out)))
	}
	if err := bus.Terminate(ctx, testcontainers.StopTimeout(0)); err != nil {
		t.Fatal(err)
	}
}
