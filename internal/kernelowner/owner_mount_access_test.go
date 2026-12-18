package kernelowner

import (
	"strings"
	"testing"
)

// TestMountAccessModeIsPerMount reports a CephFS mount's own access mode
// from its per-mount options: a read-only mount of a writable superblock is
// read-only, and a writable one is not.
func TestMountAccessModeIsPerMount(t *testing.T) {
	for _, mode := range []string{"ro", "rw"} {
		t.Run(mode, func(t *testing.T) {
			e := newEngine(t)
			line := strings.Replace(mountLine("50", "0:50", cephfsMounted, fsid), " rw,relatime ", " "+mode+",relatime ", 1)
			write(t, e.dockerd(t), line)
			e.cephfsRecord(t, cephfsMounted, "confirmed")
			reply := e.run(t, "observe", cephfsMounted, "5")
			current, _ := reply["current"].(map[string]any)
			if reply["state"] != "present" || current == nil || current["read_only"] != (mode == "ro") || !strings.HasPrefix(current["options"].(string), "rw,") {
				t.Fatalf("observe: %v", reply)
			}
		})
	}
}
