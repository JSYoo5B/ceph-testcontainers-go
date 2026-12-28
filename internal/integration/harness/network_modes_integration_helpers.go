package harness

import (
	"os"
	"slices"
	"testing"
)

// networkMode is one Docker network mode that a test runs its cluster in.
type networkMode struct {
	// Name is "host" or "bridge", the name of the test's subtest.
	Name string
	// Host means ceph.WithHostNetwork.
	Host bool
}

// NetworkModes returns the network modes that a test runs in this process.
// supported lists the modes the test can run in, its default first: host for
// the RADOS products, whose clients reach every daemon at the address its map
// advertises, and bridge for RGW's single HTTP endpoint. CEPH_TEST_NETWORK
// selects one of them, or the test's default with the value "default"; unset,
// the test runs in each. Pull requests run the default mode, and Periodic and
// release checks run every mode.
func NetworkModes(t *testing.T, supported ...string) []networkMode {
	t.Helper()
	for _, mode := range supported {
		if mode != "host" && mode != "bridge" {
			t.Fatalf("unknown network mode %q", mode)
		}
	}
	selected := supported
	if mode := os.Getenv("CEPH_TEST_NETWORK"); mode == "default" {
		selected = supported[:1]
	} else if mode != "" {
		if mode != "host" && mode != "bridge" {
			t.Fatalf("CEPH_TEST_NETWORK=%q: want default, host or bridge", mode)
		}
		if !slices.Contains(supported, mode) {
			t.Skipf("not applicable: CEPH_TEST_NETWORK=%s, the test runs only in %v", mode, supported)
		}
		selected = []string{mode}
	}
	modes := make([]networkMode, 0, len(selected))
	for _, mode := range selected {
		modes = append(modes, networkMode{Name: mode, Host: mode == "host"})
	}
	return modes
}
