package integration_test

import (
	"fmt"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// Small logical devices use an explicit preparation profile that skips mClock's
// startup I/O benchmark. The scheduler is unchanged. Separate controls
// retain the native benchmark. Each case owns a fresh bridge cluster and
// checks only what it owns, so CEPH_TEST_PARALLEL runs cases side by side.
func TestSmallOSDBlockSizeTopology(t *testing.T) {
	testgate.Docker(t)
	for _, mib := range []int64{64, 128, 256, 512} {
		for _, ram := range []bool{false, true} {
			name := "disk"
			if ram {
				name = "ram"
			}
			t.Run(fmt.Sprintf("%s-%dMiB-skip-benchmark", name, mib), func(t *testing.T) {
				harness.ParallelWhenEnabled(t)
				testSmallOSDBlockSize(t, mib<<20, ram, true)
			})
		}
	}
	for _, ram := range []bool{false, true} {
		name := "disk"
		if ram {
			name = "ram"
		}
		t.Run(name+"-512MiB-native-benchmark", func(t *testing.T) {
			harness.ParallelWhenEnabled(t)
			testSmallOSDBlockSize(t, 512<<20, ram, false)
		})
	}
}
