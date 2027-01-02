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
//
// Every size boots on disk and in RAM, and is checked for its logical size and
// a short write. The size changes nothing else, so only the smallest one and
// one native benchmark control also restart, backfill and drain OSDs.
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
				testSmallOSDBlockSize(t, smallOSDCase{size: mib << 20, ram: ram, skipBenchmark: true, recovery: mib == 64})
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
			testSmallOSDBlockSize(t, smallOSDCase{size: 512 << 20, ram: ram, recovery: !ram})
		})
	}
}
