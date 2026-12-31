package expect_test

import (
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/expect"
)

// The status and the check codes are those of the baseline, but one more OSD
// is down and a sticky mute has outlived its check.
func ExampleHealthBaseline_Evaluate() {
	const fsid = "44444444-4444-4444-8444-444444444444"
	baseline := ceph.HealthSnapshot{FSID: fsid, Status: "HEALTH_WARN",
		Checks: map[string]ceph.HealthCheck{"OSD_DOWN": {Severity: "HEALTH_WARN", Summary: "1 osds down", Count: 1}},
	}
	// ... set and unset noout with its check muted while the SUT runs ...
	observed := ceph.HealthSnapshot{FSID: fsid, Status: "HEALTH_WARN",
		Checks: map[string]ceph.HealthCheck{"OSD_DOWN": {Severity: "HEALTH_WARN", Summary: "2 osds down", Count: 2}},
		Mutes:  []ceph.HealthMute{{Code: "OSDMAP_FLAGS", Count: 1, Sticky: true}},
	}
	result, err := expect.HealthBaseline{Snapshot: baseline}.Evaluate(observed)
	if err != nil {
		panic(err) // invalid baseline or malformed observation: no verdict
	}
	fmt.Println(result.Matched)
	for _, m := range result.Mismatches {
		fmt.Println(m)
	}
	// Output:
	// false
	// OSDMAP_FLAGS mute-added: want absent, observed count=1 sticky=true expires=none
	// OSD_DOWN count: want 1, observed 2
}
