//go:build all || (integration && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

package rbd_test

import (
	"encoding/json"
	"testing"
)

// TestRBDMirrorSnapshotBytes checks the copied size read from status
// descriptions with and without last_snapshot_bytes, and that an incomplete
// copy or a field against the release's expectation is not accepted.
func TestRBDMirrorSnapshotBytes(t *testing.T) {
	const first, second = 4 << 20, 1 << 20
	for name, tc := range map[string]struct {
		baseline, final string
		reportsLast     bool
		want            int64
		refused         bool
	}{
		"last":                    {`{"bytes_per_snapshot":4194304.0,"last_snapshot_bytes":4194304}`, `{"bytes_per_snapshot":2621440.0,"last_snapshot_bytes":1048576}`, true, second, false},
		"last is zero":            {`{"bytes_per_snapshot":4194304.0,"last_snapshot_bytes":4194304}`, `{"bytes_per_snapshot":2097152.0,"last_snapshot_bytes":0}`, true, 0, false},
		"last is missing":         {`{"bytes_per_snapshot":4194304.0}`, `{"bytes_per_snapshot":2621440.0}`, true, 0, true},
		"mean":                    {`{"bytes_per_snapshot":4194304.0}`, `{"bytes_per_snapshot":2621440.0}`, false, second, false},
		"mean of a partial copy":  {`{"bytes_per_snapshot":4194304.0}`, `{"bytes_per_snapshot":2359296.0}`, false, second / 2, false},
		"mean without a new copy": {`{"bytes_per_snapshot":4194304.0}`, `{"bytes_per_snapshot":2097152.0}`, false, 0, false},
		"unexpected last":         {`{"bytes_per_snapshot":4194304.0}`, `{"bytes_per_snapshot":2621440.0,"last_snapshot_bytes":0}`, false, 0, true},
		"other baseline":          {`{"bytes_per_snapshot":2097152.0}`, `{"bytes_per_snapshot":2621440.0}`, false, 0, true},
		"no baseline mean":        {`{}`, `{"bytes_per_snapshot":2621440.0}`, false, 0, true},
		"no mean":                 {`{"bytes_per_snapshot":4194304.0}`, `{}`, false, 0, true},
	} {
		t.Run(name, func(t *testing.T) {
			var baseline, final rbdMirrorSnapshotBytes
			if err := json.Unmarshal([]byte(tc.baseline), &baseline); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal([]byte(tc.final), &final); err != nil {
				t.Fatal(err)
			}
			got, err := final.copied(baseline, first, tc.reportsLast)
			if (err != nil) != tc.refused || got != tc.want {
				t.Fatalf("copied = %d, %v; want %d, refused=%t", got, err, tc.want, tc.refused)
			}
		})
	}
}
