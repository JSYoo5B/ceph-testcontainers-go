package gwbase

import (
	"encoding/json"
	"slices"
	"sync"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// A cluster's placement writer and the multisite fixture use different locks.
// Retain immutable validated before/after pairs to bridge only exact commits.
type placementCommits struct {
	sync.Mutex
	changes [][2]map[string]any
}

func placementHistory(c *ceph.Container) *placementCommits {
	return servicehook.Extension(c, "rgw.placementCommits", func() any { return new(placementCommits) }).(*placementCommits)
}

// RecordPlacementCommit records a verified placement-only transition.
func RecordPlacementCommit(c *ceph.Container, before, after map[string]any) {
	h := placementHistory(c)
	h.Lock()
	defer h.Unlock()
	h.changes = append(h.changes, [2]map[string]any{before, after})
}

// PlacementCommits returns a snapshot of the cluster's verified placement
// transitions in publication order. The period documents are immutable.
func PlacementCommits(c *ceph.Container) [][2]map[string]any {
	h := placementHistory(c)
	h.Lock()
	defer h.Unlock()
	return slices.Clone(h.changes)
}

// AlignPromotionMarkers updates the local staging snapshot for comparison.
// The fork that promoted this master predates the commit's metadata markers.
// Only that fork can still carry the previous master's markers.
func AlignPromotionMarkers(staging, current map[string]any) {
	predecessor, _ := current["predecessor_uuid"].(string)
	epoch, _ := current["realm_epoch"].(json.Number)
	if staging != nil && predecessor != "" && epoch != "" &&
		staging["predecessor_uuid"] == predecessor && staging["realm_epoch"] == epoch {
		staging["sync_status"] = current["sync_status"]
	}
}

// PeriodPolicy copies a native period without its commit lineage.
func PeriodPolicy(period map[string]any) map[string]any {
	data, _ := json.Marshal(period)
	policy, _ := DecodeObject(data)
	// These fields describe a native fork/commit's lineage rather than policy.
	for _, key := range []string{"id", "epoch", "realm_epoch", "predecessor_uuid"} {
		delete(policy, key)
	}
	if periodMap, ok := policy["period_map"].(map[string]any); ok {
		delete(periodMap, "id")
	}
	return policy
}
