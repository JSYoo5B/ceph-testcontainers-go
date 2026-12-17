package gwbase

import (
	"reflect"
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

// AfterPlacementCommits advances a captured period through matching commits.
func AfterPlacementCommits(c *ceph.Container, base map[string]any) map[string]any {
	h := placementHistory(c)
	h.Lock()
	defer h.Unlock()
	for _, change := range h.changes {
		if reflect.DeepEqual(change[0], base) {
			base = change[1]
		}
	}
	return base
}
