package ceph

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// CRUSHHierarchy records a native hierarchy bracketed by one OSDMap epoch.
// The maps describe advertised placement, not object existence or completed recovery.
type CRUSHHierarchy struct {
	FSID    string
	Epoch   uint32
	Buckets []CRUSHBucket
	Devices []CRUSHDevice
	Pools   []CRUSHPool
}

// CRUSHBucket preserves each native branch, including class shadow buckets.
// A shadow's Class is the suffix after the native tilde separator.
type CRUSHBucket struct {
	ID                int
	Name, Type, Class string
	Weight            float64
	Children          []CRUSHChild
}

// CRUSHChild identifies a child in one parent. Negative IDs name buckets.
// Weight is the CRUSH weight of this edge in native units divided by 65536.
type CRUSHChild struct {
	ID     int
	Weight float64
}

// CRUSHDevice joins a leaf to its OSDMap identity and independent OSD reweight.
type CRUSHDevice struct {
	ID                int
	Name, Class, UUID string
	Reweight          float64
}

// CRUSHPool identifies the active rule. Placement is nil for rules whose
// steps cannot be interpreted as a single simple replicated placement.
type CRUSHPool struct {
	ID        int64
	Name      string
	RuleID    int
	RuleName  string
	Placement *PoolPlacement
}

// CRUSHHierarchy reads the cluster's CRUSH buckets, leaves and pool rules
// between two OSDMap reads. It refuses an FSID change. An OSDMap epoch change
// or a change of an OSD's identity between the two reads returns an error
// that matches ErrSampleChanged; a new read can succeed. A native OSD whose
// UUID differs from the fixture's registration of that ID returns an error
// that names the owned registration. Both differ from the error of a native
// document that does not decode or contradicts itself.
// Unlinked devices and parentless buckets remain visible without an inferred
// parent. Unreferenced deviceN placeholders for gaps in the OSDMap are
// omitted. A dangling child reference, cycle or other unknown OSD fails the read.
// A take step targeting a non-root bucket leaves Placement nil.
// The topology lock excludes fixture mutations. External changes can occur
// immediately after the last read. Compare ObjectPlacement and client reads
// separately when checking data movement.
//
//purpose:observation
func (o *Observer) CRUSHHierarchy(ctx context.Context) (CRUSHHierarchy, error) {
	c, err := o.resolve()
	if err != nil {
		return CRUSHHierarchy{}, err
	}
	return lockedRead(ctx, c, func(ctx context.Context) (CRUSHHierarchy, error) {
		s, err := c.observationSession(ctx, "CRUSH hierarchy")
		if err != nil {
			return CRUSHHierarchy{}, err
		}
		var zero CRUSHHierarchy
		read := func() ([]byte, error) { return s.query(ctx, "osd dump", "--format", "json") }
		before, err := read()
		if err != nil {
			return zero, err
		}
		data, err := s.query(ctx, "osd crush dump", "--format", "json")
		if err != nil {
			return zero, err
		}
		rules, err := (poolCatalog{c.conn()}).crushRules(ctx)
		if err != nil {
			return zero, err
		}
		after, err := read()
		if err != nil {
			return zero, err
		}
		result, err := joinHierarchy(before, data, after, rules, s.fsid, c)
		if errors.Is(err, ErrSampleChanged) || errors.Is(err, errCRUSHOwnedOSD) {
			return zero, err
		}
		if err != nil {
			return zero, s.decodeFailed(ctx, err)
		}
		return result, nil
	})
}

var (
	// errCRUSHChanged is the error of an OSDMap epoch or OSD identity change
	// between the two OSDMap reads of a CRUSH hierarchy.
	errCRUSHChanged = fmt.Errorf("OSDMap epoch or OSD identity changed during the CRUSH hierarchy read: %w", ErrSampleChanged)
	// errCRUSHOwnedOSD is the error of a native OSD whose identity differs
	// from the fixture's registration of that ID.
	errCRUSHOwnedOSD = errors.New("native OSD identity differs from the owned OSD registration in the CRUSH hierarchy read")
)

// errCRUSHInconsistent is the error of a native document of a CRUSH hierarchy
// read that does not decode or contradicts itself.
var errCRUSHInconsistent = errors.New("inconsistent native CRUSH hierarchy")

// decodeHierarchyMap decodes one of the two OSDMap reads of a CRUSH hierarchy,
// which must belong to the cluster fsid and list its pools.
func decodeHierarchyMap(data []byte, fsid string) (nativeOSDMap, osdPolicySnapshot, error) {
	m, err := decodeOSDMap(data)
	if err != nil {
		return m, osdPolicySnapshot{}, errCRUSHInconsistent
	}
	dump, err := m.policy()
	if err != nil || dump.epoch == 0 || m.FSID == nil || *m.FSID != fsid || m.Pools == nil {
		return m, osdPolicySnapshot{}, errCRUSHInconsistent
	}
	return m, dump, nil
}

// joinHierarchy checks map and OSD identity. A native document that does not
// decode or contradicts itself returns another error than errCRUSHChanged
// and errCRUSHOwnedOSD. The caller holds Container.mu.
func joinHierarchy(before, data, after []byte, rules []crushRule, fsid string, cluster *Container) (CRUSHHierarchy, error) {
	var zero CRUSHHierarchy
	_, first, err := decodeHierarchyMap(before, fsid)
	if err != nil {
		return zero, err
	}
	m, last, err := decodeHierarchyMap(after, fsid)
	if err != nil {
		return zero, err
	}
	if first.epoch != last.epoch || len(first.osds) != len(last.osds) {
		return zero, errCRUSHChanged
	}
	for id, osd := range last.osds {
		if osd.UUID == "" {
			return zero, errCRUSHInconsistent
		}
		if first.osds[id] != osd {
			return zero, errCRUSHChanged
		}
		if cluster.fleet.osdHandles.get(id) != nil {
			if _, err := cluster.fleet.osdHandles.ownedState(last, id); errors.Is(err, errUnreadableOSDUUID) {
				return zero, errCRUSHInconsistent
			} else if err != nil {
				return zero, errCRUSHOwnedOSD
			}
		}
	}
	// The tree belongs to these OSDs only once both maps agree: one that
	// was read after a change can name an OSD that the first map lacks.
	var result CRUSHHierarchy
	if err := result.decodeTree(data, last); err != nil {
		return zero, err
	}
	result.FSID, result.Epoch = fsid, uint32(last.epoch)
	seen := map[int64]bool{}
	for _, p := range *m.Pools {
		if p.ID == nil || *p.ID < 0 || seen[*p.ID] || p.Name == nil || *p.Name == "" || p.CRUSHRule == nil {
			return zero, errCRUSHInconsistent
		}
		seen[*p.ID] = true
		rule, ok := crushRuleByID(rules, int(*p.CRUSHRule))
		if !ok {
			return zero, errCRUSHInconsistent
		}
		pool := CRUSHPool{ID: *p.ID, Name: *p.Name, RuleID: rule.id, RuleName: rule.name}
		if placement, err := rule.placement(); err == nil && result.hasRoot(rule.steps[0].itemName) {
			pool.Placement = &placement
		}
		result.Pools = append(result.Pools, pool)
	}
	return result, nil
}

func (h CRUSHHierarchy) hasRoot(name string) bool {
	for _, b := range h.Buckets {
		if b.Type == "root" && b.Name == name {
			return true
		}
	}
	return false
}

func (h *CRUSHHierarchy) decodeTree(data []byte, dump osdPolicySnapshot) error {
	var tree struct {
		Devices []struct {
			ID    *int   `json:"id"`
			Name  string `json:"name"`
			Class string `json:"class"`
		} `json:"devices"`
		Buckets []struct {
			ID     *int    `json:"id"`
			Name   string  `json:"name"`
			Type   string  `json:"type_name"`
			Weight *uint32 `json:"weight"`
			Items  []struct {
				ID     *int    `json:"id"`
				Weight *uint32 `json:"weight"`
			} `json:"items"`
		} `json:"buckets"`
	}
	malformed := errors.New("invalid CRUSH bucket or device")
	if decodeNativeReport(data, &tree) != nil || tree.Devices == nil || tree.Buckets == nil {
		return malformed
	}
	known, child := map[int]bool{}, map[int]bool{}
	seenDevices := map[int]bool{}
	for _, d := range tree.Devices {
		if d.ID == nil || *d.ID < 0 || seenDevices[*d.ID] || d.Name == "" {
			return malformed
		}
		seenDevices[*d.ID] = true
		osd, ok := dump.osds[*d.ID]
		if !ok && d.Name == "device"+strconv.Itoa(*d.ID) && d.Class == "" {
			// A purged slot is not a registered device. Leave it out of
			// known so an edge referencing the hole still fails below.
			continue
		}
		if !ok {
			return malformed
		}
		known[*d.ID] = true
		h.Devices = append(h.Devices, CRUSHDevice{ID: *d.ID, Name: d.Name, Class: d.Class, UUID: osd.UUID, Reweight: osd.Weight})
	}
	graph := map[int][]CRUSHChild{}
	for _, b := range tree.Buckets {
		if b.ID == nil || *b.ID >= 0 || known[*b.ID] || b.Name == "" || b.Type == "" || b.Weight == nil || b.Items == nil {
			return malformed
		}
		known[*b.ID] = true
		_, class, _ := strings.Cut(b.Name, "~")
		bucket := CRUSHBucket{ID: *b.ID, Name: b.Name, Type: b.Type, Class: class, Weight: float64(*b.Weight) / 65536}
		for _, item := range b.Items {
			if item.ID == nil || item.Weight == nil {
				return malformed
			}
			child[*item.ID] = true
			bucket.Children = append(bucket.Children, CRUSHChild{ID: *item.ID, Weight: float64(*item.Weight) / 65536})
		}
		graph[bucket.ID] = bucket.Children
		h.Buckets = append(h.Buckets, bucket)
	}
	for id := range child {
		if !known[id] {
			return malformed
		}
	}
	visiting, done := map[int]bool{}, map[int]bool{}
	var visit func(int) bool
	visit = func(id int) bool {
		if visiting[id] {
			return false
		}
		if done[id] {
			return true
		}
		visiting[id] = true
		for _, edge := range graph[id] {
			if !visit(edge.ID) {
				return false
			}
		}
		visiting[id] = false
		done[id] = true
		return true
	}
	for id := range graph {
		if !visit(id) {
			return malformed
		}
	}
	return nil
}
