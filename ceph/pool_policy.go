package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
)

// poolCatalog is the cluster's native pool, CRUSH rule and erasure-code
// profile view: it runs the pool queries and the checks built on them through
// the transport. It holds no state and takes no lock; the mutations that use it
// run under the caller's topology lock.
type poolCatalog struct {
	conn cephConn
}

// PoolQuota limits logical bytes and object count. Zero removes that limit.
// Enforcement depends on asynchronously reported PG statistics, so the quota
// is not a strict per-write accounting boundary.
type PoolQuota struct {
	MaxBytes   uint64
	MaxObjects uint64
}

// PoolState is an authoritative snapshot of a native pool, including pools
// created by services or through Ceph. Size is replica count or EC shard count.
// It does not change when a policy is subsequently updated. PGNum is the
// current count; the target and pending fields show a split or merge still in
// progress and are zero when the native map omits them.
type PoolState struct {
	ID                   int64
	Name                 string
	Type                 string
	Size, MinSize, PGNum int
	PGNumTarget          int
	PGNumPending         int
	PGPlacementNum       int
	PGPlacementNumTarget int
	// CRUSHRuleID is the numeric native rule identifier.
	CRUSHRuleID int
	// Deprecated: As of v1.3.0, use CRUSHRuleID.
	CRUSHRule          int
	AutoscaleMode      string
	ErasureCodeProfile string
	Flags              string
	Quota              PoolQuota
}

func validateExistingPoolName(name string) error {
	if !naming.ExistingPool.MatchString(name) {
		return invalid(errors.New("invalid native pool name"))
	}
	return nil
}

func (pc poolCatalog) states(ctx context.Context) ([]PoolState, error) {
	data, err := pc.conn.ceph(ctx, "osd", "pool", "ls", "detail", "--format", "json")
	if err != nil {
		return nil, err
	}
	return decodePoolStates(data)
}

// decodePoolStates decodes the output of osd pool ls detail.
func decodePoolStates(data []byte) ([]PoolState, error) {
	var native []struct {
		ID *int64 `json:"pool_id"`
		nativePoolFields
	}
	if err := decodeInventory(data, &native); err != nil || native == nil {
		return nil, errors.New("decode native pool policies")
	}
	states := make([]PoolState, 0, len(native))
	seenIDs := make(map[int64]bool)
	seenNames := make(map[string]bool)
	for _, pool := range native {
		state, err := pool.state(pool.ID)
		if err != nil {
			return nil, err
		}
		if seenIDs[state.ID] || seenNames[state.Name] {
			return nil, errors.New("incomplete native pool policy")
		}

		seenIDs[state.ID], seenNames[state.Name] = true, true
		states = append(states, state)
	}
	return states, nil
}

func (pc poolCatalog) state(ctx context.Context, name string) (PoolState, error) {
	states, err := pc.states(ctx)
	if err != nil {
		return PoolState{}, err
	}
	for _, pool := range states {
		if pool.Name == name {
			return pool, nil
		}
	}
	return PoolState{}, invalid(fmt.Errorf("pool %q does not exist", name))
}

func (pc poolCatalog) checkID(ctx context.Context, expected PoolState) error {
	pool, err := pc.state(ctx, expected.Name)
	if err != nil {
		return err
	}
	if pool.ID != expected.ID {
		return invalid(fmt.Errorf("pool %q was replaced; refusing policy mutation", expected.Name))
	}
	return nil
}

func (pc poolCatalog) rulePlacement(ctx context.Context, id int) (PoolPlacement, error) {
	rules, err := pc.crushRules(ctx)
	if err != nil {
		return PoolPlacement{}, err
	}
	rule, ok := crushRuleByID(rules, id)
	if !ok {
		return PoolPlacement{}, fmt.Errorf("native CRUSH rule %d is not a supported simple osd/host/rack/zone rule", id)
	}
	return rule.placement()
}

// Count native buckets rather than creation-time placement descriptions. A
// completed external move, class or weight edit is reflected in this snapshot.
// The caller holds c.mu, which guards the OSD registry it reads.
func (c *Container) nativePoolDomains(ctx context.Context, placement PoolPlacement) (int, error) {
	data, err := c.conn().ceph(ctx, "osd", "crush", "dump", "--format", "json")
	if err != nil {
		return 0, err
	}
	type bucket struct {
		ID    int    `json:"id"`
		Name  string `json:"name"`
		Type  string `json:"type_name"`
		Items []struct {
			ID     int     `json:"id"`
			Weight float64 `json:"weight"`
		} `json:"items"`
	}
	var dump struct {
		Devices []struct {
			ID    int    `json:"id"`
			Class string `json:"class"`
		} `json:"devices"`
		Buckets []bucket `json:"buckets"`
	}
	if err := json.Unmarshal(data, &dump); err != nil || dump.Devices == nil || dump.Buckets == nil {
		return 0, errors.New("decode native CRUSH hierarchy")
	}
	buckets := make(map[int]bucket)
	classes := make(map[int]string)
	var root *bucket
	for _, node := range dump.Buckets {
		if node.ID >= 0 {
			return 0, errors.New("invalid native CRUSH bucket ID")
		}
		buckets[node.ID] = node
		if node.Name == placement.CRUSHRoot && node.Type == "root" {
			root = &node
		}
	}
	if root == nil {
		return 0, errors.New("native CRUSH root is missing")
	}
	for _, device := range dump.Devices {
		classes[device.ID] = device.Class
	}
	domains := make(map[int]struct{})
	visiting := make(map[int]bool)
	var visit func(int, int, bool) error
	visit = func(id, domain int, hasDomain bool) error {
		if id >= 0 {
			owned := c.fleet.osdHandles.get(id)
			class, exists := classes[id]
			if owned == nil || owned.purged || !exists || (placement.DeviceClass != "" && class != placement.DeviceClass) {
				return nil
			}
			if placement.FailureDomain == "osd" {
				domain, hasDomain = id, true
			}
			if hasDomain {
				domains[domain] = struct{}{}
			}
			return nil
		}
		node, exists := buckets[id]
		if !exists || visiting[id] {
			return errors.New("invalid native CRUSH hierarchy reference")
		}
		visiting[id] = true
		defer delete(visiting, id)
		if node.Type == placement.FailureDomain {
			domain, hasDomain = id, true
		}
		for _, item := range node.Items {
			if item.Weight > 0 {
				if err := visit(item.ID, domain, hasDomain); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if err := visit(root.ID, 0, false); err != nil {
		return 0, err
	}
	return len(domains), nil
}
