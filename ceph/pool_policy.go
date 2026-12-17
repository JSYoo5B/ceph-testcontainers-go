package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/testcontainers/testcontainers-go"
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
	// Deprecated: As of v1.4.0, use CRUSHRuleID.
	CRUSHRule          int
	AutoscaleMode      string
	ErasureCodeProfile string
	Flags              string
	Quota              PoolQuota
}

var existingPoolNamePattern = naming.ExistingPool

func validateExistingPoolName(name string) error {
	if !existingPoolNamePattern.MatchString(name) {
		return invalid(errors.New("invalid native pool name"))
	}
	return nil
}

func (c *Container) poolPolicyReady() error {
	return c.policyReady(func() (testcontainers.Container, error) { return c.conn().cliContainer(), nil })
}

// waitPolicyReady is poolPolicyReady for a wait: selecting the control
// container honours ctx. The caller holds c.mu.
func (c *Container) waitPolicyReady(ctx context.Context) error {
	return c.policyReady(func() (testcontainers.Container, error) { return c.conn().controlContainer(ctx) })
}

// policyReady is the one readiness rule of pool and policy operations: the
// cluster is not terminated and control selects a control container.
func (c *Container) policyReady(control func() (testcontainers.Container, error)) error {
	if c.closed {
		return errClusterTerminated
	}
	ctr, err := control()
	if err != nil {
		return err
	}
	if ctr == nil {
		return errors.New("ceph control container is unavailable")
	}
	return nil
}

// lockedRead runs read under the topology lock once the pool policy is
// ready, bounded by the startup timeout, when the cluster has one, as well as
// ctx.
func lockedRead[T any](ctx context.Context, c *Container, read func(context.Context) (T, error)) (T, error) {
	var zero T
	if err := c.lockTopology(ctx); err != nil {
		return zero, err
	}
	defer c.mu.Unlock()
	if err := c.poolPolicyReady(); err != nil {
		return zero, err
	}
	if c.settings.startupTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.settings.startupTimeout)
		defer cancel()
	}
	return read(ctx)
}

// lockedPoll calls attempt every half second, bounded by the startup timeout
// as well as ctx, each time under the topology lock once waitPolicyReady
// admits it; the lock is released before the wait. attempt reports done, a
// retry error that the next attempt may clear, or a fatal error that ends
// the poll. A policy refusal ends it too unless ctx has ended; the retry
// errors of the last attempts join the context's error.
func (c *Container) lockedPoll(ctx context.Context, attempt func(context.Context) (done bool, retry, fatal error)) error {
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	var last error
	for {
		if err := c.lockTopology(ctx); err != nil {
			return errors.Join(err, last)
		}
		if err := c.waitPolicyReady(ctx); err != nil {
			c.mu.Unlock()
			if ctx.Err() != nil {
				return errors.Join(ctx.Err(), last, err)
			}
			return err
		}
		if err := ctx.Err(); err != nil {
			c.mu.Unlock()
			return errors.Join(err, last)
		}
		done, retry, fatal := attempt(ctx)
		c.mu.Unlock()
		if fatal != nil {
			return fatal
		}
		// An attempt that ended with ctx reports no success, also with a
		// valid late reply. Its error joins the one of the attempt before,
		// because a command that the ending context canceled can hide why
		// the poll failed, and the native cause it kept can explain it.
		if err := ctx.Err(); err != nil {
			return errors.Join(err, last, retry)
		}
		if done && retry == nil {
			return nil
		}
		if retry != nil {
			last = retry
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), last)
		case <-ticker.C:
		}
	}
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
		ID                 *int64 `json:"pool_id"`
		Name               string `json:"pool_name"`
		Type               int    `json:"type"`
		Size               int    `json:"size"`
		MinSize            int    `json:"min_size"`
		PGNum              int    `json:"pg_num"`
		PGNumTarget        int    `json:"pg_num_target"`
		PGNumPending       int    `json:"pg_num_pending"`
		PGPlacementNum     int    `json:"pg_placement_num"`
		PGPlacementTarget  int    `json:"pg_placement_num_target"`
		CRUSHRule          int    `json:"crush_rule"`
		AutoscaleMode      string `json:"pg_autoscale_mode"`
		ErasureCodeProfile string `json:"erasure_code_profile"`
		Flags              string `json:"flags_names"`
		MaxBytes           uint64 `json:"quota_max_bytes"`
		MaxObjects         uint64 `json:"quota_max_objects"`
	}
	if err := decodeNativeReport(data, &native); err != nil || native == nil {
		return nil, errors.New("decode native pool policies")
	}
	states := make([]PoolState, 0, len(native))
	seenIDs := make(map[int64]bool)
	seenNames := make(map[string]bool)
	for _, pool := range native {
		kind, err := poolKind(pool.Type)
		if err != nil {
			return nil, err
		}
		if pool.Name == "" || pool.ID == nil || *pool.ID < 0 || pool.Size < 1 || pool.MinSize < 1 || pool.PGNum < 1 || seenIDs[*pool.ID] || seenNames[pool.Name] {
			return nil, errors.New("incomplete native pool policy")
		}
		seenIDs[*pool.ID], seenNames[pool.Name] = true, true
		states = append(states, PoolState{ID: *pool.ID, Name: pool.Name, Type: kind, Size: pool.Size, MinSize: pool.MinSize, PGNum: pool.PGNum, PGNumTarget: pool.PGNumTarget, PGNumPending: pool.PGNumPending, PGPlacementNum: pool.PGPlacementNum, PGPlacementNumTarget: pool.PGPlacementTarget, CRUSHRuleID: pool.CRUSHRule, CRUSHRule: pool.CRUSHRule, AutoscaleMode: pool.AutoscaleMode, ErasureCodeProfile: pool.ErasureCodeProfile, Flags: pool.Flags, Quota: PoolQuota{MaxBytes: pool.MaxBytes, MaxObjects: pool.MaxObjects}})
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
	return PoolState{}, fmt.Errorf("pool %q does not exist", name)
}

func (pc poolCatalog) checkID(ctx context.Context, expected PoolState) error {
	pool, err := pc.state(ctx, expected.Name)
	if err != nil {
		return err
	}
	if pool.ID != expected.ID {
		return fmt.Errorf("pool %q was replaced; refusing policy mutation", expected.Name)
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
			copy := node
			root = &copy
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
