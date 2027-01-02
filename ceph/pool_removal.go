package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mutation"
)

var allowPoolDeleteSetting = ConfigSetting{Section: "mon", Name: "mon_allow_pool_delete"}

// errPoolMissing marks a name with neither a pool nor fixture leftovers.
var errPoolMissing = errors.New("pool does not exist")

// A name can be reused. A shared rule alone also matches service pools.
// Only the creating handle and its copies can bind an outstanding attempt.
type stretchPoolOwners map[string]*poolIdentity

func (owners stretchPoolOwners) matches(name string, id int64) bool {
	owner := owners[name]
	return owner != nil && owner.bound && owner.id == id
}

// replicatedPoolRule and erasurePoolRule are the CRUSH rules that CreatePool
// makes for one pool. An erasure-code profile has the name of its rule.
func replicatedPoolRule(pool string) string { return "tc-" + pool + "-replicated" }
func erasurePoolRule(pool string) string    { return "tc-" + pool + "-ec" }

// poolRemoval is what the cluster holds of one pool before its removal.
type poolRemoval struct {
	name string
	// pool is nil when no pool has the name, and rule is its CRUSH rule.
	pool *PoolState
	rule string
	// rules and profiles are the existing resources that CreatePool made for
	// the name. In stretch mode both are empty: the rule is shared.
	rules, profiles []string
}

// poolOwnership says whether CreatePool or WithPools made a pool.
type poolOwnership int

const (
	poolMissing poolOwnership = iota
	poolForeign
	poolOwned
)

// removePool removes the pool of handle with its rule and profile, and refuses
// a pool that the fixture did not create. The caller holds c.mu.
func (c *Container) removePool(ctx context.Context, handle *Pool) error {
	removal, err := c.findPoolRemoval(ctx, handle.Name, replicatedPoolRule(handle.Name), erasurePoolRule(handle.Name))
	if err != nil {
		return err
	}
	ownership, err := c.poolOwnership(removal, handle)
	if err != nil {
		return err
	}
	switch ownership {
	case poolMissing:
		return removal.missingError()
	case poolForeign:
		if c.settings.zones.stretch() {
			return invalidRequest("stretch mode removal requires a fixture-created pool on the shared rule, got %q", removal.name)
		}
		return invalid(fmt.Errorf("pool %q was not created by CreatePool or WithPools (CRUSH rule %q); refusing removal", removal.name, removal.rule))
	}
	return c.deletePoolResources(ctx, removal)
}

// removeServicePool removes a pool that CreatePool returned to a service. It
// touches only the kind of rule that the handle records, refuses a pool whose
// native ID the handle never confirmed, and leaves a foreign pool alone. The
// caller holds c.mu.
func (c *Container) removeServicePool(ctx context.Context, handle *Pool) error {
	rule := replicatedPoolRule(handle.Name)
	if handle.CRUSHRule == erasurePoolRule(handle.Name) {
		rule = handle.CRUSHRule
	}
	removal, err := c.findPoolRemoval(ctx, handle.Name, rule)
	if err != nil {
		return err
	}
	if removal.pool != nil && !handle.ident.bound {
		return invalid(fmt.Errorf("pool %q has an unconfirmed native ID after partial creation; refusing removal", removal.name))
	}
	ownership, err := c.poolOwnership(removal, handle)
	if err != nil {
		return err
	}
	switch ownership {
	case poolMissing:
		return removal.missingError()
	case poolForeign:
		return nil
	}
	return c.deletePoolResources(ctx, removal)
}

// findPoolRemoval restores a pending mon_allow_pool_delete and reads what
// exists of the pool called name. rules are the CRUSH rules that may belong to
// it.
func (c *Container) findPoolRemoval(ctx context.Context, name string, rules ...string) (poolRemoval, error) {
	removal := poolRemoval{name: name}
	if err := c.restorePoolDeletePermission(ctx); err != nil {
		return removal, err
	}
	catalog := poolCatalog{c.conn()}
	nativeRules, err := catalog.crushRuleNames(ctx)
	if err != nil {
		return removal, err
	}
	pools, err := catalog.states(ctx)
	if err != nil {
		return removal, err
	}
	if index := slices.IndexFunc(pools, func(pool PoolState) bool { return pool.Name == name }); index >= 0 {
		removal.pool = &pools[index]
		removal.rule = nativeRules[removal.pool.CRUSHRule]
	}
	if c.settings.zones.stretch() {
		// No per-pool resources belong to us, even if their names match.
		return removal, nil
	}
	profiles, err := catalog.erasureCodeProfiles(ctx)
	if err != nil {
		return removal, err
	}
	existing := slices.Collect(maps.Values(nativeRules))
	for _, rule := range rules {
		if slices.Contains(existing, rule) {
			removal.rules = append(removal.rules, rule)
		}
		if rule == erasurePoolRule(name) && slices.Contains(profiles, rule) {
			removal.profiles = append(removal.profiles, rule)
		}
	}
	return removal, nil
}

// poolOwnership decides whose pool removal describes, and fails when handle
// identifies another pool. Without a native pool, leftovers of an earlier
// removal still count as owned.
func (c *Container) poolOwnership(removal poolRemoval, handle *Pool) (poolOwnership, error) {
	stretch := c.settings.zones.stretch()
	if removal.pool == nil {
		if stretch {
			return c.missingStretchPool(removal.name, handle), nil
		}
		if len(removal.rules) == 0 && len(removal.profiles) == 0 {
			return poolMissing, nil
		}
		return poolOwned, nil
	}
	if err := handle.matchLocked(removal.name, removal.pool.ID); err != nil {
		return poolForeign, err
	}
	owned := slices.Contains(removal.rules, removal.rule)
	if stretch {
		owned = removal.rule == stretchRuleName && c.stretchPools.matches(removal.name, removal.pool.ID)
	}
	if !owned {
		return poolForeign, nil
	}
	return poolOwned, nil
}

// missingStretchPool settles a stretch pool that no longer exists. The delete
// may have committed before its reply or the permission restoration failed, so
// the recorded ID is still owned. A creation that never bound an ID is
// forgotten and reported missing.
func (c *Container) missingStretchPool(name string, handle *Pool) poolOwnership {
	if handle.ident.bound && c.stretchPools.matches(name, handle.ident.id) {
		return poolOwned
	}
	if !handle.ident.bound && c.stretchPools[name] == handle.ident {
		delete(c.stretchPools, name)
	}
	return poolMissing
}

func (r poolRemoval) missingError() error {
	return invalid(fmt.Errorf("pool %q: %w", r.name, errPoolMissing))
}

// deletePoolResources deletes an owned pool, then its rules and profiles. A
// retry after the pool deletion finds only the rules and profiles.
func (c *Container) deletePoolResources(ctx context.Context, removal poolRemoval) error {
	if removal.pool != nil {
		if err := (poolCatalog{c.conn()}).refuseInUse(ctx, removal.name); err != nil {
			return err
		}
		if err := c.deletePool(ctx, *removal.pool); err != nil {
			return err
		}
	}
	delete(c.stretchPools, removal.name)
	for _, rule := range removal.rules {
		if _, err := c.conn().ceph(ctx, "osd", "crush", "rule", "rm", rule); err != nil {
			return fmt.Errorf("remove CRUSH rule %q of removed pool %q: %w", rule, removal.name, err)
		}
	}
	for _, profile := range removal.profiles {
		if _, err := c.conn().ceph(ctx, "osd", "erasure-code-profile", "rm", profile); err != nil {
			return fmt.Errorf("remove erasure-code profile %q of removed pool %q: %w", profile, removal.name, err)
		}
	}
	return nil
}

// poolDeleteOverride returns the reservation for mon_allow_pool_delete.
// The caller holds c.mu.
func (r *faultRegistry) poolDeleteOverride() *faultEntry {
	return r.entries[faultID{kind: faultConfigOverride, key: configOverrideKey(allowPoolDeleteSetting)}]
}

// poolDeletePermission retains the prior entry and an unfinished write while
// the cluster holds the temporary configuration override.
type poolDeletePermission struct {
	previous *ConfigEntry
	command  mutation.Fence
}

// restorePoolDeletePermission settles an earlier write and restores the exact
// previous value or absence. The caller holds c.mu.
func (c *Container) restorePoolDeletePermission(ctx context.Context) error {
	token := c.faults.poolDeleteOverride()
	if token == nil {
		return nil
	}
	permission, ok := token.handle.(*poolDeletePermission)
	if !ok {
		return nil
	}
	if err := permission.restore(ctx, c); err != nil {
		return fmt.Errorf("restore mon_allow_pool_delete: %w", err)
	}
	c.faults.release(token)
	return nil
}

func (p *poolDeletePermission) restore(ctx context.Context, c *Container) error {
	if err := p.command.Wait(ctx); err != nil {
		return err
	}
	setting := allowPoolDeleteSetting
	read := func() (*ConfigEntry, error) {
		entries, err := readConfiguration(ctx, c.conn().ceph)
		return findConfigEntry(entries, setting), err
	}
	matchesPrevious := func(current *ConfigEntry) bool {
		if p.previous == nil {
			return current == nil
		}
		return current != nil && current.Value == p.previous.Value
	}
	current, err := read()
	if err != nil || matchesPrevious(current) {
		return err
	}
	if current == nil || current.Value != "true" {
		return invalid(errors.New("configuration entry changed outside the temporary pool removal override"))
	}
	args := []string{"config", "rm", configWho(setting), setting.Name}
	if p.previous != nil {
		// The saved value was already stored. Preserve its exact spelling.
		args = []string{"config", "set", configWho(setting), setting.Name, p.previous.Value, "--force"}
	}
	if err := p.command.Record(c.overrideCommand(ctx, args...)); err != nil {
		return err
	}
	current, err = read()
	if err == nil && !matchesPrevious(current) {
		return errors.New("configuration restoration readback differs from previous entry")
	}
	return err
}

// deletePool is called with c.mu held (the caller holds it). It enables pool deletion in the
// central database only for this command and restores the previous entry
// even when deletion fails.
func (c *Container) deletePool(ctx context.Context, pool PoolState) (err error) {
	if c.faults.poolDeleteOverride() != nil {
		return invalid(errors.New("restore the override.SetConfig override of mon_allow_pool_delete before Pool.Remove"))
	}
	entries, err := readConfiguration(ctx, c.conn().ceph)
	if err != nil {
		return err
	}
	previous := findConfigEntry(entries, allowPoolDeleteSetting)
	if previous == nil || previous.Value != "true" {
		setting := allowPoolDeleteSetting
		token, _, reserveErr := c.faults.reserve(ctx, faultConfigOverride, configOverrideKey(setting))
		if reserveErr != nil {
			return reserveErr
		}
		permission := &poolDeletePermission{previous: previous}
		c.faults.settle(token, "", permission, nil, nil)
		defer func() {
			restoreCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			if restoreErr := c.restorePoolDeletePermission(restoreCtx); restoreErr != nil {
				err = errors.Join(err, restoreErr)
			}
		}()
		if setErr := permission.command.Record(c.overrideCommand(ctx, "config", "set", configWho(setting), setting.Name, "true")); setErr != nil {
			return fmt.Errorf("allow pool deletion: %w", setErr)
		}
	}
	if err := (poolCatalog{c.conn()}).checkID(ctx, pool); err != nil {
		return err
	}
	// Monitors apply a committed config change asynchronously; retry the
	// permission refusal briefly instead of failing on that window.
	for attempt := 0; ; attempt++ {
		_, err = c.conn().ceph(ctx, "osd", "pool", "rm", pool.Name, pool.Name, "--yes-i-really-really-mean-it")
		if err == nil || !strings.Contains(err.Error(), "mon_allow_pool_delete") || attempt == 10 {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("remove pool %q: %w while retrying after: %w", pool.Name, ctx.Err(), err)
		case <-time.After(500 * time.Millisecond):
		}
	}
	if err != nil {
		return fmt.Errorf("remove pool %q: %w", pool.Name, err)
	}
	return nil
}

func (pc poolCatalog) refuseInUse(ctx context.Context, name string) error {
	data, err := pc.conn.ceph(ctx, "fs", "ls", "--format", "json")
	if err != nil {
		return err
	}
	var filesystems []struct {
		Name         string   `json:"name"`
		MetadataPool string   `json:"metadata_pool"`
		DataPools    []string `json:"data_pools"`
	}
	if err := json.Unmarshal(data, &filesystems); err != nil {
		return fmt.Errorf("decode CephFS filesystems: %w", err)
	}
	for _, fs := range filesystems {
		if fs.MetadataPool == name || slices.Contains(fs.DataPools, name) {
			return invalid(fmt.Errorf("pool %q is used by CephFS filesystem %q; refusing removal", name, fs.Name))
		}
	}
	return nil
}

func (pc poolCatalog) crushRuleNames(ctx context.Context) (map[int]string, error) {
	rules, err := pc.crushRules(ctx)
	if err != nil {
		return nil, err
	}
	names := make(map[int]string, len(rules))
	for _, rule := range rules {
		names[rule.id] = rule.name
	}
	return names, nil
}

func (pc poolCatalog) erasureCodeProfiles(ctx context.Context) ([]string, error) {
	data, err := pc.conn.ceph(ctx, "osd", "erasure-code-profile", "ls", "--format", "json")
	if err != nil {
		return nil, err
	}
	var profiles []string
	if err := json.Unmarshal(data, &profiles); err != nil {
		return nil, fmt.Errorf("decode erasure-code profiles: %w", err)
	}
	return profiles, nil
}
