package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// A manager that stores module data creates .mgr by itself. That pool must
// already exist when the mode changes, because Ceph otherwise has no existing
// rule to inherit when the manager creates it. A manager with mgr_pool=false
// never creates it, so the mode is then enabled without any pool.
func (c *Container) enableStretchMode(ctx context.Context) error {
	managerPool, err := c.waitForManagerPool(ctx)
	if err != nil {
		return fmt.Errorf("wait for .mgr: %w", err)
	}
	if managerPool {
		if err := c.waitForPGClean(ctx); err != nil {
			return err
		}
	}
	id, err := c.installStretchRule(ctx)
	if err != nil {
		return fmt.Errorf("install stretch rule: %w", err)
	}
	if _, err = c.conn().ceph(ctx, "mon", "set", "election_strategy", "connectivity"); err != nil {
		return err
	}
	z := c.settings.zones
	for i := range c.settings.monitors {
		name := daemonName(i)
		if _, err = c.conn().ceph(ctx, "mon", "set_location", name, "zone="+z.monitorZone(name)); err != nil {
			return err
		}
	}
	// Allow the connectivity election to finish within a single connection attempt.
	// Never replay enablement. Umbrella can report EINVAL after committing it.
	_, err = commandOnce(ctx, c.conn().cliContainer(), "ceph", "--connect-timeout", "60", "mon", "enable_stretch_mode", z.tiebreaker, stretchRuleName, "zone")
	if err != nil {
		var failure *NativeFailure
		if !strings.HasPrefix(c.staticFacts().CephVersion, "21.") || !errors.As(err, &failure) || failure.Errno != "EINVAL" || failure.Reason != "Error EINVAL: stretch mode is already engaged" {
			return err
		}
		if verify := c.verifyStretchMode(ctx, id, managerPool); verify != nil {
			return errors.Join(err, verify)
		}
	}
	return (&Observer{target: c}).WaitForStretchHealthy(ctx)
}

// waitForManagerPool waits until .mgr exists and reports true, or reports
// false once the active manager runs with mgr_pool=false.
func (c *Container) waitForManagerPool(ctx context.Context) (exists bool, err error) {
	err = c.lockedPoll(ctx, func(ctx context.Context) (bool, error, error) {
		pools, err := c.poolNames(ctx)
		if err != nil {
			return false, err, nil
		}
		if exists = slices.Contains(pools, ".mgr"); exists {
			return true, nil, nil
		}
		status, err := readManagerStatus(ctx, c.conn().ceph)
		if err != nil {
			return false, err, nil
		}
		if !status.Available || status.ActiveName == "" {
			return false, nil, nil
		}
		value, err := c.conn().ceph(ctx, "config", "show", "mgr."+status.ActiveName, "mgr_pool")
		if err != nil {
			return false, err, nil
		}
		return strings.TrimSpace(string(value)) == "false", nil, nil
	})
	return exists, err
}

func (c *Container) poolNames(ctx context.Context) ([]string, error) {
	data, err := c.conn().ceph(ctx, "osd", "pool", "ls", "--format", "json")
	if err != nil {
		return nil, err
	}
	var pools []string
	if err := json.Unmarshal(data, &pools); err != nil {
		return nil, fmt.Errorf("decode pool names: %w", err)
	}
	return pools, nil
}

const stretchRuleScript = `
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
ceph osd getcrushmap -o "$dir/map"
crushtool -d "$dir/map" -o "$dir/source"
cat >> "$dir/source" <<RULE

rule $1 {
 id $2
 type replicated
 step take $3
 step choose firstn 0 type zone
 step chooseleaf firstn 2 type host
 step emit
}
RULE
crushtool -c "$dir/source" -o "$dir/new"
ceph osd setcrushmap -i "$dir/new"
`

func (c *Container) installStretchRule(ctx context.Context) (int, error) {
	catalog := poolCatalog{c.conn()}
	rules, err := catalog.crushRules(ctx)
	if err != nil {
		return 0, err
	}
	id := 0
	for _, rule := range rules {
		id = max(id, rule.id+1)
	}
	root := clusterCRUSHRoot(c.settings)
	if _, err := command(ctx, c.conn().cliContainer(), "sh", "-ec", stretchRuleScript, "sh", stretchRuleName, strconv.Itoa(id), root); err != nil {
		return 0, err
	}
	rules, err = catalog.crushRules(ctx)
	if err != nil {
		return 0, err
	}
	rule, ok := crushRuleByName(rules, stretchRuleName)
	if !ok || rule.id != id || !rule.matchesStretch(root) {
		return 0, errors.New("installed CRUSH rule does not match stretch placement")
	}
	return id, nil
}

func (r crushRule) matchesStretch(root string) bool {
	s := r.steps
	return len(s) == 4 && s[0].op == "take" && s[0].itemName == root &&
		s[1].op == "choose_firstn" && s[1].kind == "zone" && s[1].num != nil && *s[1].num == 0 &&
		s[2].op == "chooseleaf_firstn" && s[2].kind == "host" && s[2].num != nil && *s[2].num == 2 && s[3].op == "emit"
}

func (c *Container) verifyStretchMode(ctx context.Context, id int, managerPool bool) error {
	mon, osd, err := c.stretchMaps(ctx)
	if err != nil {
		return err
	}
	state, err := mon.status(osd)
	if err != nil {
		return err
	}
	z := c.settings.zones
	if !state.Enabled || state.Degraded || state.Recovering || state.Tiebreaker != z.tiebreaker || mon.Strategy != 3 || osd.Stretch.Buckets == nil || *osd.Stretch.Buckets != 2 {
		return errors.New("stretch mode or election policy mismatch")
	}
	expected := map[string]string{}
	for i := range c.settings.monitors {
		name := daemonName(i)
		expected[name] = z.monitorZone(name)
	}
	for _, m := range mon.Mons {
		zone, ok := expected[m.Name]
		if !ok || len(m.Location) != 1 || m.Location[0].Key != "zone" || m.Location[0].Value != zone {
			return fmt.Errorf("unexpected stretch location for MON %q", m.Name)
		}
		delete(expected, m.Name)
	}
	if len(expected) != 0 {
		return errors.New("missing stretch MON")
	}
	mgr := false
	if osd.Pools != nil {
		for _, p := range *osd.Pools {
			if p.Name == nil || p.CRUSHRule == nil || int(*p.CRUSHRule) != id || p.Size == nil || *p.Size != 4 || p.MinSize == nil || *p.MinSize != 2 || p.Stretch == nil || !*p.Stretch || p.PeeringBuckets == nil || *p.PeeringBuckets != 2 {
				return errors.New("stretch pool policy mismatch")
			}
			mgr = mgr || *p.Name == ".mgr"
		}
	}
	if managerPool && !mgr {
		return errors.New("missing stretch .mgr pool")
	}
	return nil
}
