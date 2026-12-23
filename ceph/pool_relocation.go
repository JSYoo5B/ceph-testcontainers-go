package ceph

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
)

// PoolPlacement selects the CRUSH hierarchy of a replicated pool after creation.
// Its fields have PoolConfig's meaning and defaults: empty FailureDomain uses
// osd, empty CRUSHRoot uses the cluster's default root (default unless
// ClusterConfig.WithDefaultCRUSHRoot selects another) and empty DeviceClass
// leaves class unset.
type PoolPlacement struct {
	FailureDomain string
	CRUSHRoot     string
	DeviceClass   string
}

// The OSDMap can reach a count before the manager reports the new PGs. Until
// the reported set matches too, WaitForClean could still pass on the old set.
func (pc poolCatalog) reportedPGs(ctx context.Context, pool PoolState) (int, error) {
	data, err := pc.conn.ceph(ctx, "pg", "ls-by-pool", pool.Name, "--format", "json")
	if err != nil {
		return 0, err
	}
	_, pgs, err := decodePoolPGReports(data, pool.ID)
	if err != nil {
		return 0, errors.New("decode native pool PG reports")
	}
	return len(pgs), nil
}

func poolPGCountReached(pool PoolState, pgNum int) bool {
	for _, value := range []int{pool.PGNum, pool.PGNumTarget, pool.PGNumPending, pool.PGPlacementNum, pool.PGPlacementNumTarget} {
		if value != pgNum {
			return false
		}
	}
	return true
}

// The native default mon_max_pool_pg_num is 65536; larger values need a
// configuration change this fixture does not make implicitly.
func validatePoolPGCount(pgNum int) error {
	if pgNum < 1 || pgNum > 65536 {
		return invalid(errors.New("pool PG count must be between 1 and 65536"))
	}
	return nil
}

func (config PoolConfig) placement() PoolPlacement {
	return PoolPlacement{FailureDomain: config.FailureDomain, CRUSHRoot: config.CRUSHRoot, DeviceClass: config.DeviceClass}
}

func normalizePoolPlacement(config PoolPlacement, root string) (PoolPlacement, error) {
	if config.FailureDomain == "" {
		config.FailureDomain = "osd"
	}
	if config.FailureDomain != "osd" && config.FailureDomain != "host" && config.FailureDomain != "rack" && config.FailureDomain != "zone" {
		return config, invalid(errors.New("pool failure domain must be osd, host, rack or zone"))
	}
	if config.CRUSHRoot == "" {
		config.CRUSHRoot = root
	}
	if len(config.CRUSHRoot) > 128 || !poolResourceName.MatchString(config.CRUSHRoot) {
		return config, invalid(errors.New("pool CRUSH root must use letters, digits, underscores, dots or dashes"))
	}
	if config.DeviceClass != "" && (len(config.DeviceClass) > 128 || !poolResourceName.MatchString(config.DeviceClass)) {
		return config, invalid(errors.New("pool device class must use letters, digits, underscores, dots or dashes"))
	}
	return config, nil
}

// Only fixture-named rules are reused. A hashed name always ends with eight
// hex digits, so it cannot equal CreatePool's -replicated or -ec rule names.
func poolPlacementRuleName(pool string, placement PoolPlacement) string {
	sum := sha256.Sum256([]byte(placement.CRUSHRoot + "\x00" + placement.FailureDomain + "\x00" + placement.DeviceClass))
	return "tc-" + pool + "-placement-" + hex.EncodeToString(sum[:4])
}

func (pc poolCatalog) placementRule(ctx context.Context, pool string, desired PoolPlacement) (string, bool, error) {
	rules, err := pc.crushRules(ctx)
	if err != nil {
		return "", false, err
	}
	hashed := poolPlacementRuleName(pool, desired)
	for _, name := range []string{"tc-" + pool + "-replicated", hashed} {
		rule, exists := crushRuleByName(rules, name)
		if !exists {
			continue
		}
		current, err := rule.placement()
		if err == nil && current == desired {
			return name, true, nil
		}
		if name == hashed {
			return "", false, invalid(fmt.Errorf("native CRUSH rule %q exists with a different placement", name))
		}
	}
	return hashed, false, nil
}
