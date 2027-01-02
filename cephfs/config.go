package cephfs

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

func validatePoolPlacement(ctx context.Context, c *ceph.Container, config Config) error {
	if err := servicehook.LockTopology(ctx, c); err != nil {
		return err
	}
	defer servicehook.Unlock(c)
	if servicehook.Closed(c) {
		return servicehook.Invalid(errors.New("ceph cluster is terminated"))
	}
	if c.Container == nil {
		return servicehook.Invalid(errors.New("ceph control container is unavailable"))
	}
	for _, pool := range cephFSConfiguredPools(config) {
		count := servicehook.PoolPlacementDomains(c, pool)
		needed := pool.Replicas
		if ec := pool.ErasureCode; ec != nil {
			needed = ec.K + ec.M
		}
		if count < needed {
			return servicehook.Invalid(fmt.Errorf("cephfs pool %q needs %d distinct %s domains in root %q with device class %q; cluster owns %d", pool.Name, needed, pool.FailureDomain, pool.CRUSHRoot, pool.DeviceClass, count))
		}
	}
	return nil
}

func cephFSConfiguredPools(config Config) []ceph.PoolConfig {
	return append([]ceph.PoolConfig{config.MetadataPool, config.DataPool}, config.AdditionalDataPools...)
}

func normalizeCephFSConfig(config Config) (Config, error) {
	if config.Name == "" {
		config.Name = "tc-cephfs"
	}
	// A generated pool name adds up to 9 characters ("-metadata") and may have
	// at most 128, so a name of 110 characters leaves room for every suffix.
	if (config.Name[0] >= '0' && config.Name[0] <= '9') || len(config.Name) > 110 || !naming.PoolResource.MatchString(config.Name) {
		return config, servicehook.Invalid(errors.New("filesystem name must use letters, digits, underscores, dots or dashes, start with a letter or underscore, and fit generated pool names"))
	}
	if config.NoInitialMDS && (config.ActiveMDS != 0 || config.StandbyMDS != 0 || config.StandbyReplay) {
		return config, servicehook.Invalid(errors.New("NoInitialMDS requires omitted active/standby counts and no standby replay"))
	}
	if config.ActiveMDS == 0 {
		config.ActiveMDS = 1
	}
	if err := validateMDSCounts(config.ActiveMDS, config.StandbyMDS); err != nil {
		return config, err
	}
	if config.StandbyReplay && config.StandbyMDS == 0 {
		return config, servicehook.Invalid(errors.New("standby replay requires at least one standby MDS"))
	}
	if config.MetadataPool.Name == "" {
		config.MetadataPool.Name = config.Name + "-metadata"
	}
	if config.DataPool.Name == "" {
		config.DataPool.Name = config.Name + "-data"
	}
	if config.MetadataPool.ErasureCode != nil || config.DataPool.ErasureCode != nil {
		return config, servicehook.Invalid(errors.New("CephFS metadata and default data pools must be replicated; use additional pools for erasure-coded file data"))
	}
	config.AdditionalDataPools = slices.Clone(config.AdditionalDataPools)
	pools := []*ceph.PoolConfig{&config.MetadataPool, &config.DataPool}
	for i := range config.AdditionalDataPools {
		pools = append(pools, &config.AdditionalDataPools[i])
	}
	names := make(map[string]bool, len(pools))
	for _, pool := range pools {
		if pool.Application != "" && pool.Application != "cephfs" {
			return config, servicehook.Invalid(fmt.Errorf("CephFS pool %q must use application cephfs", pool.Name))
		}
		pool.Application = "cephfs"
		resolved, err := servicehook.NormalizePool(*pool)
		if err != nil {
			return config, fmt.Errorf("configure CephFS pool %q: %w", pool.Name, err)
		}
		*pool = resolved
		if names[pool.Name] {
			return config, servicehook.Invalid(fmt.Errorf("CephFS pool name %q is duplicated", pool.Name))
		}
		names[pool.Name] = true
	}
	return config, nil
}

func validateMDSCounts(active, standby int) error {
	// Ceph's MAX_MDS is 0x100; standby_count_wanted is a signed 32-bit field.
	if active < 1 || active > 256 || standby < 0 || uint64(standby) > 1<<31-1 || active > int(^uint(0)>>1)-standby {
		return servicehook.Invalid(errors.New("active MDS count must be 1..256 and standby count 0..2147483647 without overflowing their total"))
	}
	return nil
}
