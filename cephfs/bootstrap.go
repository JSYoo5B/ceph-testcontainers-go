package cephfs

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
)

// bootstrapKind identifies this service in Run provisioning and owned state.
const bootstrapKind = "cephfs"

// cephFSBootstrap validates initial filesystems with the initial composition
// and creates them, with their MDS topologies, once the pools exist.
type cephFSBootstrap struct {
	configs []Config
	zones   map[string]string
}

func newCephFSBootstrap(configs []Config) *cephFSBootstrap {
	b := &cephFSBootstrap{configs: make([]Config, len(configs))}
	for i, config := range configs {
		b.configs[i] = cloneCephFSConfig(config)
	}
	return b
}

func (b *cephFSBootstrap) Kind() string                    { return bootstrapKind }
func (b *cephFSBootstrap) Order() int                      { return 2 }
func (b *cephFSBootstrap) InitialPools() []ceph.PoolConfig { return nil }
func (b *cephFSBootstrap) NeedsManagers() bool             { return true }
func (b *cephFSBootstrap) MGRModules() []string            { return []string{"volumes"} }

func (b *cephFSBootstrap) Prepare(resolve func(ceph.PoolConfig) ceph.PoolConfig, validate func(ceph.PoolConfig) error) error {
	names := make(map[string]bool)
	for i, config := range b.configs {
		config, err := normalizeCephFSConfig(resolveFilesystemPools(resolve, config))
		if err != nil {
			return err
		}
		if names[config.Name] {
			return fmt.Errorf("initial filesystem %q is duplicated", config.Name)
		}
		names[config.Name] = true
		for _, pool := range cephFSConfiguredPools(config) {
			if err := validate(pool); err != nil {
				return err
			}
		}
		if config.NoInitialMDS {
			// Preserve the omitted startup-count request for the runtime constructor;
			// validation above used the ordinary prospective max_mds of one.
			config.ActiveMDS = 0
		}
		b.configs[i] = config
	}
	return nil
}

func (b *cephFSBootstrap) Start(ctx context.Context, c *ceph.Container) error {
	// Refuse before the first filesystem is created. No MON was replaced yet,
	// so the recorded release is the one of every MON.
	facts, err := ceph.FactsOf(c)
	if err != nil {
		return err
	}
	if err := checkStandbyIsolation(facts.CephVersion, len(b.configs)); err != nil {
		return err
	}
	for _, config := range b.configs {
		var opts []testcontainers.ContainerCustomizer
		if len(b.zones) > 0 {
			// The fleet sets the reserved daemon ID before applying customizers.
			// Later scale and replacement IDs have no initial assignment.
			opts = append(opts, testcontainers.CustomizeRequestOption(func(req *testcontainers.GenericContainerRequest) error {
				if zone := b.zones[req.Env["CEPH_MDS_ID"]]; zone != "" {
					return c.WithZone(zone)(req)
				}
				return nil
			}))
		}
		if _, err := startFilesystem(ctx, c, config, opts...); err != nil {
			return err
		}
	}
	return nil
}

func (b *cephFSBootstrap) PlaceInitialDaemon(name, zone string) bool {
	for _, config := range b.configs {
		if config.NoInitialMDS {
			continue
		}
		// Validate the canonical ID without enumerating a potentially large standby count.
		index := 0
		if name != "a" {
			var err error
			index, err = strconv.Atoi(strings.TrimPrefix(name, config.Name+"-"))
			if err != nil || index < 0 {
				continue
			}
		}
		if index < config.ActiveMDS+config.StandbyMDS && cephFSMDSID(config.Name, index) == name {
			if b.zones == nil {
				b.zones = make(map[string]string)
			}
			b.zones[name] = zone
			return true
		}
	}
	return false
}
