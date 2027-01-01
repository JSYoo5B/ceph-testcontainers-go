package cephfs

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/testcontainers/testcontainers-go"
)

// errNilCluster refuses an operation without a cluster: a nil cluster, a nil
// filesystem or one that has no cluster.
var errNilCluster = servicehook.Invalid(errors.New("cephfs cluster is unavailable"))

// errMDSUnavailable refuses an MDS operation on a nil MDS or one without the
// creation identity of an owned daemon.
var errMDSUnavailable = servicehook.Invalid(errors.New("original owned MDS creation identity is unavailable"))

// Start creates one filesystem with dedicated pools and its
// ActiveMDS+StandbyMDS daemons on an existing cluster. A zero config selects
// the default filesystem tc-cephfs with one active MDS named a. Every pool and
// OSD placement is validated before mutations. Existing filesystems are
// rejected instead of modified. Creating a second filesystem enables Ceph's
// global enable_multiple flag; the existing filesystem and its configuration
// are preserved. With a MON of Quincy or Reef 18.2.0 to 18.2.2 in quorum, a
// second filesystem returns ceph.ErrUnsupported before pool creation because
// that MON cannot isolate standbys. Start reads the releases of the MONs in
// quorum, and the oldest one decides, also after the MONs were replaced with
// another release.
//
// Customizers apply to each MDS and must preserve its identity, config, keyring,
// entrypoint and networking. A non-nil result with an error identifies attempted
// resources; the cluster owns cleanup, including partial daemon startup.
//
//purpose:construction
func Start(ctx context.Context, c *ceph.Container, config Config, opts ...testcontainers.ContainerCustomizer) (*Filesystem, error) {
	if c == nil {
		return nil, errNilCluster
	}
	return startFilesystem(ctx, c, config, opts...)
}

// Filesystems returns the cluster's owned filesystem descriptors sorted by
// filesystem name, including a descriptor whose setup partially failed. The
// cluster owns their MDS containers.
// This local snapshot waits for concurrent topology edits to finish.
// Its slice-only signature cannot report cancellation or distinguish it
// from an empty inventory.
//
//purpose:observation
func Filesystems(c *ceph.Container) []*Filesystem {
	if c == nil {
		return nil
	}
	servicehook.Lock(c)
	defer servicehook.Unlock(c)
	return filesystems(c).sorted()
}

// Remove deletes this owned filesystem: it gracefully stops its ranks and removes
// it in the FSMap, terminates its MDS daemons, deletes their Cephx keys and removes the
// metadata, default data and AdditionalDataPools that its configuration
// created, together with their CRUSH rules and EC profiles. Pools attached
// later with AddDataPool are detached but kept; remove them with
// ceph.Pool.Remove (see ceph.Container.Pool). File data in the removed pools is destroyed. Stop
// clients, CephFS mirrors and subvolume operations on the filesystem first;
// their handles fail afterwards. An MDS key that existed before its daemon
// started is not deleted. A retry after an error continues with
// whatever remains. After a partial Start, Remove cleans the resources of
// attempted pool creations, preserving pools that Start found pre-existing.
// If a partially created pool could not be identified, Remove refuses to
// delete a live pool with that name. An unconfirmed filesystem creation also
// refuses removal of a live same-named filesystem. If graceful shutdown
// cannot complete within the caller or
// startup timeout, removal returns an error without forcing the MDSs to fail.
// The filesystem may remain marked down and stays owned for a later retry.
//
// Remove acts on this descriptor. One that Remove already removed, or that is
// not the one the cluster owns for its name, returns an error.
//
// It requests fs set <name> down true and requires the filesystem's native up
// map to be empty before fs rm, so a rank that is still stopping or
// reconnecting blocks removal, and health warnings never authorize a forced fs
// fail. After fs rm it waits until every owned daemon of the other owned
// filesystems carries its own filesystem's ID as join_fscid in the FSMap
// again, since some monitors clear it on every remaining daemon until that
// daemon's next beacon. It does not wait for a daemon that the monitors mark
// laggy, such as a dead MDS that no standby replaced. A retry checks this
// again even when the filesystem is already absent, so a removal that failed in this wait is never reported
// as done without it.
//
//purpose:lifetime
func (fs *Filesystem) Remove(ctx context.Context) error {
	if fs == nil || fs.base().Cluster() == nil {
		return errNilCluster
	}
	return removeFilesystem(ctx, fs.base().Cluster(), fs)
}

// WithFilesystems creates named filesystems and their MDS topologies during
// Run. No arguments selects the default filesystem. Repeated options replace
// the list; Start can add further filesystems after Run returns.
// On Quincy and Reef 18.2.0 to 18.2.2, Run refuses a list of multiple
// filesystems with ceph.ErrUnsupported before creating any of their pools.
//
//purpose:construction
func WithFilesystems(configs ...Config) ceph.Option {
	if len(configs) == 0 {
		configs = []Config{{}}
	}
	// Copy now, so that later changes to the caller's configs do not reach Run.
	captured := newCephFSBootstrap(configs).configs
	return servicehook.WithBootstrap(bootstrapKind, false, func() (servicehook.Bootstrap, error) { return newCephFSBootstrap(captured), nil })
}

// defaultFilesystem selects the default filesystem when no filesystem option
// was given.
func defaultFilesystem() ceph.Option {
	return servicehook.WithBootstrap(bootstrapKind, true, func() (servicehook.Bootstrap, error) { return newCephFSBootstrap([]Config{{}}), nil })
}

// filesystemRegistry is the cluster's per-cluster CephFS state.
type filesystemRegistry struct {
	// setupMu serializes filesystem creation, removal and MDS topology
	// changes. It is taken before the cluster mutex.
	setupMu sync.Mutex
	// byName holds the owned filesystems. The cluster mutex guards it.
	byName map[string]*Filesystem
	// maxFileSizes holds the max_file_size override of each filesystem that
	// is not restored yet. setupMu guards it. A removed
	// filesystem's entry stays but is inert: no operation admits that core
	// again, and a filesystem created later under the same name is a new
	// descriptor.
	maxFileSizes map[*Filesystem]*maxFileSizeState
	// readOnlyFaults holds the MDS process of each filesystem that
	// MDS.ForceReadOnly sent force_readonly to, by GID. setupMu guards
	// it. Entries stay: a GID is never reused, so an entry of a replaced
	// process is inert.
	readOnlyFaults map[mdsReadOnlyKey]*mdsReadOnlyState
}

// filesystems returns the cluster's filesystem registry, creating it on first
// use.
func filesystems(c *ceph.Container) *filesystemRegistry {
	return servicehook.Extension(c, bootstrapKind, func() any {
		return &filesystemRegistry{byName: make(map[string]*Filesystem), maxFileSizes: make(map[*Filesystem]*maxFileSizeState), readOnlyFaults: make(map[mdsReadOnlyKey]*mdsReadOnlyState)}
	}).(*filesystemRegistry)
}

func (r *filesystemRegistry) sorted() []*Filesystem {
	result := slices.Collect(maps.Values(r.byName))
	slices.SortFunc(result, func(a, b *Filesystem) int { return strings.Compare(a.base().Name(), b.base().Name()) })
	return result
}

// ConfigTargets lists MDS containers that read the cluster's ceph.conf.
func (r *filesystemRegistry) ConfigTargets() map[string]testcontainers.Container {
	targets := make(map[string]testcontainers.Container)
	for _, fs := range r.byName {
		if fs == nil {
			continue
		}
		fs.fleet().addConfigTargets(targets)
	}
	return targets
}

// RequiresMGRModule reports that owned filesystems need the volumes module.
func (r *filesystemRegistry) RequiresMGRModule(module string) bool {
	return module == "volumes" && len(r.byName) != 0
}

func resolveFilesystemDefaults(c *ceph.Container, config Config) Config {
	return resolveFilesystemPools(func(pool ceph.PoolConfig) ceph.PoolConfig { return servicehook.ResolvePool(c, pool) }, config)
}

func resolveFilesystemPools(resolve func(ceph.PoolConfig) ceph.PoolConfig, config Config) Config {
	config = cloneCephFSConfig(config)
	config.MetadataPool = resolve(config.MetadataPool)
	config.DataPool = resolve(config.DataPool)
	for i := range config.AdditionalDataPools {
		config.AdditionalDataPools[i] = resolve(config.AdditionalDataPools[i])
	}
	return config
}

func cloneCephFSConfig(config Config) Config {
	config.MetadataPool = servicehook.ClonePool(config.MetadataPool)
	config.DataPool = servicehook.ClonePool(config.DataPool)
	config.AdditionalDataPools = slices.Clone(config.AdditionalDataPools)
	for i := range config.AdditionalDataPools {
		config.AdditionalDataPools[i] = servicehook.ClonePool(config.AdditionalDataPools[i])
	}
	return config
}

// AdminTarget resolves an intact daemon while the cluster topology is locked.
func (r *filesystemRegistry) AdminTarget(name string) testcontainers.Container {
	for _, fs := range r.byName {
		if fs == nil {
			continue
		}
		if target := fs.fleet().adminTarget(name); target != nil {
			return target
		}
	}
	return nil
}
