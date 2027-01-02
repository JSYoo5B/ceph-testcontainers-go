package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
)

// PoolConfig describes a pool in the disposable, file-backed cluster.
// Zero PGNum selects 8 PGs with autoscaling disabled. A nil ErasureCode creates
// a replicated pool, with the cluster's replica/min-size defaults when omitted
// (normally 2/1, or 1/1 for one initial OSD). Application
// can be rados, rbd, cephfs, rgw or a custom name; empty leaves it unassigned.
// Name uses letters, digits, '_', '.' and '-' and must not start with '.' or
// '-'. Replicas is 1 to 10 and must be zero for an erasure-coded pool. MinSize
// is 1 to Replicas for a replicated pool and K to K+M for an erasure-coded one.
// FailureDomain puts each replica or shard in a distinct osd, host, rack or
// zone bucket. For RBD pools that need rbd pool init, use rbd.WithPools or
// rbd.InitPool.
type PoolConfig struct {
	Name        string
	PGNum       int
	Replicas    int
	MinSize     int
	Application string
	// FailureDomain selects distinct osd, host, rack or zone buckets. Empty
	// uses host in stretch mode and osd otherwise.
	FailureDomain string
	// CRUSHRoot selects the hierarchy root; empty uses the cluster's default
	// root, which is default unless ClusterConfig.WithDefaultCRUSHRoot selects another.
	// DeviceClass optionally limits placement to OSDs explicitly configured
	// with that class.
	CRUSHRoot   string
	DeviceClass string
	ErasureCode *ErasureCodeConfig
	// NoHashPSPool clears the pool's hashpspool flag. Ceph then computes each
	// PG's placement seed with the legacy additive formula, the PG number plus
	// the pool ID, instead of hashing the PG number with the pool ID, as for
	// pools that predate the flag. It is set right after the pool is created,
	// before any data is written.
	NoHashPSPool bool
}

// ErasureCodeConfig selects data (K) and parity (M) shards on separate failure
// domains using PoolConfig's placement fields. The fixture uses the portable
// Jerasure reed_sol_van plugin. Replicas must be zero; zero MinSize selects K+1. An explicit
// MinSize of K permits I/O without any spare shard during a failure.
// AllowOverwrites enables partial object writes and is required for RBD and
// CephFS data pools. Their metadata must remain in a replicated pool.
// K is at least 2, M at least 1 and K+M at most 128.
type ErasureCodeConfig struct {
	K               int
	M               int
	AllowOverwrites bool
}

// Pool identifies a pool, its CRUSH rule and optional EC profile.
// CreatePool sets PoolConfig from the request with defaults. Container.Pool
// and Observer.Pools set it from the native policy at lookup time. Neither
// snapshot follows later changes. CRUSHRule names the creation rule on a
// created handle and is empty on lookup. Use Status for the current rule
// ID. Cluster termination disposes of the pool data with the cluster.
//
// The operations on a pool are methods of its handle. The handle identifies
// the native pool that it was created for or looked up as, by name and native
// pool ID, so a later pool that reuses the name is not reached through it.
// Copies of a Pool share that identity. A Pool that does not come from
// Container.CreatePool, Container.Pool or Observer.Pools has no cluster and
// its operations return an error.
type Pool struct {
	PoolConfig
	CRUSHRule          string
	ErasureCodeProfile string
	owner              *Container
	ident              *poolIdentity
}

// poolIdentity is what the copies of one Pool handle share: the native pool
// ID once it is known and whether the handle removed the pool. The owner's
// c.mu guards it, because every operation on a Pool holds that lock.
type poolIdentity struct {
	// bound is false only for a handle that CreatePool returned with an
	// error, before it could read the pool's native ID.
	bound   bool
	id      int64
	removed bool
}

// CreatePool creates a new pool with explicit placement and replication settings.
// It validates the entire config and requires enough eligible owned domains before sending
// any Ceph command. Eligible OSDs completed startup and class assignment and
// have not entered removal or detach. A stopped daemon retains its placement.
// This local preflight does not observe external CRUSH changes.
// Existing pools, profiles and dedicated rules are rejected.
// A non-nil Pool returned with an error identifies resources whose
// creation was attempted; inspect them or terminate the disposable cluster.
// That Pool may not know the native ID of its pool yet: it then binds to the
// pool of its name at its first successful operation, so use it only to clean
// up. In stretch mode only that handle or a copy can bind a pending
// creation. Do not reuse the name before cleanup. A Pool returned without
// an error is always bound to its native pool.
// It never deletes data after a partial command failure. Use WaitForClean before
// application I/O. For RBD, create images in a replicated metadata pool and pass
// the EC pool as data_pool in the native client (or --data-pool to the RBD CLI).
//
// In stretch mode, replicated pools share tc-stretch with size 4 and normal
// min_size 2. Degraded or recovering mode returns ErrInvalidRequest.
// Outside stretch mode the pool uses a
// dedicated CRUSH rule tc-<name>-replicated (or tc-<name>-ec with an EC
// profile of the same name). The autoscaler starts off in either case.
// The returned Pool embeds the resolved PoolConfig and adds CRUSHRule and
// ErasureCodeProfile; it describes the requested settings at creation, while
// Pool.Status reports the current state. The handle identifies its native pool
// by name and native ID, and copies share that identity: after Pool.Remove, or
// when the name belongs to another pool, every method returns an error instead
// of acting on the pool that now has the name.
//
//purpose:construction
func (c *Container) CreatePool(ctx context.Context, config PoolConfig) (*Pool, error) {
	config = resolvePoolDefaults(c.settings, config)
	if err := checkStretchPool(c.settings, config); err != nil {
		return nil, err
	}
	config, err := normalizePoolConfig(config)
	if err != nil {
		return nil, fmt.Errorf("configure pool: %w", err)
	}
	if err := c.lockTopology(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if err := c.poolPolicyReady(); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	if c.settings.zones.stretch() {
		return c.createStretchPool(ctx, config)
	}
	return c.createOrdinaryPool(ctx, config)
}

// createOrdinaryPool creates a pool with its own CRUSH rule, and its own
// profile when it is erasure-coded. The caller holds c.mu.
func (c *Container) createOrdinaryPool(ctx context.Context, config PoolConfig) (*Pool, error) {
	if err := c.checkPoolDomains(config); err != nil {
		return nil, err
	}
	pool := &Pool{PoolConfig: config, CRUSHRule: replicatedPoolRule(config.Name), owner: c, ident: &poolIdentity{}}
	if config.ErasureCode != nil {
		pool.CRUSHRule = erasurePoolRule(config.Name)
		pool.ErasureCodeProfile = pool.CRUSHRule
	}
	names := []poolResource{
		{pool.Name, listPoolNames},
		{pool.CRUSHRule, []string{"osd", "crush", "rule", "ls", "--format", "json"}},
	}
	if pool.ErasureCodeProfile != "" {
		names = append(names, poolResource{pool.ErasureCodeProfile, []string{"osd", "erasure-code-profile", "ls", "--format", "json"}})
	}
	if err := c.checkPoolNamesFree(ctx, names...); err != nil {
		return nil, err
	}
	if err := c.runPoolCommands(ctx, pool, ordinaryPoolCommands(pool)); err != nil {
		return pool, err
	}
	return pool, c.bindCreatedPool(ctx, pool)
}

// createStretchPool creates a pool on the shared stretch rule while stretch
// mode is healthy. Ceph sets the size and min_size. The caller holds c.mu.
func (c *Container) createStretchPool(ctx context.Context, config PoolConfig) (*Pool, error) {
	status, err := c.stretchModeStatus(ctx)
	if err != nil {
		return nil, err
	}
	if !status.Enabled || status.Degraded || status.Recovering {
		return nil, invalidRequest("creating pool %q requires healthy stretch mode", config.Name)
	}
	if err := c.checkPoolDomains(config); err != nil {
		return nil, err
	}
	pool := &Pool{PoolConfig: config, CRUSHRule: stretchRuleName, owner: c, ident: &poolIdentity{}}
	if err := c.checkPoolNamesFree(ctx, poolResource{pool.Name, listPoolNames}); err != nil {
		return nil, err
	}
	if err := c.createBoundStretchPool(ctx, pool); err != nil {
		return pool, err
	}
	return pool, c.runPoolCommands(ctx, pool, finalPoolCommands(config))
}

// checkPoolDomains requires enough owned failure domains for every replica or
// shard. The caller holds c.mu.
func (c *Container) checkPoolDomains(config PoolConfig) error {
	domains := c.fleet.osdHandles.placementDomains(config)
	needed := config.Replicas
	if config.ErasureCode != nil {
		needed = config.ErasureCode.K + config.ErasureCode.M
	}
	if domains < needed {
		return invalid(fmt.Errorf("pool %q needs %d distinct %s domains in root %q with device class %q; cluster owns %d", config.Name, needed, config.FailureDomain, config.CRUSHRoot, config.DeviceClass, domains))
	}
	return nil
}

// poolResource is a name that a pool creation takes, with the command that
// lists the names in use.
type poolResource struct {
	name string
	list []string
}

var listPoolNames = []string{"osd", "pool", "ls", "--format", "json"}

// checkPoolNamesFree refuses a name that Ceph already uses.
func (c *Container) checkPoolNamesFree(ctx context.Context, resources ...poolResource) error {
	for _, resource := range resources {
		data, err := c.conn().ceph(ctx, resource.list...)
		if err != nil {
			return fmt.Errorf("check existing pool resources: %w", err)
		}
		var names []string
		if err := json.Unmarshal(data, &names); err != nil {
			return fmt.Errorf("decode pool resource names: %w", err)
		}
		if slices.Contains(names, resource.name) {
			return invalid(fmt.Errorf("pool resource %q already exists", resource.name))
		}
	}
	return nil
}

func (c *Container) runPoolCommands(ctx context.Context, pool *Pool, commands [][]string) error {
	for _, args := range commands {
		if _, err := c.conn().ceph(ctx, args...); err != nil {
			return fmt.Errorf("create pool %q: %w", pool.Name, err)
		}
	}
	return nil
}

// ordinaryPoolCommands lists the commands that create pool outside stretch
// mode, in order.
func ordinaryPoolCommands(pool *Pool) [][]string {
	config := pool.PoolConfig
	pg := strconv.Itoa(config.PGNum)
	var commands [][]string
	if ec := config.ErasureCode; ec != nil {
		profile := []string{"osd", "erasure-code-profile", "set", pool.ErasureCodeProfile,
			"plugin=jerasure", "technique=reed_sol_van", "k=" + strconv.Itoa(ec.K), "m=" + strconv.Itoa(ec.M),
			"crush-root=" + config.CRUSHRoot, "crush-failure-domain=" + config.FailureDomain}
		if config.DeviceClass != "" {
			profile = append(profile, "crush-device-class="+config.DeviceClass)
		}
		commands = append(commands,
			profile,
			[]string{"osd", "crush", "rule", "create-erasure", pool.CRUSHRule, pool.ErasureCodeProfile},
			[]string{"osd", "pool", "create", pool.Name, pg, pg, "erasure", pool.ErasureCodeProfile, pool.CRUSHRule, "--autoscale-mode=off"},
		)
		if ec.AllowOverwrites {
			commands = append(commands, []string{"osd", "pool", "set", pool.Name, "allow_ec_overwrites", "true"})
		}
	} else {
		size := []string{"osd", "pool", "set", pool.Name, "size", strconv.Itoa(config.Replicas)}
		if config.Replicas == 1 {
			// mon_allow_pool_size_one is enabled only in this disposable fixture.
			size = append(size, "--yes-i-really-mean-it")
		}
		commands = append(commands,
			replicatedCRUSHRuleCommand(config.placement(), pool.CRUSHRule),
			createReplicatedPoolCommand(pool),
			size,
		)
	}
	commands = append(commands, []string{"osd", "pool", "set", pool.Name, "min_size", strconv.Itoa(config.MinSize)})
	return append(commands, finalPoolCommands(config)...)
}

func createReplicatedPoolCommand(pool *Pool) []string {
	pg := strconv.Itoa(pool.PGNum)
	return []string{"osd", "pool", "create", pool.Name, pg, pg, "replicated", pool.CRUSHRule, "--autoscale-mode=off"}
}

// finalPoolCommands lists the last steps of every pool creation.
func finalPoolCommands(config PoolConfig) [][]string {
	var commands [][]string
	if config.NoHashPSPool {
		commands = append(commands, []string{"osd", "pool", "set", config.Name, "hashpspool", "false", "--yes-i-really-mean-it"})
	}
	if config.Application != "" {
		commands = append(commands, []string{"osd", "pool", "application", "enable", config.Name, config.Application})
	}
	return commands
}

// createBoundStretchPool creates the native pool and binds pool to its ID. It
// shares the handle's identity before dispatch: a lost reply or a failed ID read
// can then be settled by the handle's first successful use.
// The caller holds c.mu and has checked that the name is free.
func (c *Container) createBoundStretchPool(ctx context.Context, pool *Pool) error {
	if c.stretchPools == nil {
		c.stretchPools = make(stretchPoolOwners)
	}
	c.stretchPools[pool.Name] = pool.ident
	_, err := c.conn().ceph(ctx, createReplicatedPoolCommand(pool)...)
	if err != nil {
		var failure *NativeFailure
		if errors.As(err, &failure) || errors.Is(err, ErrImageCapability) || errors.Is(err, ErrInvalidRequest) {
			delete(c.stretchPools, pool.Name)
		} else if ctx.Err() == nil {
			// Never replay a create with an uncertain result. Pin its ID
			// if visible, or retire the attempt on confirmed absence.
			states, readErr := (poolCatalog{c.conn()}).states(ctx)
			if readErr == nil {
				index := slices.IndexFunc(states, func(state PoolState) bool { return state.Name == pool.Name })
				if index < 0 {
					delete(c.stretchPools, pool.Name)
				} else {
					pool.ident.bound, pool.ident.id = true, states[index].ID
				}
			}
		}
		return fmt.Errorf("create pool %q: %w", pool.Name, err)
	}
	return c.bindCreatedPool(ctx, pool)
}

func (c *Container) bindCreatedPool(ctx context.Context, pool *Pool) error {
	// If the read fails, return the unbound handle for cleanup.
	state, err := poolCatalog{c.conn()}.state(ctx, pool.Name)
	if err != nil {
		return fmt.Errorf("pool %q was created but its native ID could not be read; the handle is not bound to the pool and binds to the pool of that name at its first successful operation: %w", pool.Name, err)
	}
	pool.ident.bound, pool.ident.id = true, state.ID
	return nil
}

func replicatedCRUSHRuleCommand(config PoolPlacement, rule string) []string {
	args := []string{"osd", "crush", "rule", "create-replicated", rule, config.CRUSHRoot, config.FailureDomain}
	if config.DeviceClass != "" {
		args = append(args, config.DeviceClass)
	}
	return args
}

// placementDomains counts the owned OSD placement domains that config can
// use. The caller holds Container.mu, which serializes topology mutations.
func (r *osdRegistry) placementDomains(config PoolConfig) int {
	domains := make(map[string]struct{})
	for _, osd := range r.each() {
		if !osd.placementReady || osd.removing || osd.purged || osd.purgeIssued || osd.detaching {
			continue
		}
		placement := osd.Placement()
		root := placement.Root
		if root == "" {
			root = cephDefaultRoot
		}
		if root != config.CRUSHRoot || (config.DeviceClass != "" && placement.DeviceClass != config.DeviceClass) {
			continue
		}
		// A pool spreads over osd, host, rack or zone buckets; a root is not a
		// failure domain.
		if domain, ok := crushBucket(config.FailureDomain, osd.ID, placement); ok && config.FailureDomain != "root" && domain != "" {
			domains[domain] = struct{}{}
		}
	}
	return len(domains)
}

var poolResourceName = naming.PoolResource

func normalizePoolConfig(config PoolConfig) (PoolConfig, error) {
	if len(config.Name) > 128 || !poolResourceName.MatchString(config.Name) {
		return config, invalid(errors.New("pool name must use letters, digits, underscores, dots or dashes and cannot start with a dot or dash"))
	}
	if config.Application != "" && (len(config.Application) > 128 || !poolResourceName.MatchString(config.Application)) {
		return config, invalid(errors.New("pool application must use letters, digits, underscores, dots or dashes"))
	}
	placement, err := normalizePoolPlacement(config.placement(), cephDefaultRoot)
	if err != nil {
		return config, err
	}
	config.FailureDomain, config.CRUSHRoot, config.DeviceClass = placement.FailureDomain, placement.CRUSHRoot, placement.DeviceClass
	if config.PGNum == 0 {
		config.PGNum = 8
	}
	if config.PGNum < 1 || uint64(config.PGNum) > uint64(^uint32(0)) {
		return config, invalid(errors.New("pool PG count must be a positive 32-bit integer"))
	}
	if config.ErasureCode == nil {
		if config.Replicas == 0 {
			config.Replicas = 2
		}
		if config.MinSize == 0 {
			config.MinSize = 1
		}
		if config.Replicas < 1 || config.Replicas > 10 {
			return config, invalid(errors.New("pool replicas must be between 1 and 10"))
		}
		if config.MinSize < 1 || config.MinSize > config.Replicas {
			return config, invalid(errors.New("replicated pool min size must be between 1 and replicas"))
		}
		return config, nil
	}
	config = clonePoolConfig(config)
	ec := *config.ErasureCode
	if config.Replicas != 0 {
		return config, invalid(errors.New("erasure-coded pool cannot set replicas; use K and M"))
	}
	// Ceph represents the shard set with 128 entries; bound both terms before
	// adding them so even an oversized caller value cannot overflow an int.
	if ec.K < 2 || ec.M < 1 || ec.K > 127 || ec.M > 126 || ec.K+ec.M > 128 {
		return config, invalid(errors.New("erasure code requires K >= 2, M >= 1 and K+M <= 128"))
	}
	if config.MinSize == 0 {
		config.MinSize = ec.K + 1
	}
	if config.MinSize < ec.K || config.MinSize > ec.K+ec.M {
		return config, invalid(errors.New("erasure-coded pool min size must be between K and K+M"))
	}
	if (config.Application == "rbd" || config.Application == "cephfs") && !ec.AllowOverwrites {
		return config, invalid(errors.New("RBD and CephFS erasure-coded data pools require AllowOverwrites"))
	}
	return config, nil
}
