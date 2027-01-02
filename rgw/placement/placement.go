package placement

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/testcontainers/testcontainers-go"
)

// StorageClass maps one native S3 storage class to an existing data
// pool. STANDARD is required. Other class names, for example STANDARD_IA, must
// also be accepted by the consumer's S3 SDK. Data pools may be replicated or EC;
// RGW does not require EC overwrites because it writes complete objects.
type StorageClass struct {
	Name, DataPool string
}

// Config adds a fresh, non-default bucket placement target. IndexPool
// and DataExtraPool must be existing replicated pools supporting omap. It never
// changes the zonegroup default or any existing bucket's immutable placement.
// InlineData nil preserves Ceph's true default; false separates object heads
// and data. Quincy before 17.2.6 always inlines and has no such setting: there
// Create returns ceph.ErrUnsupported for false before changing anything. Native
// external placement/topology edits must not race these helpers.
//
// DataExtraPool holds incomplete multipart metadata.
type Config struct {
	Name, IndexPool, DataExtraPool string
	StorageClasses                 []StorageClass
	InlineData                     *bool
	// Tags restrict creation of new buckets using this target to users with
	// at least one matching placement tag. An empty list permits every user.
	// These tags do not grant access to existing buckets or their objects.
	Tags []string
}

// Placement identifies a newly created native policy and its exact runtime
// scope. LocationConstraint can be passed to S3 CreateBucket. Creation stores
// configuration; Apply restarts a standalone gateway or publishes a guarded
// realm period. Import that period into other clusters before explicitly
// activating their gateways with Reload. Failed creation may return a partial
// handle for inspection; it is never rolled back by deleting pools, policies,
// buckets or data. Editing the exported fields does not redirect an operation.
type Placement struct {
	origin
	Name, RealmID, ZonegroupID, ZoneID, LocationConstraint string
	scope                                                  gwbase.NativeScope
	config                                                 Config
	poolIDs                                                map[string]int64
	group, zone                                            map[string]any
	activation                                             *activationState
	confirmed                                              bool
}

// Copies of a placement share recovery state under the owning cluster's lock.
type activationState struct {
	period        map[string]any
	commitPending bool
}

// origin binds a Placement to the gateway core that created it (see
// gwbase.Origin). The alias keeps the embedded field unexported.
type origin = gwbase.Origin

// String names the placement target.
func (p Placement) String() string { return "RGW placement " + p.Name }

// GoString formats the placement target like String.
func (p Placement) GoString() string { return p.String() }

// Format prints String for every verb and flag, so no verb, such as %d or %t,
// walks the fields.
func (p Placement) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, p.String()) }

// State is a native policy snapshot. DefaultPlacement is the zonegroup
// default, which this package never modifies. Creation and activation do not
// assign any user's default placement or storage class.
type State struct {
	Config
	RealmID, ZonegroupID, ZoneID, LocationConstraint, DefaultPlacement string
	// Confirmed reports successful creation/readback of this owned handle.
	// It does not assert that a gateway reloaded the policy or a realm published it.
	Confirmed bool
}

var storageClassName = regexp.MustCompile(`^[A-Z][A-Z0-9_-]{0,127}$`)

func normalizeConfig(config Config) (Config, error) {
	if !naming.PoolResource.MatchString(config.Name) || len(config.Name) > 128 {
		return config, servicehook.Invalid(errors.New("invalid RGW placement name"))
	}
	if config.Name == "default-placement" {
		return config, servicehook.Invalid(errors.New("RGW placement creation requires a new non-default name"))
	}
	for _, pool := range []string{config.IndexPool, config.DataExtraPool} {
		if err := validateExistingPool(pool); err != nil {
			return config, err
		}
	}
	config.StorageClasses = slices.Clone(config.StorageClasses)
	var err error
	config.Tags, err = normalizeTags(config.Tags)
	if err != nil {
		return config, err
	}
	seen := make(map[string]bool)
	for _, class := range config.StorageClasses {
		if !storageClassName.MatchString(class.Name) || seen[class.Name] {
			return config, servicehook.Invalid(errors.New("RGW storage classes must have distinct uppercase names"))
		}
		if err := validateExistingPool(class.DataPool); err != nil {
			return config, err
		}
		seen[class.Name] = true
	}
	if !seen["STANDARD"] {
		return config, servicehook.Invalid(errors.New("RGW placement requires a STANDARD data pool"))
	}
	slices.SortFunc(config.StorageClasses, func(a, b StorageClass) int {
		if a.Name == b.Name {
			return 0
		}
		if a.Name == "STANDARD" {
			return -1
		}
		if b.Name == "STANDARD" {
			return 1
		}
		return strings.Compare(a.Name, b.Name)
	})
	if config.InlineData != nil {
		value := *config.InlineData
		config.InlineData = &value
	}
	return config, nil
}

// Create creates a named target and all its storage classes in the actual
// running zone/zonegroup of gateway g, even if global native defaults changed
// after it started. Existing targets in either scope are rejected. On the
// metadata master of a realm, Create changes nothing and returns
// ceph.ErrInvalidRequest while a stored zonegroup or the staging period differs
// from the committed period: Apply the earlier placement or sync group first,
// because a period publishes every stored change together. Every pool
// must already exist; native IDs are rechecked before each mutation. Changes are
// sequential and partial failure leaves inspectable configuration. On a realm,
// all participating zones need compatible local mappings before publication.
//
//purpose:construction
func Create(ctx context.Context, g *rgw.Gateway, config Config) (*Placement, error) {
	return create(ctx, gwbase.Of(g), config)
}

func create(ctx context.Context, g *gwbase.Core, config Config) (*Placement, error) {
	config, err := normalizeConfig(config)
	if err != nil {
		return nil, err
	}
	admission, err := gwbase.AdmitGateway(ctx, g)
	if err != nil {
		return nil, err
	}
	defer admission.Done()
	ctx = admission.Ctx
	scope, group, inlineOption, err := admitCreation(ctx, g, config)
	if err != nil {
		return nil, err
	}
	poolIDs, err := placementPoolIDs(ctx, g, config)
	if err != nil {
		return nil, err
	}
	apiName, ok := group["api_name"].(string)
	if !ok || apiName == "" {
		return nil, errors.New("RGW zonegroup has no S3 API name")
	}
	p := &Placement{origin: gwbase.NewOrigin(g), Name: config.Name, RealmID: scope.RealmID, ZonegroupID: scope.GroupID, ZoneID: scope.ZoneID,
		LocationConstraint: apiName + ":" + config.Name, scope: scope, config: config, poolIDs: poolIDs, activation: &activationState{}}
	if scope.RealmID != "" {
		if p.activation.period, err = currentPeriod(ctx, g, scope); err != nil {
			return nil, err
		}
		if p.activation.period["realm_id"] != scope.RealmID {
			return nil, errors.New("RGW current period belongs to a different realm")
		}
		// Only the metadata master publishes. A handle on another cluster can
		// wait for a publication that its cluster has yet to import.
		if p.activation.period["master_zone"] == scope.ZoneID {
			if err := requireStoredGroups(ctx, g, scope, p.activation.period, errUnappliedChange); err != nil {
				return nil, err
			}
			// A change that was staged and then taken back is no longer
			// stored, but Apply would still refuse its staging period.
			if err := checkStagingPeriod(ctx, g, scope, p.activation.period, nil, errStagedChange); err != nil {
				return nil, err
			}
		}
	}
	if err := addClasses(ctx, g, p, inlineOption); err != nil {
		return p, err
	}
	return p, confirm(ctx, g, p, group)
}

// admitCreation resolves the gateway's running scope and refuses a name that
// already exists there, a zonegroup without a default placement or an inline
// data policy that the release cannot store. It returns the scope, the
// zonegroup document read before any mutation and whether to pass an explicit
// inline data policy.
func admitCreation(ctx context.Context, g *gwbase.Core, config Config) (gwbase.NativeScope, map[string]any, bool, error) {
	name := config.Name
	scope, err := g.RuntimeScope(ctx)
	if err != nil {
		return gwbase.NativeScope{}, nil, false, err
	}
	group, zone, err := nativeScope(ctx, g, scope)
	if err != nil {
		return gwbase.NativeScope{}, nil, false, err
	}
	if groupTarget(group, name) != nil || zonePlacement(zone, name) != nil {
		return gwbase.NativeScope{}, nil, false, servicehook.Invalid(fmt.Errorf("RGW placement %q already exists in its zonegroup or zone", name))
	}
	if defaultName, _ := group["default_placement"].(string); defaultName == "" {
		return gwbase.NativeScope{}, nil, false, servicehook.Invalid(errors.New("RGW zonegroup has no default placement; refusing implicit default mutation"))
	}
	if config.InlineData == nil {
		return scope, group, false, nil
	}
	// A zone without placements does not show whether the setting exists, so
	// ask the tool itself.
	usage, err := g.Command(ctx, scope, "--help")
	if err != nil {
		return gwbase.NativeScope{}, nil, false, err
	}
	inlineOption := bytes.Contains(usage, []byte("--placement-inline-data"))
	if !inlineOption && !*config.InlineData {
		return gwbase.NativeScope{}, nil, false, inlineDataUnsupported(ctx, g)
	}
	return scope, group, inlineOption, nil
}

// lacksInlineData reports whether no placement of the zone has an inline data
// setting, as in Quincy before 17.2.6. A radosgw-admin that has it prints
// inline_data for every placement.
func lacksInlineData(zone map[string]any) bool {
	pools, _ := zone["placement_pools"].([]any)
	return len(pools) > 0 && !slices.ContainsFunc(pools, func(value any) bool {
		pool, _ := value.(map[string]any)
		info, _ := pool["val"].(map[string]any)
		_, ok := info["inline_data"]
		return ok
	})
}

func inlineDataUnsupported(ctx context.Context, g *gwbase.Core) error {
	release, err := g.Release(ctx)
	if err != nil {
		return err
	}
	return g.Lacks(ceph.ErrUnsupported, release, "RGW placement inline data",
		errors.New("this Ceph release has no inline data setting (radosgw-admin lacks --placement-inline-data) and always inlines object data"))
}

// placementPoolIDs records the native ID of every pool the policy names, so a
// later mutation can refuse a pool that was replaced. Index and multipart
// metadata pools must be replicated.
func placementPoolIDs(ctx context.Context, g *gwbase.Core, config Config) (map[string]int64, error) {
	states, err := servicehook.PoolStates(ctx, g.Cluster())
	if err != nil {
		return nil, err
	}
	pools := make(map[string]ceph.PoolState)
	for _, state := range states {
		pools[state.Name] = state
	}
	poolIDs := make(map[string]int64)
	for _, name := range []string{config.IndexPool, config.DataExtraPool} {
		state, exists := pools[name]
		if !exists || state.Type != "replicated" {
			return nil, servicehook.Invalid(fmt.Errorf("RGW index and multipart metadata pool %q must exist and be replicated", name))
		}
		poolIDs[name] = state.ID
	}
	for _, class := range config.StorageClasses {
		state, exists := pools[class.DataPool]
		if !exists {
			return nil, servicehook.Invalid(fmt.Errorf("RGW data pool %q does not exist", class.DataPool))
		}
		poolIDs[class.DataPool] = state.ID
	}
	return poolIDs, nil
}

// addClasses adds each storage class to the zonegroup target and then to the
// zone mapping, rechecking the scope and pools before every mutation. A
// failure leaves the earlier additions in place for inspection. Without
// inlineOption no inline data policy is passed.
func addClasses(ctx context.Context, g *gwbase.Core, p *Placement, inlineOption bool) error {
	config := p.config
	for _, class := range config.StorageClasses {
		if err := checkResources(ctx, g, p); err != nil {
			return err
		}
		groupArgs := []string{"zonegroup", "placement", "add", "--placement-id", config.Name, "--storage-class", class.Name}
		if len(config.Tags) > 0 {
			groupArgs = append(groupArgs, "--tags", strings.Join(config.Tags, ","))
		}
		if _, err := g.Command(ctx, p.scope, groupArgs...); err != nil {
			return err
		}
		if err := checkResources(ctx, g, p); err != nil {
			return err
		}
		args := []string{"zone", "placement", "add", "--placement-id", config.Name, "--storage-class", class.Name, "--data-pool", class.DataPool,
			"--index-pool", config.IndexPool, "--data-extra-pool", config.DataExtraPool}
		if config.InlineData != nil && inlineOption {
			args = append(args, "--placement-inline-data="+strconv.FormatBool(*config.InlineData))
		}
		if _, err := g.Command(ctx, p.scope, args...); err != nil {
			return err
		}
	}
	return nil
}

// confirm reads the zonegroup and zone back, records them as the snapshot
// activation compares against, and confirms the handle only when the default
// placement is unchanged and the native mapping is exactly the policy.
func confirm(ctx context.Context, g *gwbase.Core, p *Placement, before map[string]any) error {
	var err error
	p.group, p.zone, err = nativeScope(ctx, g, p.scope)
	if err != nil {
		return err
	}
	if p.group["default_placement"] != before["default_placement"] {
		return errors.New("RGW default placement changed during policy creation")
	}
	if _, err := snapshot(p, p.group, p.zone); err != nil {
		// A readback that differs after the creation leaves its outcome
		// unknown, so it is not a refusal.
		return errors.New(err.Error())
	}
	p.confirmed = true
	return nil
}

// Status reads the exact native scope of a created or partial policy, through
// the first running registered gateway, by name, in the scope of the gateway that
// created it. Incomplete or changed mappings return an error; use Gateway.Admin
// for detailed partial inspection. It does not claim a running gateway reloaded
// this configuration. A policy that changed outside the fixture is
// ceph.ErrInvalidRequest.
//
//purpose:observation
func (p *Placement) Status(ctx context.Context) (State, error) {
	origin := gwbase.OriginOf(p)
	if origin.Cluster() == nil {
		return State{}, servicehook.Invalid(errors.New("RGW placement is not owned by a Ceph cluster"))
	}
	admission, err := gwbase.Admit(ctx, origin)
	if err != nil {
		return State{}, err
	}
	defer admission.Done()
	ctx, g := admission.Ctx, admission.Gateway
	if err := checkResources(ctx, g, p); err != nil {
		return State{}, err
	}
	group, zone, err := nativeScope(ctx, g, p.scope)
	if err != nil {
		return State{}, err
	}
	return snapshot(p, group, zone)
}

// Apply activates a confirmed new policy through gateway g. Standalone mode
// explicitly restarts only g; resolve S3Endpoint again because Docker can
// assign a new mapped host port. Other gateways in the same zone require their
// own Apply. Apply each target before you create the next one: creating another
// placement makes the documents of the earlier handles stale, and their Apply
// is refused. Otherwise call Apply on the handle created last, whose restart
// loads the earlier targets too.
//
// After a stop, Start has a bounded context independent of caller
// cancellation. A retry starts a stopped gateway only after another admin
// container verifies its startup scope and policy and the cluster confirms the
// original pool IDs. If Stop loses its reply and the original generation stays
// running, retries refuse another restart until the gateway stops or its
// generation changes.
//
// Realm mode requires the current metadata master and commits a new period only
// when its topology differs solely by this new placement. After a lost commit
// reply, Apply reads the committed period on a separate budget. A retry
// recognizes the exact owned change and preserves unrelated edits. Placement
// publications in one cluster and realm settle earlier placement writers.
// Serialize multisite period publication with Apply. After an uncertain update
// or commit, retry Apply on the original handle and confirm success before
// publishing through the multisite fixture or native commands. Coordinate
// mappings in other zones before publishing a realm policy, import the
// committed period into those clusters and call Reload there. It never changes
// defaults, deletes resources or silently rolls back a partial failure.
//
//purpose:construction,condition
func (p *Placement) Apply(ctx context.Context, g *rgw.Gateway) error {
	return apply(ctx, gwbase.Of(g), p)
}

func apply(ctx context.Context, g *gwbase.Core, p *Placement) error {
	admission, err := gwbase.AdmitGateway(ctx, g)
	if err != nil {
		return err
	}
	defer admission.Done()
	ctx = admission.Ctx
	if err := validateHandle(g, p); err != nil {
		return err
	}
	if !p.confirmed {
		return servicehook.Invalid(errors.New("RGW placement creation has not been confirmed"))
	}
	wanted := restartPolicy{exact: true}
	restored, err := p.resumeRestart(ctx, g, wanted)
	if err != nil || (restored && p.scope.RealmID == "") {
		return err
	}
	group, err := p.runningPolicy(ctx, g, wanted)
	if err != nil {
		return err
	}
	if p.scope.RealmID == "" {
		return p.restart(ctx, g, wanted)
	}
	return publishPeriod(ctx, g, p, groupTarget(group, p.config.Name))
}

// Reload activates a confirmed policy in gateway g through restart,
// including a secondary realm zone. In realm mode the latest locally stored
// committed period must contain the exact owned target and zone. Import the
// published period through the multicluster fixture before reloading another
// cluster. This method never publishes, pulls or rewrites federation topology.
// After a stop, Start has a bounded context independent of caller cancellation.
// A retry starts a stopped gateway only after the cluster confirms the original
// pool IDs and another admin container verifies its startup scope, placement
// mapping and, for a realm, the published target. An unconfirmed stop of the
// still-running original generation must settle before a retry can restart it.
// Resolve S3Endpoint again because Docker may assign a new mapped host port. A
// mapping that changed outside the fixture, or a local committed period without
// the target or the zone, is ceph.ErrInvalidRequest. An incomplete native reply
// has no category.
//
//purpose:construction,condition
func (p *Placement) Reload(ctx context.Context, g *rgw.Gateway) error {
	return reload(ctx, gwbase.Of(g), p)
}

func reload(ctx context.Context, g *gwbase.Core, p *Placement) error {
	admission, err := gwbase.AdmitGateway(ctx, g)
	if err != nil {
		return err
	}
	defer admission.Done()
	ctx = admission.Ctx
	if err := validateHandle(g, p); err != nil {
		return err
	}
	if !p.confirmed {
		return servicehook.Invalid(errors.New("RGW placement creation has not been confirmed"))
	}
	wanted := restartPolicy{published: p.scope.RealmID != ""}
	restored, err := p.resumeRestart(ctx, g, wanted)
	if err != nil || restored {
		return err
	}
	if _, err := p.runningPolicy(ctx, g, wanted); err != nil {
		return err
	}
	return p.restart(ctx, g, wanted)
}

// difference reports native state that differs from the placement's policy. It
// is a refusal only when the native reply is complete: a missing or malformed
// field does not show a change.
func difference(complete bool, text string) error {
	if !complete {
		return errors.New(text)
	}
	return servicehook.Invalid(errors.New(text))
}

// textMembers returns a native list of nonempty texts, or false for anything
// else.
func textMembers(value any) ([]string, bool) {
	values, ok := value.([]any)
	if !ok {
		return nil, false
	}
	texts := make([]string, len(values))
	for i, value := range values {
		if texts[i], _ = value.(string); texts[i] == "" {
			return nil, false
		}
	}
	return texts, true
}

// errStartupScope refuses a restart that would load another scope than the one
// the placement was created in.
var errStartupScope = errors.New("RGW startup scope resolves to different native defaults; refusing gateway restart")

// restartScope checks, in target, that the configured scope of g still selects
// the realm, zonegroup and zone of scope, as a gateway start would.
func restartScope(ctx context.Context, g *gwbase.Core, target testcontainers.Container, scope gwbase.NativeScope) error {
	if configured := g.Scope(); configured.Realm != "" && (configured.Zonegroup == "" || configured.Zone == "") {
		return realmStartupScope(ctx, g, target, scope)
	}
	for _, resource := range []struct {
		kind, id string
	}{{"zonegroup", scope.GroupID}, {"zone", scope.ZoneID}} {
		data, err := g.AdminCommandIn(ctx, target, resource.kind, "get")
		if err != nil {
			return err
		}
		native, err := gwbase.DecodeObject(data)
		if err != nil {
			return err
		}
		if native["id"] != resource.id || native["realm_id"] != scope.RealmID {
			return servicehook.Invalid(errStartupScope)
		}
	}
	return nil
}

// realmStartupScope is restartScope for a gateway that configures its realm and
// leaves the zone or zonegroup to that realm's defaults. From Reef on, zone get
// and zonegroup get fall back to the default realm instead. sync status starts
// the RADOS driver, which resolves the scope as the daemon does, and prints it
// before any sync state.
func realmStartupScope(ctx context.Context, g *gwbase.Core, target testcontainers.Container, scope gwbase.NativeScope) error {
	data, err := g.AdminCommandIn(ctx, target, "sync", "status")
	if err != nil {
		return err
	}
	started := make(map[string]string)
	for line := range strings.Lines(string(data)) {
		fields := strings.Fields(line)
		if len(fields) < 2 || started[fields[0]] != "" {
			continue
		}
		switch fields[0] {
		case "realm", "zonegroup", "zone":
			started[fields[0]] = fields[1]
		}
	}
	if len(started) != 3 {
		return errors.New("RGW sync status does not report the startup scope")
	}
	if started["realm"] != scope.RealmID || started["zonegroup"] != scope.GroupID || started["zone"] != scope.ZoneID {
		return servicehook.Invalid(errStartupScope)
	}
	return nil
}

// validateHandle refuses a gateway that no longer admits admin commands or a
// placement of another cluster.
func validateHandle(g *gwbase.Core, p *Placement) error {
	if err := g.ValidateAdmin(); err != nil {
		return err
	}
	if p == nil || !g.SameCluster(gwbase.OriginOf(p)) {
		return servicehook.Invalid(errors.New("RGW placement is not owned by this cluster"))
	}
	return nil
}

func checkResources(ctx context.Context, g *gwbase.Core, p *Placement) error {
	if err := p.checkRuntime(ctx, g); err != nil {
		return err
	}
	return p.checkPools(ctx, g)
}

func (p *Placement) checkRuntime(ctx context.Context, g *gwbase.Core) error {
	_, err := g.RequireScope(ctx, p.scope, "RGW gateway's native placement scope changed")
	return err
}

func (p *Placement) checkPools(ctx context.Context, g *gwbase.Core) error {
	states, err := servicehook.PoolStates(ctx, g.Cluster())
	if err != nil {
		return err
	}
	for name, id := range p.poolIDs {
		if !slices.ContainsFunc(states, func(state ceph.PoolState) bool { return state.Name == name && state.ID == id }) {
			return servicehook.Invalid(fmt.Errorf("RGW placement pool %q disappeared or was replaced", name))
		}
	}
	return nil
}

func nativeScope(ctx context.Context, g *gwbase.Core, scope gwbase.NativeScope) (map[string]any, map[string]any, error) {
	return nativeScopeIn(ctx, g, g.Container(), scope)
}

func nativeScopeIn(ctx context.Context, g *gwbase.Core, target testcontainers.Container, scope gwbase.NativeScope) (map[string]any, map[string]any, error) {
	data, err := g.CommandIn(ctx, target, scope, "zonegroup", "get")
	if err != nil {
		return nil, nil, err
	}
	group, err := gwbase.DecodeObject(data)
	if err != nil {
		return nil, nil, err
	}
	data, err = g.CommandIn(ctx, target, scope, "zone", "get")
	if err != nil {
		return nil, nil, err
	}
	zone, err := gwbase.DecodeObject(data)
	if err != nil {
		return nil, nil, err
	}
	var changed []string
	for _, identity := range []struct {
		name string
		got  any
		want string
	}{{"zonegroup ID", group["id"], scope.GroupID}, {"zone ID", zone["id"], scope.ZoneID},
		{"zonegroup realm ID", group["realm_id"], scope.RealmID}, {"zone realm ID", zone["realm_id"], scope.RealmID}} {
		switch identity.got {
		case identity.want:
		case nil, "":
			changed = append(changed, "no "+identity.name)
		default:
			changed = append(changed, "another "+identity.name)
		}
	}
	if len(changed) > 0 {
		return nil, nil, servicehook.Invalid(fmt.Errorf("RGW native zone/zonegroup identities changed: %s", strings.Join(changed, ", ")))
	}
	for _, list := range []struct {
		values any
		key    string
		value  string
	}{{group["placement_targets"], "name", ""}, {zone["placement_pools"], "key", "val"}} {
		items, ok := list.values.([]any)
		if !ok {
			return nil, nil, errors.New("RGW native placement listing is missing")
		}
		seen := make(map[string]bool)
		for _, value := range items {
			item, ok := value.(map[string]any)
			if !ok {
				return nil, nil, errors.New("RGW native placement listing is malformed")
			}
			name, ok := item[list.key].(string)
			if !ok || name == "" || seen[name] {
				return nil, nil, errors.New("RGW native placement listing has an invalid or duplicate name")
			}
			if list.value != "" {
				if _, ok := item[list.value].(map[string]any); !ok {
					return nil, nil, errors.New("RGW native placement listing has an incomplete zone mapping")
				}
			}
			seen[name] = true
		}
	}
	zones, ok := group["zones"].([]any)
	if !ok || !slices.ContainsFunc(zones, func(value any) bool { item, ok := value.(map[string]any); return ok && item["id"] == scope.ZoneID }) {
		return nil, nil, servicehook.Invalid(errors.New("RGW native zonegroup no longer contains the gateway zone"))
	}
	return group, zone, nil
}

func groupTarget(group map[string]any, name string) map[string]any {
	targets, _ := group["placement_targets"].([]any)
	for _, value := range targets {
		target, ok := value.(map[string]any)
		if ok && target["name"] == name {
			return target
		}
	}
	return nil
}

func zonePlacement(zone map[string]any, name string) map[string]any {
	pools, _ := zone["placement_pools"].([]any)
	for _, value := range pools {
		pool, ok := value.(map[string]any)
		if ok && pool["key"] == name {
			info, _ := pool["val"].(map[string]any)
			return info
		}
	}
	return nil
}

func snapshot(p *Placement, group, zone map[string]any) (State, error) {
	target, mapping := groupTarget(group, p.config.Name), zonePlacement(zone, p.config.Name)
	if target == nil || mapping == nil {
		return State{}, errors.New("RGW placement has no complete zonegroup target and zone mapping")
	}
	tags, err := nativeTags(target["tags"])
	if err != nil || !slices.Equal(tags, p.config.Tags) {
		return State{}, difference(err == nil, "RGW placement target tags differ from its creation policy")
	}
	classes, ok := mapping["storage_classes"].(map[string]any)
	if !ok {
		return State{}, errors.New("RGW placement storage classes are missing")
	}
	listed, ok := textMembers(target["storage_classes"])
	if !ok || len(listed) != len(p.config.StorageClasses) || len(classes) != len(p.config.StorageClasses) {
		return State{}, difference(ok, "RGW placement storage class set differs from its creation policy")
	}
	if mapping["index_pool"] != p.config.IndexPool || mapping["data_extra_pool"] != p.config.DataExtraPool {
		_, index := mapping["index_pool"].(string)
		_, extra := mapping["data_extra_pool"].(string)
		return State{}, difference(index && extra, "RGW placement metadata pools changed")
	}
	inline := true
	if p.config.InlineData != nil {
		inline = *p.config.InlineData
	}
	// Quincy writes the boolean as a lowercase string from 17.2.6 on. Earlier
	// patches always inline and print no field for any placement.
	got := mapping["inline_data"]
	if lacksInlineData(zone) {
		got = true
	}
	if got != inline && got != strconv.FormatBool(inline) {
		return State{}, difference(got == !inline || got == strconv.FormatBool(!inline), "RGW placement inline data policy changed")
	}
	for _, class := range p.config.StorageClasses {
		native, present := classes[class.Name]
		info, _ := native.(map[string]any)
		pool, complete := info["data_pool"].(string)
		if pool != class.DataPool || !slices.Contains(listed, class.Name) {
			return State{}, difference(complete || !present, "RGW placement data pool or storage class changed")
		}
	}
	config, _ := normalizeConfig(p.config)
	apiName, ok := group["api_name"].(string)
	if !ok || apiName == "" {
		return State{}, errors.New("RGW zonegroup S3 API name is missing")
	}
	defaultName, ok := group["default_placement"].(string)
	if !ok || defaultName == "" {
		return State{}, errors.New("RGW zonegroup default placement is missing")
	}
	return State{Config: config, RealmID: p.scope.RealmID, ZonegroupID: p.scope.GroupID, ZoneID: p.scope.ZoneID, LocationConstraint: apiName + ":" + p.config.Name, DefaultPlacement: defaultName, Confirmed: p.confirmed}, nil
}

func validateExistingPool(name string) error {
	if !naming.ExistingPool.MatchString(name) {
		return servicehook.Invalid(errors.New("invalid native pool name"))
	}
	return nil
}
