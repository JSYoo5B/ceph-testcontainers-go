package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestNoInitialManagersRejectsContradictionsBeforeRuntime(t *testing.T) {
	for _, test := range []struct {
		name, want string
		opt        Option
	}{
		{"positive count", "managers set by more than one WithClusterConfig", WithClusterConfig(ClusterConfig{}.WithManagerCount(1))},
		{"HA count", "managers set by more than one WithClusterConfig", WithClusterConfig(ClusterConfig{}.WithManagerCount(3))},
		{"zero count", "manager", WithClusterConfig(ClusterConfig{}.WithManagerCount(0))},
		{"negative count", "manager", WithClusterConfig(ClusterConfig{}.WithManagerCount(-1))},
	} {
		for _, first := range []bool{false, true} {
			opts := []testcontainers.ContainerCustomizer{test.opt, WithClusterConfig(ClusterConfig{}.WithNoInitialManagers())}
			order := "zero-last"
			if first {
				opts, order = []testcontainers.ContainerCustomizer{WithClusterConfig(ClusterConfig{}.WithNoInitialManagers()), test.opt}, "zero-first"
			}
			t.Run(test.name+"/"+order, func(t *testing.T) {
				var customizers atomic.Int32
				opts = append(opts, testcontainers.CustomizeRequestOption(func(*testcontainers.GenericContainerRequest) error { customizers.Add(1); return nil }))
				// Even a validation regression cannot allocate Docker resources:
				// the canonical canceled fallback is distinguishable from rejection.
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				cluster, err := Run(ctx, "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all", opts...)
				if cluster != nil || err == nil || !strings.Contains(err.Error(), test.want) || errors.Is(err, context.Canceled) || customizers.Load() != 0 {
					t.Fatalf("configuration reached runtime or lost validation: cluster=%v err=%v customizers=%d", cluster, err, customizers.Load())
				}
			})
		}
	}
}

func TestNoInitialManagersPreservesDefaultsAndPositivePoolComposition(t *testing.T) {
	for _, test := range []struct {
		name                 string
		opts                 []Option
		managers, osds, size int
		pools                int
	}{
		{"ordinary default", nil, 1, 2, 2, 0},
		{"ordinary standby", []Option{WithClusterConfig(ClusterConfig{}.WithManagerCount(2))}, 2, 2, 2, 0},
		{"ordinary replacement count", []Option{WithClusterConfig(ClusterConfig{}.WithManagerCount(3).WithManagerCount(1))}, 1, 2, 2, 0},
		{"zero", []Option{WithClusterConfig(ClusterConfig{}.WithNoInitialManagers())}, 0, 2, 2, 0},
		{"zero repeated", []Option{WithClusterConfig(ClusterConfig{}.WithNoInitialManagers().WithNoInitialManagers())}, 0, 2, 2, 0},
		{"zero with pool", []Option{WithClusterConfig(ClusterConfig{}.WithNoInitialManagers().WithPools(PoolConfig{Name: "data"}))}, 0, 2, 2, 1},
		{"pool before zero", []Option{WithClusterConfig(ClusterConfig{}.WithPools(PoolConfig{Name: "data"}).WithNoInitialManagers())}, 0, 2, 2, 1},
		{"final pool replacement", []Option{WithClusterConfig(ClusterConfig{}.WithNoInitialManagers().WithPools(PoolConfig{Name: "discarded"}).WithPools(PoolConfig{Name: "data"}))}, 0, 2, 2, 1},
		{"one storage", []Option{WithClusterConfig(ClusterConfig{}.WithNoInitialManagers().WithOSDCount(1).WithPools(PoolConfig{Name: "data"}))}, 0, 1, 1, 1},
		{"selected storage", []Option{WithClusterConfig(ClusterConfig{}.WithInitialOSDs(OSDConfig{Root: "storage"}, OSDConfig{Root: "storage"}).WithDefaultCRUSHRoot("storage").WithNoInitialManagers())}, 0, 2, 2, 0},
		{"combined zero", []Option{WithClusterConfig(ClusterConfig{}.WithNoInitialManagers().WithNoInitialOSDs())}, 0, 0, 2, 0},
		{"combined reverse", []Option{WithClusterConfig(ClusterConfig{}.WithNoInitialOSDs().WithNoInitialManagers())}, 0, 0, 2, 0},
		{"combined final empty pools", []Option{WithClusterConfig(ClusterConfig{}.WithPools(PoolConfig{Name: "discarded"}).WithPools().WithNoInitialManagers().WithNoInitialOSDs())}, 0, 0, 2, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			settings := options{osds: 2, monitors: 1, managers: 1}
			for _, opt := range test.opts {
				if err := opt(&settings); err != nil {
					t.Fatal(err)
				}
			}
			if !settings.poolDefaultsSet {
				settings.poolReplicas, settings.poolMinSize = min(2, settings.osds), 1
			}
			if err := prepareInitialComposition(&settings); err != nil {
				t.Fatal(err)
			}
			if settings.managers != test.managers || settings.osds != test.osds || settings.poolReplicas != test.size || settings.poolMinSize != 1 || len(settings.pools) != test.pools {
				t.Fatalf("final topology/defaults changed: %+v", settings)
			}
			if test.pools == 1 && (settings.pools[0].Name != "data" || settings.pools[0].Replicas != test.size || settings.pools[0].MinSize != 1) {
				t.Fatalf("initial pool lost final defaults: %+v", settings.pools)
			}
		})
	}
}

func TestNoInitialManagersPreservesPlacementNetworkAndCombinedStorageGuards(t *testing.T) {
	for _, opts := range [][]testcontainers.ContainerCustomizer{
		{WithClusterConfig(ClusterConfig{}.WithNoInitialManagers()), WithNetworkConfig(NetworkConfig{}.WithHostAddress("127.0.0.1"))},
		{WithClusterConfig(ClusterConfig{}.WithNoInitialManagers()), WithHostNetwork(), WithNetworkConfig(NetworkConfig{}.WithSeparateClusterNetwork())},
		{WithClusterConfig(ClusterConfig{}.WithNoInitialManagers().WithOSDCount(1).WithPools(PoolConfig{Name: "data", Replicas: 2}))},
		{WithClusterConfig(ClusterConfig{}.WithNoInitialManagers().WithInitialOSDs(OSDConfig{Root: "elsewhere"}))},
		{WithClusterConfig(ClusterConfig{}.WithNoInitialManagers().WithNoInitialOSDs().WithPools(PoolConfig{Name: "data"}))},
		{WithClusterConfig(ClusterConfig{}.WithPools(PoolConfig{Name: "data"}).WithNoInitialOSDs().WithNoInitialManagers())},
	} {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		cluster, err := Run(ctx, "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all", opts...)
		if cluster != nil || err == nil || errors.Is(err, context.Canceled) {
			t.Fatalf("zero manager bypassed existing pre-allocation guard: %v", err)
		}
	}
}

func TestNoInitialManagersCanceledRunDoesNotAllocateOrCustomize(t *testing.T) {
	for _, opts := range [][]testcontainers.ContainerCustomizer{
		{WithClusterConfig(ClusterConfig{}.WithNoInitialManagers())},
		{WithClusterConfig(ClusterConfig{}.WithNoInitialManagers()), WithHostNetwork(), WithClusterConfig(ClusterConfig{}.WithPools(PoolConfig{Name: "data"}))},
		{WithClusterConfig(ClusterConfig{}.WithNoInitialManagers().WithMonitorCount(3)), WithNetworkConfig(NetworkConfig{}.WithSeparateClusterNetwork())},
		{WithClusterConfig(ClusterConfig{}.WithNoInitialManagers().WithNoInitialOSDs())},
	} {
		var customizers atomic.Int32
		opts = append(opts, testcontainers.CustomizeRequestOption(func(*testcontainers.GenericContainerRequest) error { customizers.Add(1); return nil }))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		cluster, err := Run(ctx, "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all", opts...)
		if cluster != nil || !errors.Is(err, context.Canceled) || customizers.Load() != 0 {
			t.Fatalf("canceled cold constructor reached runtime: cluster=%v err=%v customizers=%d", cluster, err, customizers.Load())
		}
	}
}

func TestNoInitialManagersReadinessUsesQuorumAndOwnedOSDMap(t *testing.T) {
	for _, scenario := range []string{"zero", "positive", "minority", "down", "out", "missing", "different UUID", "invalid map", "canceled"} {
		t.Run(scenario, func(t *testing.T) {
			cluster, control := noInitialManagerFixture()
			cluster.settings.noInitialManagers = true
			good := scenario == "zero" || scenario == "positive"
			if scenario != "zero" {
				cluster.fleet.osdHandles.register(0, &OSDContainer{ID: 0, nativeUUID: control.osdUUID})
				control.osds = []map[string]any{{"osd": 0, "uuid": control.osdUUID, "up": 1, "in": 1, "weight": 1}}
			}
			switch scenario {
			case "minority":
				control.quorum = `{"quorum_names":["a"],"monmap":{"mons":[{"name":"a"},{"name":"b"},{"name":"c"}]}}`
			case "down":
				control.osds[0]["up"] = 0
			case "out":
				control.osds[0]["in"] = 0
			case "missing":
				control.osds = []map[string]any{}
			case "different UUID":
				control.osds[0]["uuid"] = uuid.NewString()
			case "invalid map":
				delete(control.osds[0], "weight")
			}
			// A not-ready scenario's deadline passes when the fake answers the
			// query the scenario fails on, and a ready one has none, so a slow
			// (race-instrumented) run cannot expire before the native reads.
			deadline := clustertest.NewSignalDeadline(t.Context())
			expireOn := "osd dump --format json"
			if scenario == "minority" {
				expireOn = "quorum_status --format json"
			}
			if !good {
				control.after = func(call string) {
					if call == expireOn {
						deadline.Expire()
					}
				}
			}
			ctx := context.Context(deadline)
			if scenario == "canceled" {
				canceled, cancel := context.WithCancel(t.Context())
				cancel()
				ctx = canceled
			}
			err := cluster.waitForInitialDaemons(ctx)
			wantError := error(context.DeadlineExceeded)
			if scenario == "canceled" {
				wantError = context.Canceled
			}
			if good && err != nil || !good && (err == nil || !errors.Is(err, wantError)) {
				t.Fatalf("unexpected bootstrap readiness: %v calls=%v", err, control.calls)
			}
			if good && !slices.Equal(control.calls, []string{"quorum_status --format json", "osd dump --format json"}) {
				t.Fatal("cold bootstrap queried MGR or skipped native quorum/storage", control.calls)
			}
			if scenario == "canceled" && len(control.calls) != 0 {
				t.Fatal("canceled readiness queried native state")
			}
			if slices.Contains(control.calls, "status --format json") || slices.Contains(control.calls, "mgr dump --format json") {
				t.Fatal("cold readiness waited for MGR-produced state")
			}
		})
	}
}

func TestNoInitialManagersPreservesOrdinaryAvailabilityAndCleanBarriers(t *testing.T) {
	for _, available := range []bool{false, true} {
		cluster, control := noInitialManagerFixture()
		control.available = available
		// The deadline passes when the fake answers the first status query,
		// so a slow run still makes exactly one observation before it.
		ctx := clustertest.NewSignalDeadline(t.Context())
		if !available {
			control.after = func(call string) {
				if call == "status --format json" {
					ctx.Expire()
				}
			}
		}
		err := cluster.waitForInitialDaemons(ctx)
		if available && err != nil || !available && !errors.Is(err, context.DeadlineExceeded) || !slices.Equal(control.calls, []string{"status --format json"}) {
			t.Fatalf("ordinary MGR readiness changed: available=%v err=%v calls=%v", available, err, control.calls)
		}
	}
	for _, wait := range []func(*Observer, context.Context) error{(*Observer).WaitForClean, (*Observer).WaitForPGClean} {
		cluster, control := noInitialManagerFixture()
		cluster.settings.noInitialManagers = true
		cluster.fleet.osdHandles.register(0, &OSDContainer{ID: 0, nativeUUID: control.osdUUID})
		// The deadline passes when the fake answers a status query, after the
		// wait observed the synthetic clean statistics, not at a point in time.
		ctx := clustertest.NewSignalDeadline(t.Context())
		control.after = func(call string) {
			if call == "status --format json" {
				ctx.Expire()
			}
		}
		err := wait(observeWaitCluster(cluster), ctx)
		if !errors.Is(err, context.DeadlineExceeded) || !slices.Contains(control.calls, "status --format json") {
			t.Fatalf("absent MGR became PG-clean despite synthetic clean statistics: %v", err)
		}
	}
}

func TestNoInitialManagersFirstAddAdmissionAndIdentityFailures(t *testing.T) {
	cluster, control := noInitialManagerFixture()
	cluster.settings.noInitialManagers = true
	noInitialOSDQueuedCall(t, &cluster.mu, func(ctx context.Context) error { _, err := cluster.AddManager(ctx, "a"); return err })
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if mgr, err := cluster.AddManager(ctx, "a"); mgr != nil || !errors.Is(err, context.Canceled) || len(control.calls) != 0 || cluster.members.roster.managerCount() != 0 || cluster.members.roster.initialManager() != nil {
		t.Fatal("busy/canceled first manager changed native or owned state", err)
	}
	for _, scenario := range []string{"foreign auth", "foreign map", "auth list error", "auth malformed", "create response loss"} {
		t.Run(scenario, func(t *testing.T) {
			cluster, control := noInitialManagerFixture()
			cluster.settings.noInitialManagers = true
			switch scenario {
			case "foreign auth":
				control.auth = `{"auth_dump":[{"entity":"mgr.a","key":"PRIVATE-FIRST-MGR-KEY"}]}`
			case "foreign map":
				control.mgr = `{"epoch":1,"available":true,"active_name":"a","active_gid":99,"standbys":[],"services":{}}`
			case "auth list error":
				control.fail = "auth ls --format json"
			case "auth malformed":
				control.auth = `{"key":"PRIVATE-FIRST-MGR-KEY"}`
			case "create response loss":
				control.fail = "auth get-or-create mgr.a mon allow profile mgr osd allow * mds allow *"
			}
			mgr, err := cluster.AddManager(t.Context(), "a")
			lost := scenario == "create response loss"
			if err == nil || strings.Contains(err.Error(), "PRIVATE-FIRST-MGR-KEY") || (mgr != nil) != lost || cluster.members.roster.managerCount() != map[bool]int{false: 0, true: 1}[lost] || cluster.members.roster.initialManager() != nil {
				t.Fatalf("first Add identity rejection leaked/adopted state: mgr=%v err=%v", mgr, err)
			}
			if lost && (mgr.Container != nil || !mgr.authPending || cluster.members.roster.manager("a") != mgr) {
				t.Fatal("uncertain identity was not retained as an owned partial attempt")
			}
			for _, call := range control.calls {
				if call != "auth ls --format json" && call != "mgr dump --format json" && (scenario != "create response loss" || call != control.fail) {
					t.Fatal("first Add bypassed preflight or attempted daemon startup", control.calls)
				}
			}
			if scenario == "create response loss" {
				// A retry reads the possibly applied identity without issuing
				// get-or-create again. This narrow fake lacks an auth get reply;
				// the full recovery control is in mgr_image_test.go.
				control.auth = `{"auth_dump":[{"entity":"mgr.a"}]}`
				control.calls, control.fail = nil, ""
				if retried, err := cluster.AddManager(t.Context(), "a"); retried != mgr || err == nil || !slices.Equal(control.calls, []string{"auth ls --format json", "mgr dump --format json", "auth get mgr.a"}) {
					t.Fatal("uncertain first auth was replayed or forgotten on retry", err)
				}
			}
		})
	}
}

func TestNoInitialManagersZeroAndPartialOwnershipCleanup(t *testing.T) {
	for _, partial := range []bool{false, true} {
		cluster, control := noInitialManagerFixture()
		cluster.settings.noInitialManagers = true
		if partial {
			// Existing Add retains a descriptor after successful auth but a failed
			// Docker launch. Whole-cluster cleanup disposes of this owned state.
			cluster.members.roster.addManager("a", &ManagerContainer{DaemonName: "a", authOwned: true})
			cluster.members.roster.addManager("b", &ManagerContainer{DaemonName: "b", authOwned: true})
		}
		osd := &hostNetworkFixtureContainer{failTerminationOnce: true}
		cluster.fleet.osdHandles.register(0, &OSDContainer{ID: 0, Container: osd})
		if err := cluster.Terminate(t.Context()); err == nil || !cluster.closed || cluster.members.roster.managerCount() != 0 || cluster.fleet.osdHandles.count() != 1 || control.terminations != 1 {
			t.Fatal("partial storage teardown lost ownership or skipped zero/partial managers", err)
		}
		if err := cluster.Terminate(t.Context()); err != nil || cluster.fleet.osdHandles.count() != 0 || osd.terminations != 2 || control.terminations != 1 {
			t.Fatal("cleanup repeated completed MON phase or skipped retained OSD", err)
		}
		if mgr, err := cluster.AddManager(t.Context(), "a"); mgr != nil || err == nil || len(control.calls) != 0 || cluster.members.roster.initialManager() != nil {
			t.Fatal("terminated cold constructor admitted first manager", err)
		}
	}
}

func noInitialManagerFixture() (*Container, *noInitialManagerControl) {
	control := &noInitialManagerControl{
		osdUUID: uuid.NewString(), osds: []map[string]any{},
		quorum: `{"quorum_names":["a"],"monmap":{"mons":[{"name":"a"}]}}`,
		auth:   `{"auth_dump":[]}`, mgr: `{"epoch":1,"available":false,"active_name":"","active_gid":0,"standbys":[],"services":{}}`,
	}
	cluster := &Container{Container: control, settings: options{startupTimeout: time.Second}, fleet: osdFleetState{osdHandles: osdRegistry{owned: map[int]*OSDContainer{}}}}
	return cluster, control
}

type noInitialManagerControl struct {
	testcontainers.Container
	quorum, osdUUID, auth, mgr, fail string
	osds                             []map[string]any
	available                        bool
	calls                            []string
	terminations                     int
	// after, when set, sees each query once it is recorded.
	after func(call string)
}

func (c *noInitialManagerControl) Terminate(context.Context, ...testcontainers.TerminateOption) error {
	c.terminations++
	return nil
}

func (c *noInitialManagerControl) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	call := strings.Join(monitorQuorumTestModuleArgs(args), " ")
	c.calls = append(c.calls, call)
	if c.after != nil {
		c.after(call)
	}
	if call == c.fail {
		if monitorQuorumTestCommand(args) {
			return monitorQuorumTestReader(args, 1, []byte("PRIVATE-FIRST-MGR-KEY"))
		}
		return 1, noInitialOSDStream("PRIVATE-FIRST-MGR-KEY"), nil
	}
	var result string
	switch call {
	case "quorum_status --format json":
		result = c.quorum
	case "osd dump --format json":
		data, _ := json.Marshal(map[string]any{"flags": "", "osds": c.osds})
		result = string(data)
	case "status --format json":
		result = fmt.Sprintf(`{"mgrmap":{"available":%t},"osdmap":{"num_osds":1,"num_up_osds":1,"num_in_osds":1},"pgmap":{"num_pgs":8,"pgs_by_state":[{"state_name":"active+clean","count":8}]}}`, c.available)
	case "auth ls --format json":
		result = c.auth
	case "mgr dump --format json":
		result = c.mgr
	default:
		return 1, noInitialOSDStream("unexpected cold-manager test command"), nil
	}
	if monitorQuorumTestCommand(args) {
		return monitorQuorumTestReader(args, 0, []byte(result))
	}
	return 0, noInitialOSDStream(result), nil
}
