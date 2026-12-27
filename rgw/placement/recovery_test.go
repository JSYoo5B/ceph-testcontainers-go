package placement

import (
	"context"
	"errors"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwtest"
	"github.com/moby/moby/api/types/container"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// interruptedGateway fails one start after stopping the same container and
// refuses to execute admin commands until Start has actually restored it.
type interruptedGateway struct {
	*gwtest.PlacementContainer
	stopped, failStart    bool
	loseStopReply         bool
	loseCompletedStop     bool
	started               string
	losePostStartHostname bool
}

func (g *interruptedGateway) Stop(ctx context.Context, grace *time.Duration) error {
	if g.loseStopReply {
		g.loseStopReply = false
		return errors.New("Docker accepted stop but its reply was lost")
	}
	g.stopped = true
	err := g.PlacementContainer.Stop(ctx, grace)
	if err == nil && g.loseCompletedStop {
		return errors.New("stop completed but Docker lost the reply")
	}
	return err
}

func (g *interruptedGateway) Start(ctx context.Context) error {
	if g.failStart {
		g.failStart = false
		return errors.New("engine unavailable during start")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	g.stopped = false
	g.started += "/restart"
	return g.PlacementContainer.Start(ctx)
}

func (g *interruptedGateway) State(context.Context) (*container.State, error) {
	return &container.State{Running: !g.stopped, StartedAt: g.started}, nil
}

func (g *interruptedGateway) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if g.losePostStartHostname && g.StartCount > 0 && len(args) == 1 && args[0] == "hostname" {
		g.losePostStartHostname = false
		return 0, nil, errors.New("lost first restarted hostname read")
	}
	if g.stopped {
		return 0, nil, errors.New("exec on a stopped gateway")
	}
	return g.PlacementContainer.Exec(ctx, args, opts...)
}

// placementControl models a separate CLI container sharing the cluster's
// native defaults. A split essential image can lack radosgw-admin.
type placementControl struct {
	*gwtest.PlacementContainer
	missingAdmin bool
}

func (c *placementControl) GetContainerID() string { return "control" }

func (c *placementControl) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if c.missingAdmin && gwtest.Argv(args)[0] == "radosgw-admin" {
		return supervised.LaunchFailedExit, nil, nil
	}
	return c.PlacementContainer.Exec(ctx, args, opts...)
}

func TestPlacementRechecksStartupDefaultsBeforeResuming(t *testing.T) {
	f := gwtest.NewPlacementContainer()
	ctr := &interruptedGateway{PlacementContainer: f, failStart: true, started: "original"}
	control := &placementControl{PlacementContainer: f}
	g := gwtest.NewGateway(ctr, control)
	p, err := create(t.Context(), g.Core, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := apply(t.Context(), g.Core, p); err == nil || !ctr.stopped {
		t.Fatalf("initial restart: %v, stopped=%t", err, ctr.stopped)
	}
	control.missingAdmin = true
	if err := apply(t.Context(), g.Core, p); !errors.Is(err, ceph.ErrImageCapability) || !ctr.stopped || f.StartCount != 0 {
		t.Fatalf("resume without admin control: %v, starts=%d", err, f.StartCount)
	}
	control.missingAdmin = false
	f.ForeignDefault = true
	if err := apply(t.Context(), g.Core, p); !errors.Is(err, ceph.ErrInvalidRequest) || !ctr.stopped || f.StartCount != 0 {
		t.Fatalf("resume with changed default: %v, starts=%d", err, f.StartCount)
	}
	f.ForeignDefault = false
	if err := apply(t.Context(), g.Core, p); err != nil || ctr.stopped || f.StartCount != 1 || f.StopCount != 1 {
		t.Fatalf("after restoring defaults: %v, starts=%d, stops=%d", err, f.StartCount, f.StopCount)
	}
}

func TestPlacementRecognizesCompletedStopDespiteLostReply(t *testing.T) {
	g, f := newRGWPlacementFixture()
	ctr := &interruptedGateway{PlacementContainer: f, loseCompletedStop: true, started: "original"}
	g.Replace(ctr)
	p, err := create(t.Context(), g.Core, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := apply(t.Context(), g.Core, p); err != nil || ctr.stopped || f.StartCount != 1 || f.StopCount != 1 {
		t.Fatalf("Apply after lost reply: %v, stopped=%t, starts=%d stops=%d", err, ctr.stopped, f.StartCount, f.StopCount)
	}
}

func TestPlacementRetryRestartsOnlyItsOwnStoppedGeneration(t *testing.T) {
	for _, replaced := range []bool{false, true} {
		g, f := newRGWPlacementFixture()
		ctr := &interruptedGateway{PlacementContainer: f, failStart: true, started: "original"}
		g.Replace(ctr)
		p, err := create(t.Context(), g.Core, testConfig())
		if err != nil {
			t.Fatal(err)
		}
		copyHandle := *p
		if err := apply(t.Context(), g.Core, p); err == nil || !ctr.stopped {
			t.Fatalf("Apply after failed start: %v, stopped=%t", err, ctr.stopped)
		}
		if replaced {
			// Someone else restarted and fenced this container since Apply.
			ctr.started = "external restart"
		}
		err = reload(t.Context(), g.Core, &copyHandle)
		if replaced {
			if err == nil || !ctr.stopped || f.StartCount != 0 {
				t.Fatalf("fenced generation resumed: %v, starts=%d", err, f.StartCount)
			}
		} else if err != nil || ctr.stopped || f.StopCount != 1 || f.StartCount != 1 {
			t.Fatalf("retry: %v, stopped=%t, stops=%d starts=%d", err, ctr.stopped, f.StopCount, f.StartCount)
		}
	}
}

func TestPlacementRecoversWhenAmbiguousStopCompletesAfterReturn(t *testing.T) {
	g, f := newRGWPlacementFixture()
	ctr := &interruptedGateway{PlacementContainer: f, loseStopReply: true, started: "original"}
	g.Replace(ctr)
	p, err := create(t.Context(), g.Core, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := apply(t.Context(), g.Core, p); err == nil || ctr.stopped {
		t.Fatalf("lost stop reply: %v, stopped=%t", err, ctr.stopped)
	}
	// A retry before Docker completes the stop must not issue another stop.
	if err := apply(t.Context(), g.Core, p); err == nil || f.StopCount != 0 || f.StartCount != 0 {
		t.Fatalf("redispatched while the original generation was running: %v", err)
	}
	ctr.stopped = true
	if err := apply(t.Context(), g.Core, p); err != nil || ctr.stopped || f.StartCount != 1 {
		t.Fatalf("retry: %v, stopped=%t starts=%d", err, ctr.stopped, f.StartCount)
	}
}

func TestPlacementLostStopCanRecognizeAnExternalRestart(t *testing.T) {
	g, f := newRGWPlacementFixture()
	ctr := &interruptedGateway{PlacementContainer: f, loseStopReply: true, started: "original"}
	g.Replace(ctr)
	p, err := create(t.Context(), g.Core, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	if err := apply(t.Context(), g.Core, p); err == nil {
		t.Fatal("missing stop reply was accepted")
	}
	// An operator reconciles a Stop that never took effect. Its old generation
	// no longer runs; the operation still checks the loaded resources.
	ctr.started = "external restart"
	f.ForeignDefault = true
	if err := apply(t.Context(), g.Core, p); !errors.Is(err, ceph.ErrInvalidRequest) || f.StopCount != 0 || f.StartCount != 0 {
		t.Fatalf("accepted external generation with foreign defaults: %v", err)
	}
	f.ForeignDefault = false
	if err := apply(t.Context(), g.Core, p); err != nil || f.StopCount != 0 || f.StartCount != 0 {
		t.Fatalf("restarted reconciled gateway: %v", err)
	}
}

// commitFault changes the model before disrupting the reply or the first
// readback. A delayed dispatch can also fail to confirm its stop.
type commitFault struct {
	*gwtest.PlacementContainer
	cancel                         context.CancelFunc
	loseReply, failRead, committed bool
	exitAfterCommit                bool
	deferOperation                 string
	delayed                        []string
	stopFailures                   int
	commits                        int
}

func (f *commitFault) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if gwtest.IsCancel(args) {
		if f.stopFailures > 0 {
			f.stopFailures--
			return 0, nil, errors.New("command stop could not be confirmed")
		}
		f.delayed = nil
		return 0, nil, nil
	}
	if f.committed && slices.Contains(args, "period") && slices.Contains(args, "get") {
		f.cancel()
	}
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	if f.committed && f.failRead && slices.Contains(args, "period") && slices.Contains(args, "get") {
		f.failRead = false
		return 0, nil, errors.New("readback unavailable")
	}
	if f.deferOperation != "" && slices.Contains(args, f.deferOperation) {
		f.deferOperation = ""
		f.delayed = slices.Clone(args)
		return 0, nil, errors.New("exec accepted but not yet launched")
	}
	code, out, err := f.PlacementContainer.Exec(ctx, args, opts...)
	if err == nil && code == 0 && slices.Contains(args, "commit") {
		f.commits++
		f.committed = true
		if f.exitAfterCommit {
			return gwtest.Reply(args, 5, gwtest.Stream(true, []byte("commit reported EIO")))
		}
		if f.loseReply {
			return 0, nil, errors.New("commit reply lost")
		}
	}
	return code, out, err
}

func realmPlacementFixture() (*gwtest.Gateway, *gwtest.PlacementContainer) {
	g, f := newRGWPlacementFixture()
	f.Group["realm_id"], f.Zone["realm_id"] = "realm-id", "realm-id"
	f.CurrentPeriod = map[string]any{"id": "period-id", "epoch": 1, "realm_epoch": 1, "predecessor_uuid": "", "realm_id": "realm-id", "master_zone": "zone-id",
		"period_map": map[string]any{"id": "period-id", "zonegroups": []any{gwtest.Clone(f.Group)}}}
	return g, f
}

func TestPlacementReconcilesOnlyItsDispatchedPeriodCommit(t *testing.T) {
	for _, tc := range []struct {
		name                                  string
		lostReply, lostRead, foreign, nonzero bool
	}{
		{name: "success then cancellation"},
		{name: "nonzero exit after commit", nonzero: true},
		{name: "lost commit reply", lostReply: true},
		{name: "retry after failed readback", lostReply: true, lostRead: true},
		{name: "foreign edit before retry", lostReply: true, lostRead: true, foreign: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g, f := realmPlacementFixture()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			ctr := &commitFault{PlacementContainer: f, cancel: cancel, loseReply: tc.lostReply, failRead: tc.lostRead, exitAfterCommit: tc.nonzero}
			g.Replace(ctr)
			p, err := create(t.Context(), g.Core, testConfig())
			if err != nil {
				t.Fatal(err)
			}
			copyHandle := *p
			err = apply(ctx, g.Core, p)
			if (err != nil) != tc.lostRead || ctx.Err() == nil {
				t.Fatalf("Apply = %v, cancellation = %v", err, ctx.Err())
			}
			if tc.foreign {
				f.CurrentPeriod["outside"] = "preserve"
			}
			before := gwtest.Clone(f.CurrentPeriod)
			err = apply(t.Context(), g.Core, &copyHandle)
			if tc.foreign && !errors.Is(err, ceph.ErrInvalidRequest) || !tc.foreign && err != nil {
				t.Fatalf("retry = %v", err)
			}
			if ctr.commits != 1 || !reflect.DeepEqual(before, gwtest.Clone(f.CurrentPeriod)) {
				t.Fatal("retry recommitted the owned policy or changed a foreign policy")
			}
		})
	}
}

func TestPlacementUnstoppedCommitPreventsRestaging(t *testing.T) {
	g, f := realmPlacementFixture()
	ctr := &commitFault{PlacementContainer: f, cancel: func() {}, deferOperation: "commit", stopFailures: 2}
	g.Replace(ctr)
	p, err := create(t.Context(), g.Core, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	var pending *ceph.NativeCommandUnstoppedError
	if err := apply(t.Context(), g.Core, p); !errors.As(err, &pending) {
		t.Fatalf("unsettled commit: %v", err)
	}
	staged := gwtest.Clone(f.StagingPeriod)
	f.Calls = nil
	if err := apply(t.Context(), g.Core, p); err == nil {
		t.Fatal("retry succeeded while the earlier command could still launch")
	}
	for _, args := range f.Calls {
		if slices.Contains(args, "update") || slices.Contains(args, "commit") {
			t.Fatalf("retry issued a mutation while the earlier commit was unfenced: %v", args)
		}
	}
	if !reflect.DeepEqual(staged, gwtest.Clone(f.StagingPeriod)) {
		t.Fatal("staging changed before stop was confirmed")
	}
	if err := apply(t.Context(), g.Core, p); err != nil || ctr.commits != 1 {
		t.Fatalf("retry after stop confirmation = %v, commits=%d", err, ctr.commits)
	}
}

func TestPlacementUnstoppedUpdateCannotOverwriteSubsequentStaging(t *testing.T) {
	for _, anotherHandle := range []bool{false, true} {
		g, f := realmPlacementFixture()
		ctr := &commitFault{PlacementContainer: f, cancel: func() {}, deferOperation: "update", stopFailures: 2}
		g.Replace(ctr)
		p, err := create(t.Context(), g.Core, testConfig())
		if err != nil {
			t.Fatal(err)
		}
		var pending *ceph.NativeCommandUnstoppedError
		if err := apply(t.Context(), g.Core, p); !errors.As(err, &pending) {
			t.Fatalf("lost staging update: %v", err)
		}
		if anotherHandle {
			// The fence belongs to the cluster and realm, not to one handle.
			other := *p
			other.activation = &activationState{period: p.activation.period}
			p = &other
		}
		f.Calls = nil
		if err := apply(t.Context(), g.Core, p); err == nil {
			t.Fatal("ignored the unconfirmed staging writer")
		}
		for _, argv := range f.Calls {
			if slices.Contains(argv, "period") {
				t.Fatalf("read or changed period while the earlier writer could still run: %v", argv)
			}
		}
		if anotherHandle {
			continue
		}
		if err := apply(t.Context(), g.Core, p); err != nil || ctr.commits != 1 {
			t.Fatalf("publish after stopping writer: %v, commits=%d", err, ctr.commits)
		}
		f.StagingPeriod["independent"] = "keep"
		if ctr.delayed != nil {
			_, _, _ = f.Exec(t.Context(), ctr.delayed)
		}
		if f.StagingPeriod["independent"] != "keep" {
			t.Fatal("late update overwrote an independent staging edit")
		}
	}
}

func TestPlacementRejectsUnrelatedPeriodLineageAfterReadFailure(t *testing.T) {
	for _, mutate := range []func(map[string]any){
		func(p map[string]any) { p["id"] = "another-period" },
		func(p map[string]any) { p["epoch"] = 1 },
		func(p map[string]any) { p["epoch"] = 3 },
		func(p map[string]any) { p["realm_epoch"] = 2 },
		func(p map[string]any) { p["predecessor_uuid"] = "other-predecessor" },
	} {
		g, f := realmPlacementFixture()
		ctr := &commitFault{PlacementContainer: f, cancel: func() {}, failRead: true}
		g.Replace(ctr)
		p, err := create(t.Context(), g.Core, testConfig())
		if err != nil {
			t.Fatal(err)
		}
		if err := apply(t.Context(), g.Core, p); err == nil {
			t.Fatal("missing readback was accepted")
		}
		mutate(f.CurrentPeriod)
		before := gwtest.Clone(f.CurrentPeriod)
		if err := apply(t.Context(), g.Core, p); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("foreign lineage accepted: %v", err)
		}
		if ctr.commits != 1 || !reflect.DeepEqual(before, gwtest.Clone(f.CurrentPeriod)) {
			t.Fatal("foreign period was overwritten")
		}
	}
}

// mutations returns the commands of f that change zonegroups, zones or periods.
func mutations(f *gwtest.PlacementContainer) (changes []string) {
	for _, args := range f.Calls {
		switch command := strings.Join(gwtest.Command(args), " "); command {
		case "zonegroup placement add", "zone placement add", "period update", "period commit":
			changes = append(changes, command)
		}
	}
	return changes
}

func otherConfig(name string) Config {
	config := testConfig()
	config.Name = name
	return config
}

func TestCreateRequiresTheEarlierRealmChangeToBeApplied(t *testing.T) {
	g, f := realmPlacementFixture()
	first, err := create(t.Context(), g.Core, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	f.Calls = nil
	second, err := create(t.Context(), g.Core, otherConfig("zoned"))
	if !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "apply the earlier") || second != nil || len(mutations(f)) != 0 {
		t.Fatalf("Create before the first Apply = %v, %v, changes %v", second, err, mutations(f))
	}
	if err := apply(t.Context(), g.Core, first); err != nil {
		t.Fatalf("the refused Create kept the first placement from its publication: %v", err)
	}
	second, err = create(t.Context(), g.Core, otherConfig("zoned"))
	if err != nil {
		t.Fatal(err)
	}
	if err := apply(t.Context(), g.Core, second); err != nil {
		t.Fatal(err)
	}
}

// A failed Apply of a sync group can leave its staging period although the
// group was removed, so that the stored zonegroup equals the committed one.
func TestCreateRequiresAStagedRealmChangeToBeTakenBack(t *testing.T) {
	g, f := realmPlacementFixture()
	f.StagingPeriod = gwtest.Clone(f.CurrentPeriod)
	f.StagingPeriod["id"] = "realm-id:staging"
	group := f.StagingPeriod["period_map"].(map[string]any)["zonegroups"].([]any)[0].(map[string]any)
	group["sync_policy"] = map[string]any{"groups": []any{map[string]any{"id": "removed", "status": "allowed"}}}
	stored, mapping, staged := gwtest.Clone(f.Group), gwtest.Clone(f.Zone), gwtest.Clone(f.StagingPeriod)
	p, err := create(t.Context(), g.Core, testConfig())
	if !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "staging period") || p != nil || len(mutations(f)) != 0 {
		t.Fatalf("Create over a staged change = %v, %v, changes %v", p, err, mutations(f))
	}
	if !reflect.DeepEqual(stored, gwtest.Clone(f.Group)) || !reflect.DeepEqual(mapping, gwtest.Clone(f.Zone)) || !reflect.DeepEqual(staged, gwtest.Clone(f.StagingPeriod)) {
		t.Fatal("the refused Create changed the zonegroup, the zone or the staging period")
	}
	// The removed group's Apply restores the staging period to the current one.
	f.StagingPeriod = gwtest.Clone(f.CurrentPeriod)
	f.StagingPeriod["id"] = "realm-id:staging"
	if p, err = create(t.Context(), g.Core, testConfig()); err != nil {
		t.Fatal(err)
	}
	if err := apply(t.Context(), g.Core, p); err != nil {
		t.Fatal(err)
	}
}

func TestCreateRequiresEveryRealmZonegroupToBeApplied(t *testing.T) {
	g, f := realmPlacementFixture()
	f.OtherGroup = map[string]any{"id": "other-group", "realm_id": "realm-id", "placement_targets": []any{}}
	periodMap := f.CurrentPeriod["period_map"].(map[string]any)
	periodMap["zonegroups"] = append(periodMap["zonegroups"].([]any), gwtest.Clone(f.OtherGroup))
	f.OtherGroup["api_name"] = "changed"
	if p, err := create(t.Context(), g.Core, testConfig()); !errors.Is(err, ceph.ErrInvalidRequest) || p != nil || len(mutations(f)) != 0 {
		t.Fatalf("Create beside another changed zonegroup = %v, %v, changes %v", p, err, mutations(f))
	}
	delete(f.OtherGroup, "api_name")
	p, err := create(t.Context(), g.Core, testConfig())
	if err != nil {
		t.Fatal(err)
	}
	// The other zonegroup changes after the creation: Apply has to notice
	// before period update stores a staging period with both changes.
	f.OtherGroup["api_name"], f.Calls = "changed", nil
	if err := apply(t.Context(), g.Core, p); !errors.Is(err, ceph.ErrInvalidRequest) || f.StagingPeriod != nil || len(mutations(f)) != 0 {
		t.Fatalf("Apply = %v, staging %v, changes %v", err, f.StagingPeriod, mutations(f))
	}
	delete(f.OtherGroup, "api_name")
	if err := apply(t.Context(), g.Core, p); err != nil {
		t.Fatal(err)
	}
}

func TestDestinationHandlesPrecedeTheSourcePublication(t *testing.T) {
	g, f := realmPlacementFixture()
	f.CurrentPeriod["master_zone"] = "source-zone"
	for _, name := range []string{"tiered", "zoned"} {
		if _, err := create(t.Context(), g.Core, otherConfig(name)); err != nil {
			t.Fatalf("destination handle %s: %v", name, err)
		}
	}
}

func TestStandaloneGatewayTakesSeveralPlacementsBeforeActivation(t *testing.T) {
	g, _ := newRGWPlacementFixture()
	var last *Placement
	for _, name := range []string{"tiered", "zoned"} {
		p, err := create(t.Context(), g.Core, otherConfig(name))
		if err != nil {
			t.Fatal(err)
		}
		last = p
	}
	if err := apply(t.Context(), g.Core, last); err != nil {
		t.Fatal(err)
	}
}
