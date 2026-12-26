package ceph

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/monstore"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestMonitorRemovalCleansNeverJoinedDescriptor(t *testing.T) {
	control := &monitorLifecycleControl{members: []string{"a"}, quorum: []string{"a"}}
	cluster := monitorLifecycleFixture(control)
	cluster.members.roster.addMonitor("b", &MonitorContainer{DaemonName: "b"})
	if err := monitorHandle(t, t.Context(), cluster, "b").Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cluster.members.roster.monitor("b") != nil || control.removals != 0 || control.copies != 1 || cluster.members.monitorTerminated {
		t.Fatal("never-joined cleanup changed native membership or retained ownership")
	}
}

func TestMonitorRemovalRetriesDockerCleanupAfterMembershipDisappears(t *testing.T) {
	control := &monitorLifecycleControl{members: []string{"a", "b", "c"}, quorum: []string{"a", "b", "c"}}
	cluster := monitorLifecycleFixture(control)
	daemon := &monitorLifecycleDaemon{terminateErr: errors.New("temporary Docker cleanup failure")}
	cluster.members.roster.addMonitor("b", &MonitorContainer{Container: daemon, DaemonName: "b"})
	if err := monitorHandle(t, t.Context(), cluster, "b").Remove(t.Context()); err == nil || cluster.members.roster.monitor("b") == nil || slices.Contains(control.members, "b") {
		t.Fatal("failed Docker cleanup did not retain the removed member's container")
	}
	// Another completed topology operation can leave only the surviving MON.
	// Retrying b changes no membership and must not refuse that last member.
	control.members, control.quorum = []string{"a"}, []string{"a"}
	daemon.terminateErr = nil
	if err := monitorHandle(t, t.Context(), cluster, "b").Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cluster.members.roster.monitor("b") != nil || control.removals != 1 || daemon.terminations != 2 || cluster.members.monitorTerminated {
		t.Fatal("retry repeated membership removal or lost Docker cleanup")
	}
}

// Committing a removal renumbers the survivors' ranks, and each drops every
// client session. A warm daemon that then authenticated again with the still
// running removed MON kept it as its session after the MON was gone, so the
// MON's process must already be dead when mon remove is sent.
func TestMonitorRemovalKillsTheMonitorBeforeTheMembershipRemoval(t *testing.T) {
	control := &monitorLifecycleControl{members: []string{"a", "b", "c", "d"}, quorum: []string{"a", "b", "c", "d"}}
	cluster := monitorLifecycleFixture(control)
	daemon := &monitorLifecycleDaemon{}
	cluster.members.roster.addMonitor("b", &MonitorContainer{Container: daemon, DaemonName: "b"})
	if err := monitorHandle(t, t.Context(), cluster, "b").Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	kill := slices.Index(control.calls, "kill removed-monitor")
	removal := slices.IndexFunc(control.calls, func(call string) bool { return strings.HasSuffix(call, " mon remove b") })
	if kill < 0 || removal < 0 || kill > removal {
		t.Fatalf("the removed MON still ran when mon remove was sent: %v", control.calls)
	}
	if daemon.kills != 1 || daemon.terminations != 1 || control.removals != 1 || cluster.members.roster.monitor("b") != nil {
		t.Fatal("removal did not kill, remove and terminate the MON exactly once")
	}
}

// A refused or failed kill sends no mon remove: the MON stays a running,
// owned member, and a retry starts over.
func TestMonitorRemovalWithoutAConfirmedKillDoesNotChangeMembership(t *testing.T) {
	for _, scenario := range []string{"quorum refusal", "kill failure"} {
		t.Run(scenario, func(t *testing.T) {
			control := &monitorLifecycleControl{members: []string{"a", "b", "c"}, quorum: []string{"a", "b", "c"}}
			cluster := monitorLifecycleFixture(control)
			daemon := &monitorLifecycleDaemon{}
			if scenario == "quorum refusal" {
				control.quorum = []string{"a", "b"}
			} else {
				daemon.killErr = errors.New("temporary Docker kill failure")
			}
			owned := &MonitorContainer{Container: daemon, DaemonName: "b"}
			cluster.members.roster.addMonitor("b", owned)
			before := bytes.Clone(cluster.bootstrap.config)
			err := monitorHandle(t, t.Context(), cluster, "b").Remove(t.Context())
			if err == nil || control.removals != 0 || daemon.terminations != 0 || control.copies != 0 || cluster.members.roster.monitor("b") != owned || !bytes.Equal(before, cluster.bootstrap.config) {
				t.Fatalf("removal without a confirmed kill changed membership or ownership: %v", err)
			}
			if scenario == "quorum refusal" && daemon.kills != 0 {
				t.Fatal("a refused removal killed the MON")
			}
			if scenario == "kill failure" && (daemon.kills != 1 || !errors.Is(err, daemon.killErr)) {
				t.Fatalf("kill failure was not reported: %v", err)
			}
		})
	}
}

func TestMonitorRemovalProtectsQuorumForActualMembers(t *testing.T) {
	for _, scenario := range []string{"last member", "remaining minority"} {
		t.Run(scenario, func(t *testing.T) {
			control := &monitorLifecycleControl{members: []string{"a"}, quorum: []string{"a"}}
			cluster := monitorLifecycleFixture(control)
			name := "a"
			if scenario == "remaining minority" {
				control.members, control.quorum = []string{"a", "b", "c"}, []string{"a", "b"}
				cluster.members.roster.addMonitor("b", &MonitorContainer{DaemonName: "b"})
				name = "b"
			}
			if err := monitorHandle(t, t.Context(), cluster, name).Remove(t.Context()); err == nil || control.removals != 0 || cluster.members.monitorTerminated {
				t.Fatal("unsafe native membership removal was accepted")
			}
		})
	}
}

func TestMonitorRemovalConvergesAfterTransientNativeRead(t *testing.T) {
	control := &monitorLifecycleControl{members: []string{"a", "b", "c", "replacement"}, quorum: []string{"a", "b", "c", "replacement"},
		afterRemoval: []monitorLifecycleRead{{timeout: true}}}
	cluster := monitorLifecycleFixture(control)
	daemon := &monitorLifecycleDaemon{}
	cluster.Container, cluster.controlPlane.handle = daemon, control
	if err := monitorHandle(t, t.Context(), cluster, "a").Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	if control.removals != 1 || daemon.terminations != 1 || control.copies != 1 || !cluster.members.monitorTerminated || len(cluster.monitorTopology().monitorsLocked()) != 0 {
		t.Fatal("transient read repeated native mutation or lost primary cleanup")
	}
	if strings.Count(string(cluster.bootstrap.config), "[v2:") != 3 || len(control.afterRemoval) != 0 {
		t.Fatal("control bootstrap addresses were not rebuilt from the surviving native map")
	}
}

func TestMonitorRemovalWaitsForAbsentMemberAndWorkingQuorum(t *testing.T) {
	for _, scenario := range []struct {
		name string
		read monitorLifecycleRead
	}{
		{"stale monmap", monitorLifecycleRead{members: []string{"a", "b", "c", "replacement"}}},
		{"stale quorum", monitorLifecycleRead{quorum: []string{"a", "b", "c", "replacement"}}},
		{"minority quorum", monitorLifecycleRead{quorum: []string{"b"}}},
		{"empty monmap", monitorLifecycleRead{members: []string{}}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			control := &monitorLifecycleControl{members: []string{"a", "b", "c", "replacement"}, quorum: []string{"a", "b", "c", "replacement"},
				afterRemoval: []monitorLifecycleRead{scenario.read}}
			cluster := monitorLifecycleFixture(control)
			cluster.Container, cluster.controlPlane.handle = &monitorLifecycleDaemon{}, control
			if err := monitorHandle(t, t.Context(), cluster, "a").Remove(t.Context()); err != nil {
				t.Fatal(err)
			}
			if control.removals != 1 || control.copies != 1 || strings.Count(string(cluster.bootstrap.config), "[v2:") != 3 {
				t.Fatal("an incomplete native view was published as the surviving membership")
			}
			reads := 0
			for _, call := range control.calls {
				if call == "quorum_status --format json" {
					reads++
				}
			}
			if reads != 3 { // preflight, incomplete view, converged view
				t.Fatalf("native membership did not converge before publishing: %v", control.calls)
			}
		})
	}
}

func TestMonitorRemovalReadDeadlineRetainsOwnershipForRetry(t *testing.T) {
	// The deadline still bounds the preflight read as well. The read after
	// the removal blocks until the deadline, so once the removal is reached
	// the deadline expires at that scripted read. 2 s leaves the preflight
	// read room on a loaded runner, where a 20 ms deadline once expired
	// "before removal" under the race run's load. It does not guarantee it.
	control := &monitorLifecycleControl{members: []string{"a", "b", "c", "replacement"}, quorum: []string{"a", "b", "c", "replacement"},
		afterRemoval: []monitorLifecycleRead{{block: true}}}
	cluster := monitorLifecycleFixture(control)
	cluster.settings.startupTimeout = 2 * time.Second
	daemon := &monitorLifecycleDaemon{}
	cluster.Container, cluster.controlPlane.handle = daemon, control
	err := monitorHandle(t, t.Context(), cluster, "a").Remove(t.Context())
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "after removing monitor a") {
		t.Fatalf("removal did not fail at the deadline of the read after it: %v", err)
	}
	if cluster.members.monitorTerminated {
		t.Fatal("a failed refresh released retry ownership of monitor a")
	}
	if control.removals != 1 || control.copies != 0 || daemon.terminations != 1 {
		t.Fatalf("failed refresh made %d removals, %d config copies and %d terminations, want 1, 0 and 1", control.removals, control.copies, daemon.terminations)
	}
	cluster.settings.startupTimeout = time.Second
	if err := monitorHandle(t, t.Context(), cluster, "a").Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	if control.removals != 1 || control.copies != 1 || daemon.terminations != 2 || !cluster.members.monitorTerminated {
		t.Fatal("retry repeated committed membership removal or skipped owned cleanup")
	}
}

func TestMonitorRemovalConfigCopyFailureRetainsOwnershipForRetry(t *testing.T) {
	control := &monitorLifecycleControl{members: []string{"a", "b", "c"}, quorum: []string{"a", "b", "c"}, copyErr: errors.New("temporary config copy failure")}
	cluster := monitorLifecycleFixture(control)
	daemon := &monitorLifecycleDaemon{}
	cluster.members.roster.addMonitor("b", &MonitorContainer{Container: daemon, DaemonName: "b"})
	before := bytes.Clone(cluster.bootstrap.config)
	if err := monitorHandle(t, t.Context(), cluster, "b").Remove(t.Context()); !errors.Is(err, control.copyErr) || cluster.members.roster.monitor("b") == nil || control.removals != 1 || !bytes.Equal(cluster.bootstrap.config, before) {
		t.Fatalf("failed copy published config or lost removed member ownership: %v", err)
	}
	control.copyErr = nil
	if err := monitorHandle(t, t.Context(), cluster, "b").Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cluster.members.roster.monitor("b") != nil || control.removals != 1 || daemon.terminations != 2 || control.copies != 2 || strings.Count(string(cluster.bootstrap.config), "[v2:") != 2 {
		t.Fatal("copy retry repeated native mutation or failed to publish the current map")
	}
}

func TestMonitorRemovalExpiredContextDoesNotMutate(t *testing.T) {
	for _, scenario := range []string{"zero startup timeout", "canceled parent"} {
		t.Run(scenario, func(t *testing.T) {
			control := &monitorLifecycleControl{members: []string{"a", "b", "c"}, quorum: []string{"a", "b", "c"}}
			cluster := monitorLifecycleFixture(control)
			cluster.members.roster.addMonitor("b", &MonitorContainer{DaemonName: "b"})
			ctx := t.Context()
			if scenario == "zero startup timeout" {
				cluster.settings.startupTimeout = 0
			} else {
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = canceled
			}
			if err := monitorHandle(t, ctx, cluster, "b").Remove(ctx); err == nil || len(control.calls) != 0 || control.removals != 0 || control.copies != 0 || cluster.members.roster.monitor("b") == nil {
				t.Fatal("expired operation changed membership, ownership or config")
			}
		})
	}
}

func TestAddMonitorRejectsForeignMembershipBeforeCreatingResources(t *testing.T) {
	control := &monitorLifecycleControl{members: []string{"a", "external"}, quorum: []string{"a", "external"}}
	cluster := monitorLifecycleFixture(control)
	mon, err := cluster.AddMonitor(t.Context(), "external")
	if err == nil || mon != nil || cluster.members.roster.monitor("external") != nil || cluster.controlPlane.handle != nil {
		t.Fatal("existing native member was adopted or caused control-plane creation")
	}
	if !slices.Equal(control.calls, []string{"quorum_status --format json"}) {
		t.Fatalf("existing member preflight read keys or created resources: %v", control.calls)
	}
}

func TestMonitorRemovalRetriesBlockedPreflightReadWithinOriginalBudget(t *testing.T) {
	control := &monitorLifecycleControl{members: []string{"a", "b", "c", "replacement"}, quorum: []string{"a", "b", "c", "replacement"}}
	cluster := monitorLifecycleFixture(control)
	cluster.settings.startupTimeout = 7 * time.Second
	daemon := &monitorLifecycleDaemon{}
	cluster.members.roster.addMonitor("b", &MonitorContainer{Container: daemon, DaemonName: "b"})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	started := time.Now()
	control.quorumHook = func(attempt context.Context, count int) error {
		if count != 1 {
			return nil
		}
		deadline, ok := attempt.Deadline()
		if !ok || deadline.After(started.Add(monitorQuorumProcessTimeout+supervised.ExecCushion+100*time.Millisecond)) {
			t.Fatal("preflight used the entire operation budget for one native read")
		}
		<-attempt.Done()
		if ctx.Err() != nil {
			t.Fatal("one blocked read consumed the caller's operation budget")
		}
		return attempt.Err()
	}
	if err := monitorHandle(t, ctx, cluster, "b").Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if control.quorumReads != 3 || control.removals != 1 || control.copies != 1 || daemon.terminations != 1 || daemon.starts != 0 || cluster.members.roster.monitor("b") != nil || time.Since(started) >= cluster.settings.startupTimeout {
		t.Fatalf("safe read retry repeated mutation, restarted a daemon or exceeded budget: reads=%d removes=%d copies=%d terminations=%d starts=%d elapsed=%s", control.quorumReads, control.removals, control.copies, daemon.terminations, daemon.starts, time.Since(started))
	}
	if strings.Count(string(cluster.bootstrap.config), "[v2:") != 3 {
		t.Fatal("successful retry did not publish the exact surviving native map")
	}
}

func TestMonitorRemovalSustainedPreflightTimeoutHasNoEffects(t *testing.T) {
	control := &monitorLifecycleControl{members: []string{"a", "b", "c"}, quorum: []string{"a", "b", "c"}}
	cluster := monitorLifecycleFixture(control)
	cluster.settings.startupTimeout = 40 * time.Millisecond
	daemon := &monitorLifecycleDaemon{}
	owned := &MonitorContainer{Container: daemon, DaemonName: "b"}
	cluster.members.roster.addMonitor("b", owned)
	before := bytes.Clone(cluster.bootstrap.config)
	control.quorumHook = func(attempt context.Context, _ int) error {
		<-attempt.Done()
		return attempt.Err()
	}
	err := monitorHandle(t, t.Context(), cluster, "b").Remove(t.Context())
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "membership before removal") || cluster.members.roster.monitor("b") != owned || control.removals != 0 || control.copies != 0 || daemon.terminations != 0 || daemon.starts != 0 || !bytes.Equal(before, cluster.bootstrap.config) {
		t.Fatalf("blocked preflight lost its deadline or changed owned state: %v", err)
	}
}

func TestMonitorRemovalUncertainMutationIsNotResent(t *testing.T) {
	control := &monitorLifecycleControl{members: []string{"a", "b", "c"}, quorum: []string{"a", "b", "c"}, removalErr: context.DeadlineExceeded}
	cluster := monitorLifecycleFixture(control)
	daemon := &monitorLifecycleDaemon{}
	owned := &MonitorContainer{Container: daemon, DaemonName: "b"}
	cluster.members.roster.addMonitor("b", owned)
	before := bytes.Clone(cluster.bootstrap.config)
	err := monitorHandle(t, t.Context(), cluster, "b").Remove(t.Context())
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "native membership") || control.removals != 1 || daemon.terminations != 0 || control.copies != 0 || cluster.members.roster.monitor("b") != owned || !bytes.Equal(before, cluster.bootstrap.config) {
		t.Fatalf("uncertain membership reply was retried or published cleanup: %v", err)
	}
	// The server committed, but the first client received no successful reply.
	// Only an explicit fresh call may observe absence and complete owned cleanup.
	control.removalErr = nil
	if err := monitorHandle(t, t.Context(), cluster, "b").Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	if control.removals != 1 || daemon.terminations != 1 || daemon.starts != 0 || control.copies != 1 || cluster.members.roster.monitor("b") != nil || slices.Contains(control.members, "b") {
		t.Fatal("explicit retry resent the committed mutation or lost cleanup ownership")
	}
}

func TestMonitorRemovalObservesCommitWhenReplyIsLost(t *testing.T) {
	control := &monitorLifecycleControl{members: []string{"a", "b", "c"}, quorum: []string{"a", "b", "c"}, removalReplyLost: true}
	cluster := monitorLifecycleFixture(control)
	cluster.settings.startupTimeout = time.Minute
	daemon := &monitorLifecycleDaemon{}
	cluster.members.roster.addMonitor("b", &MonitorContainer{Container: daemon, DaemonName: "b"})
	started := time.Now()
	if err := monitorHandle(t, t.Context(), cluster, "b").Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed > 10*time.Second {
		t.Fatalf("removal waited %s for a reply that never comes", elapsed)
	}
	if control.removals != 1 || daemon.terminations != 1 || control.copies != 1 || cluster.members.roster.monitor("b") != nil {
		t.Fatal("observed commit resent the removal or lost cleanup")
	}
}

// While the removal command is pending, only a membership read that lists
// other members and not the removed one counts as its commit. A failed read
// and a complete but empty map observe nothing, so the wait keeps the command
// and the cleanup that follows a commit does not start.
func TestMonitorRemovalPendingCommandNeedsObservedAbsence(t *testing.T) {
	for name, read := range map[string]monitorLifecycleRead{
		"failed read":        {timeout: true},
		"complete empty map": {members: []string{}, quorum: []string{}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				// The deadline leaves room for exactly two observation ticks.
				control := &monitorLifecycleControl{members: []string{"a", "b", "c"}, quorum: []string{"a", "b", "c"},
					removalPending: true, afterRemoval: []monitorLifecycleRead{read, read}}
				cluster := monitorLifecycleFixture(control)
				cluster.settings.startupTimeout = 2*monitorRemovalObserveInterval + monitorRemovalObserveInterval/2
				daemon := &monitorLifecycleDaemon{}
				owned := &MonitorContainer{Container: daemon, DaemonName: "b"}
				cluster.members.roster.addMonitor("b", owned)
				before := bytes.Clone(cluster.bootstrap.config)
				err := monitorHandle(t, t.Context(), cluster, "b").Remove(t.Context())
				if len(control.afterRemoval) != 0 {
					t.Fatalf("the pending removal was not observed twice: %d scripted reads left, %v", len(control.afterRemoval), err)
				}
				if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "native membership") {
					t.Fatalf("an unavailable or empty membership read settled the pending removal: %v", err)
				}
				if control.removals != 1 || daemon.terminations != 0 || control.copies != 0 || cluster.members.roster.monitor("b") != owned ||
					!slices.Contains(control.members, "b") || !bytes.Equal(before, cluster.bootstrap.config) {
					t.Fatalf("missing evidence authorized cleanup or a resend: removals=%d terminations=%d copies=%d", control.removals, daemon.terminations, control.copies)
				}
			})
		})
	}
}

func TestMonitorRemovalEmptyPreflightMapRetainsOwnedState(t *testing.T) {
	control := &monitorLifecycleControl{members: []string{}, quorum: []string{}}
	cluster := monitorLifecycleFixture(control)
	cluster.settings.startupTimeout = 40 * time.Millisecond
	daemon := &monitorLifecycleDaemon{}
	owned := &MonitorContainer{Container: daemon, DaemonName: "b"}
	cluster.members.roster.addMonitor("b", owned)
	before := bytes.Clone(cluster.bootstrap.config)
	err := monitorHandle(t, t.Context(), cluster, "b").Remove(t.Context())
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "membership map is empty") || cluster.members.roster.monitor("b") != owned || control.removals != 0 || control.copies != 0 || daemon.terminations != 0 || daemon.starts != 0 || !bytes.Equal(before, cluster.bootstrap.config) {
		t.Fatalf("empty membership was treated as authoritative absence and changed owned state: %v", err)
	}
}

func monitorLifecycleFixture(control *monitorLifecycleControl) *Container {
	control.config = []byte("[global]\nmon host = old\nfsid = " + clientMonitorFSID + "\n")
	return &Container{Container: control,
		settings: options{startupTimeout: time.Second}, bootstrap: bootstrapRecord{config: bytes.Clone(control.config), keyring: []byte("owned-admin-keyring")},
		// The kill is recorded in the CLI call order, so a test sees whether
		// it came before the membership removal.
		monitorKiller: func(_ context.Context, ctr testcontainers.Container) error {
			control.mu.Lock()
			defer control.mu.Unlock()
			control.calls = append(control.calls, "kill "+ctr.GetContainerID())
			if daemon, ok := ctr.(*monitorLifecycleDaemon); ok {
				daemon.kills++
				return daemon.killErr
			}
			return nil
		}}
}

type monitorLifecycleDaemon struct {
	testcontainers.Container
	terminateErr error
	terminations int
	starts       int
	killErr      error
	kills        int
}

func (daemon *monitorLifecycleDaemon) Terminate(context.Context, ...testcontainers.TerminateOption) error {
	daemon.terminations++
	return daemon.terminateErr
}

func (daemon *monitorLifecycleDaemon) GetContainerID() string { return "removed-monitor" }

func (daemon *monitorLifecycleDaemon) Start(context.Context) error {
	daemon.starts++
	return errors.New("intentionally stopped daemon must not restart")
}

type monitorLifecycleControl struct {
	testcontainers.Container
	mu                     sync.Mutex
	members, quorum, calls []string
	removals, copies       int
	afterRemoval           []monitorLifecycleRead
	copyErr                error
	config                 []byte
	quorumReads            int
	quorumHook             func(context.Context, int) error
	removalErr             error
	// removalReplyLost commits a removal but never answers it, like a
	// survivor that dropped the CLI's session when its rank changed.
	removalReplyLost bool
	// removalPending accepts a removal, counts it and neither commits nor
	// answers it, like a command that still waits for its monitors.
	removalPending bool
}

type monitorLifecycleRead struct {
	timeout bool
	// block waits for the context to end once the scripted read starts.
	block           bool
	members, quorum []string
}

// errMonitorLifecycleBlock asks Exec to wait for the context outside the lock.
var errMonitorLifecycleBlock = errors.New("block until the context ends")

func (control *monitorLifecycleControl) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	control.mu.Lock()
	code, reader, err := control.exec(ctx, args)
	lost := err == nil && control.removalReplyLost && strings.Contains(strings.Join(args, " "), " mon remove ")
	control.mu.Unlock()
	if lost || errors.Is(err, errMonitorLifecycleBlock) {
		<-ctx.Done()
		return 0, nil, ctx.Err()
	}
	return code, reader, err
}

func (control *monitorLifecycleControl) exec(ctx context.Context, args []string) (int, io.Reader, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	call := strings.Join(monitorQuorumTestModuleArgs(args), " ")
	control.calls = append(control.calls, call)
	var output []byte
	exitCode := 0
	switch {
	case call == "quorum_status --format json":
		control.quorumReads++
		if control.quorumHook != nil {
			if err := control.quorumHook(ctx, control.quorumReads); err != nil {
				return 0, nil, err
			}
		}
		nativeMembers, nativeQuorum := control.members, control.quorum
		if control.removals != 0 && len(control.afterRemoval) != 0 {
			read := control.afterRemoval[0]
			control.afterRemoval = control.afterRemoval[1:]
			if read.timeout {
				output, exitCode = []byte("timed out"), 1
				break
			}
			if read.block {
				return 0, nil, errMonitorLifecycleBlock
			}
			if read.members != nil {
				nativeMembers = read.members
			}
			if read.quorum != nil {
				nativeQuorum = read.quorum
			}
		}
		members := make([]map[string]any, 0, len(nativeMembers))
		for _, name := range nativeMembers {
			members = append(members, map[string]any{"name": name, "public_addrs": map[string]any{"addrvec": []map[string]string{{"type": "v2", "addr": monitorLifecycleAddress(name) + "/0"}}}})
		}
		output, _ = json.Marshal(map[string]any{"quorum_names": nativeQuorum, "monmap": map[string]any{"fsid": clientMonitorFSID, "mons": members}})
	case strings.HasPrefix(call, "-m ") && strings.Contains(call, " mon remove "):
		hosts, name, _ := strings.Cut(strings.TrimPrefix(call, "-m "), " mon remove ")
		// The removal must be sent only to surviving members.
		if hosts == "" || strings.Contains(hosts, monitorLifecycleAddress(name)) {
			return 0, nil, errors.New("monitor removal was not limited to survivors: " + call)
		}
		if control.removalPending {
			control.removals++
			return 0, nil, errMonitorLifecycleBlock
		}
		control.members = slices.DeleteFunc(control.members, func(member string) bool { return member == name })
		control.quorum = slices.DeleteFunc(control.quorum, func(member string) bool { return member == name })
		control.removals++
		if control.removalErr != nil {
			return 0, nil, control.removalErr
		}
	default:
		return 0, nil, errors.New("unexpected monitor CLI call: " + call)
	}
	return monitorQuorumTestReader(args, exitCode, output)
}

func (control *monitorLifecycleControl) GetContainerID() string { return "control" }

// Each fixture member has its own address so survivor selection is visible.
func monitorLifecycleAddress(name string) string {
	return "127.0.0.1:" + strconv.Itoa(3300+int(name[0]))
}

func (control *monitorLifecycleControl) CopyFileFromContainer(context.Context, string) (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(control.config)), nil
}

func (control *monitorLifecycleControl) CopyToContainer(_ context.Context, data []byte, _ string, _ int64) error {
	control.copies++
	if control.copyErr == nil {
		control.config = bytes.Clone(data)
	}
	return control.copyErr
}

// A replaced MON a lives in the roster (replaceMonitor). Removing it must drop
// that entry: the removed a is no longer listed and its handle is stale.
func TestMonitorRemovalOfAReplacedFirstMonitorDropsItsRosterEntry(t *testing.T) {
	control := &monitorLifecycleControl{members: []string{"a", "b", "c"}, quorum: []string{"a", "b", "c"}}
	cluster := monitorLifecycleFixture(control)
	cluster.members.monitorTerminated = true
	replaced := &MonitorContainer{Container: &monitorLifecycleDaemon{}, DaemonName: "a", owner: cluster}
	cluster.members.roster.addMonitor("a", replaced)
	if err := replaced.Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cluster.members.roster.monitor("a") != nil || slices.Contains(control.members, "a") {
		t.Fatal("the removed replacement of a is still owned or a member")
	}
	for _, mon := range cluster.monitorTopology().monitorsLocked() {
		if mon.DaemonName == "a" {
			t.Fatal("the removed a is still listed")
		}
	}
	if err := replaced.Remove(t.Context()); err == nil {
		t.Fatal("the stale handle of the removed a was accepted")
	}
}

// A permanently removed MON's store is retired with it, so the name can be
// added again with a new store. The record's release, and that a failed one
// keeps it for a retry, are tested in package monstore.
func TestMonitorRemovalRetiresTheStoreOfTheRemovedMonitor(t *testing.T) {
	control := &monitorLifecycleControl{members: []string{"a", "b", "c"}, quorum: []string{"a", "b", "c"}}
	cluster := monitorLifecycleFixture(control)
	// A planned record settles without Docker.
	record, err := cluster.monStores.Begin("b")
	if err != nil {
		t.Fatal(err)
	}
	b := &MonitorContainer{Container: &monitorLifecycleDaemon{}, DaemonName: "b", owner: cluster}
	cluster.members.roster.addMonitor("b", b)
	if err := b.Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cluster.members.roster.monitor("b") != nil || cluster.monStores.Store("b") != nil {
		t.Fatalf("store kept after removal: roster %v store %v", cluster.members.roster.monitor("b"), cluster.monStores.Store("b"))
	}
	again, err := cluster.monStores.Begin("b")
	if err != nil || again == record {
		t.Fatalf("a re-added b must get a new store: %v", err)
	}
}

func TestMonitorRemovalRetriesSkipOtherDeletedMonitors(t *testing.T) {
	control := &monitorLifecycleControl{members: []string{"a", "b", "c", "d", "e"}, quorum: []string{"a", "b", "c", "d", "e"}, copyErr: errors.New("copy unavailable")}
	c := monitorLifecycleFixture(control)
	for _, name := range []string{"b", "c"} {
		c.members.roster.addMonitor(name, &MonitorContainer{Container: &monitorLifecycleDaemon{}, DaemonName: name})
		if err := monitorHandle(t, t.Context(), c, name).Remove(t.Context()); !errors.Is(err, control.copyErr) {
			t.Fatal(err)
		}
	}
	control.copyErr = nil
	for _, name := range []string{"b", "c"} {
		if err := monitorHandle(t, t.Context(), c, name).Remove(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if control.removals != 2 || len(c.members.removedMonitors) != 0 {
		t.Fatal("replayed or unfinished removal")
	}
}

// A MON that a failed Remove took out of the monmap cannot keep its
// membership, so Detach and Replace refuse it and leave the retry of Remove
// usable.
func TestMonitorPartlyRemovedRefusesDetachAndReplace(t *testing.T) {
	failed := errors.New("synthetic failure after mon remove")
	for name, fail := range map[string]func(*monitorLifecycleControl, *monitorLifecycleDaemon, error){
		"container deletion":    func(_ *monitorLifecycleControl, d *monitorLifecycleDaemon, err error) { d.terminateErr = err },
		"configuration refresh": func(c *monitorLifecycleControl, _ *monitorLifecycleDaemon, err error) { c.copyErr = err },
	} {
		t.Run(name, func(t *testing.T) {
			control := &monitorLifecycleControl{members: []string{"a", "b", "c"}, quorum: []string{"a", "b", "c"}}
			c := monitorLifecycleFixture(control)
			c.settings.monitorVolume = true
			daemon := &monitorLifecycleDaemon{}
			b := &MonitorContainer{Container: daemon, DaemonName: "b", owner: c}
			fail(control, daemon, failed)
			c.members.roster.addMonitor("b", b)
			store, err := c.monStores.Begin("b")
			if err != nil {
				t.Fatal(err)
			}
			attachment := &monstore.Attachment{ID: b.GetContainerID()}
			store.Phase, store.Endpoint, store.Attachment = monstore.Bound, &monstore.Endpoint{}, attachment
			if err := b.Remove(t.Context()); !errors.Is(err, failed) || slices.Contains(control.members, "b") {
				t.Fatal(err)
			}
			calls, copies := len(control.calls), control.copies
			detached, detachErr := b.Detach(t.Context())
			replaced, replaceErr := b.Replace(t.Context())
			if detached != nil || replaced != nil {
				t.Fatalf("a partly removed monitor was detached (%v) or replaced (%v)", detached, replaced)
			}
			for _, err := range []error{detachErr, replaceErr} {
				if !errors.Is(err, ErrInvalidRequest) || !strings.Contains(err.Error(), "retry MonitorContainer.Remove") {
					t.Fatalf("refusal = %v, want ErrInvalidRequest that names the retry", err)
				}
			}
			if len(control.calls) != calls || control.copies != copies || store.Attachment != attachment || c.members.roster.monitor("b") != b || c.monitorTopology().detachedMonitor("b") != nil {
				t.Fatal("a refused call changed the monitor")
			}
			// A planned record settles without Docker; the release of a bound store is
			// tested in package monstore.
			store.Phase, store.Endpoint, store.Attachment = monstore.Planned, nil, nil
			control.copyErr, daemon.terminateErr = nil, nil
			if err := b.Remove(t.Context()); err != nil {
				t.Fatal(err)
			}
			// The first native read of AddMonitor comes after its check of the name.
			admitted := errors.New("name admitted")
			control.quorumHook = func(context.Context, int) error { return admitted }
			if _, err := c.AddMonitor(t.Context(), "b"); !errors.Is(err, admitted) {
				t.Fatalf("AddMonitor of the removed name = %v", err)
			}
			if again, err := c.monStores.Begin("b"); err != nil || again == store {
				t.Fatalf("a re-added b must get a new store: %v", err)
			}
		})
	}
}
