package ceph

import (
	"bytes"
	"context"
	"encoding/binary"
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
		{"stale monmap", monitorLifecycleRead{epoch: 3, members: []string{"a", "b", "c", "replacement"}}},
		{"stale quorum", monitorLifecycleRead{quorum: []string{"a", "b", "c", "replacement"}}},
		{"minority quorum", monitorLifecycleRead{quorum: []string{"b"}}},
		{"empty monmap", monitorLifecycleRead{members: []string{}}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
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
				if reads != 4 { // preflight, survivor election, incomplete view, converged view
					t.Fatalf("native membership did not converge before publishing: %v", control.calls)
				}
			})
		})
	}
}

func TestMonitorRemovalReadDeadlineRetainsOwnershipForRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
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
	})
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
	synctest.Test(t, func(t *testing.T) {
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
		if control.quorumReads != 4 || control.removals != 1 || control.copies != 1 || daemon.terminations != 1 || daemon.starts != 0 || cluster.members.roster.monitor("b") != nil || time.Since(started) >= cluster.settings.startupTimeout {
			t.Fatalf("safe read retry repeated mutation, restarted a daemon or exceeded budget: reads=%d removes=%d copies=%d terminations=%d starts=%d elapsed=%s", control.quorumReads, control.removals, control.copies, daemon.terminations, daemon.starts, time.Since(started))
		}
		if strings.Count(string(cluster.bootstrap.config), "[v2:") != 3 {
			t.Fatal("successful retry did not publish the exact surviving native map")
		}
	})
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
		"old absence":        {epoch: 2, members: []string{"a", "c"}, quorum: []string{"a", "c"}},
		"minority":           {epoch: 4, members: []string{"a", "c"}, quorum: []string{"a"}},
		"complete empty map": {members: []string{}, quorum: []string{}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				// The deadline leaves room for exactly two observation ticks.
				control := &monitorLifecycleControl{members: []string{"a", "b", "c"}, quorum: []string{"a", "b", "c"},
					epoch: 3, removalPending: true, afterRemoval: []monitorLifecycleRead{read, read}}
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
	if control.epoch == 0 {
		control.epoch = 3
	}
	control.config = []byte("[global]\nmon host = old\nfsid = " + clientMonitorFSID + "\n")
	var c *Container
	c = &Container{Container: control,
		settings: options{startupTimeout: time.Second}, bootstrap: bootstrapRecord{config: bytes.Clone(control.config), keyring: []byte("owned-admin-keyring")},
		// The kill is recorded in the CLI call order, so a test sees whether
		// it came before the membership removal.
		monitorKiller: func(_ context.Context, ctr testcontainers.Container) error {
			control.mu.Lock()
			defer control.mu.Unlock()
			control.calls = append(control.calls, "kill "+ctr.GetContainerID())
			if daemon, ok := ctr.(*monitorLifecycleDaemon); ok {
				daemon.kills++
				if daemon.killErr != nil {
					return daemon.killErr
				}
			}
			if !control.holdElection {
				for _, m := range c.monitorTopology().monitorsLocked() {
					if m.Container == ctr {
						control.quorum = slices.DeleteFunc(control.quorum, func(name string) bool { return name == m.DaemonName })
					}
				}
			}
			return nil
		}}
	return c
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
	dropCopy               bool
	config                 []byte
	quorumReads            int
	localStatus            func(socket string) (string, error)
	quorumHook             func(context.Context, int) error
	removalErr             error
	removalReply           string
	epoch                  uint64
	// removalReplyLost commits a removal but never answers it, like a
	// survivor that dropped the CLI's session when its rank changed.
	removalReplyLost bool
	// removalPending accepts a removal, counts it and neither commits nor
	// answers it, like a command that still waits for its monitors.
	removalPending bool
	holdElection   bool
}

type monitorLifecycleRead struct {
	epoch   uint64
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
	if len(args) == 10 && args[2] == supervised.Script && args[9] == "mon_status" {
		// A local peer can still report the old map during an election.
		reply := `{"name":"a","rank":0,"state":"leader","election_epoch":12,"quorum":[0,2],"monmap":{"fsid":"` + clientMonitorFSID + `","epoch":3,"mons":[{"name":"a","rank":0},{"name":"b","rank":1},{"name":"c","rank":2}]}}`
		if control.localStatus != nil {
			var err error
			reply, err = control.localStatus(args[8])
			if err != nil {
				return 0, nil, err
			}
		}
		return 0, bytes.NewReader(monitorQuorumTestResult([]byte(reply), nil, 0, false, false)), nil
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
		epoch := control.epoch
		if control.removals != 0 && len(control.afterRemoval) != 0 {
			read := control.afterRemoval[0]
			control.afterRemoval = control.afterRemoval[1:]
			if read.epoch != 0 {
				epoch = read.epoch
			}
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
		output, _ = json.Marshal(map[string]any{"quorum_names": nativeQuorum, "monmap": map[string]any{"fsid": clientMonitorFSID, "mons": members, "epoch": epoch}})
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
		control.epoch++
		control.members = slices.DeleteFunc(control.members, func(member string) bool { return member == name })
		control.quorum = slices.DeleteFunc(control.quorum, func(member string) bool { return member == name })
		control.removals++
		if control.removalErr != nil {
			return 0, nil, control.removalErr
		}
		if control.removalReply != "" {
			// The CLI prints the monitor's success message on stderr.
			header := []byte{2, 0, 0, 0}
			header = binary.BigEndian.AppendUint32(header, uint32(len(control.removalReply)))
			return 0, bytes.NewReader(append(header, control.removalReply...)), nil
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
	if control.copyErr == nil && !control.dropCopy {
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

// A map from before the target joined also omits it. Neither a successful
// reply nor that stale absence allows publishing its addresses or retiring
// the store. A retry that still sees only an old absence must wait for a newer map
// without sending a removal against an unlisted name.
func TestMonitorRemovalRejectsOldAbsenceAcrossRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		control := &monitorLifecycleControl{members: []string{"a", "b", "c"}, quorum: []string{"a", "b", "c"}, epoch: 3}
		c := monitorLifecycleFixture(control)
		c.settings.startupTimeout = 750 * time.Millisecond
		mon := &MonitorContainer{Container: &monitorLifecycleDaemon{}, DaemonName: "b", owner: c}
		c.members.roster.addMonitor("b", mon)
		store, err := c.monStores.Begin("b")
		if err != nil {
			t.Fatal(err)
		}
		before := bytes.Clone(c.bootstrap.config)
		for _, epoch := range []uint64{2, 3} {
			read := monitorLifecycleRead{epoch: epoch, members: []string{"a"}, quorum: []string{"a"}}
			control.afterRemoval = []monitorLifecycleRead{read, read, read}
			err := mon.Remove(t.Context())
			if !errors.Is(err, context.DeadlineExceeded) || control.removals != 1 || control.copies != 0 || c.monStores.Store("b") != store || c.members.roster.monitor("b") != mon || !bytes.Equal(before, c.bootstrap.config) {
				t.Fatalf("epoch %d allowed stale cleanup or replay: err=%v removals=%d copies=%d", epoch, err, control.removals, control.copies)
			}
		}
		control.afterRemoval = nil
		if err := mon.Remove(t.Context()); err != nil {
			t.Fatal(err)
		}
		if control.removals != 1 || c.monStores.Store("b") != nil || !bytes.Equal(control.config, c.bootstrap.config) || strings.Count(string(control.config), "[v2:") != 2 {
			t.Fatal("retry did not publish both survivors and retire the store")
		}
	})
}

func TestMonitorRemovalReportsConflictingMembership(t *testing.T) {
	for _, lost := range []bool{false, true} {
		route := "CLI"
		if lost {
			route = "membership"
		}
		t.Run(route, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				control := &monitorLifecycleControl{members: []string{"a", "b", "c"}, quorum: []string{"a", "b", "c"}, epoch: 3, removalReplyLost: lost, removalReply: "removing mon.b"}
				c := monitorLifecycleFixture(control)
				c.settings.startupTimeout = 1250 * time.Millisecond
				mon := &MonitorContainer{Container: &monitorLifecycleDaemon{}, DaemonName: "b", owner: c}
				c.members.roster.addMonitor("b", mon)
				store, err := c.monStores.Begin("b")
				if err != nil {
					t.Fatal(err)
				}
				present := monitorLifecycleRead{epoch: 3, members: []string{"a", "b", "c"}, quorum: []string{"a", "c"}}
				want := []string{"via " + route, "mon.a epoch=3 members=[a b c] quorum=[a c]"}
				if lost {
					present.epoch = 5
					control.afterRemoval = []monitorLifecycleRead{{epoch: 4}}
					want = append(want, "epoch=4", "epoch=5")
				} else {
					want = append(want, control.removalReply)
				}
				control.afterRemoval = append(control.afterRemoval, present, present, present)
				err = mon.Remove(t.Context())
				if !errors.Is(err, context.DeadlineExceeded) || c.monStores.Store("b") != store || control.copies != 0 || control.removals != 1 {
					t.Fatalf("conflicting removal: %v", err)
				}
				for _, part := range want {
					if !strings.Contains(err.Error(), part) {
						t.Errorf("missing %q in %v", part, err)
					}
				}
				// After observed absence a newer member with the same name
				// must survive a retry. An acknowledgement alone can be lost.
				wantCommands := 1
				if lost {
					control.afterRemoval = []monitorLifecycleRead{present}
					control.epoch = 6
				} else {
					// The election discarded the acknowledged proposal.
					control.afterRemoval = nil
					control.members = present.members
					control.epoch = present.epoch
					control.removalReply = ""
					control.quorum = []string{"a"}
					if err := mon.Remove(t.Context()); !errors.Is(err, ErrInvalidRequest) || control.removals != 1 {
						t.Errorf("unsafe retry: %v removals=%d", err, control.removals)
					}
					control.quorum = []string{"a", "b", "c"}
					control.holdElection = true
					if err := mon.Remove(t.Context()); !errors.Is(err, context.DeadlineExceeded) || control.removals != 1 || c.monStores.Store("b") != store {
						t.Fatalf("retry raced election: %v removals=%d", err, control.removals)
					}
					control.quorum = present.quorum
					wantCommands = 2
				}
				if err := mon.Remove(t.Context()); err != nil || control.removals != wantCommands || c.monStores.Store("b") != nil || control.copies != 1 {
					t.Fatalf("retry: %v removals=%d copies=%d", err, control.removals, control.copies)
				}
			})
		})
	}
}

func TestMonitorRemovalChecksControlBeforeRetiringStore(t *testing.T) {
	control := &monitorLifecycleControl{members: []string{"a", "b", "c"}, quorum: []string{"a", "b", "c"}, dropCopy: true}
	c := monitorLifecycleFixture(control)
	mon := &MonitorContainer{Container: &monitorLifecycleDaemon{}, DaemonName: "b", owner: c}
	c.members.roster.addMonitor("b", mon)
	store, err := c.monStores.Begin("b")
	if err != nil {
		t.Fatal(err)
	}
	before := bytes.Clone(c.bootstrap.config)
	if err := mon.Remove(t.Context()); err == nil || !strings.Contains(err.Error(), "control") || c.monStores.Store("b") != store || !bytes.Equal(before, c.bootstrap.config) {
		t.Fatalf("an acknowledged copy left old addresses in control: %v", err)
	}
	control.dropCopy = false
	if err := mon.Remove(t.Context()); err != nil || control.removals != 1 || c.monStores.Store("b") != nil || !bytes.Equal(control.config, c.bootstrap.config) || bytes.Equal(before, control.config) {
		t.Fatalf("control retry: %v", err)
	}
}

// The old quorum may still include the killed MON until a lease expires.
// A command acknowledged in that quorum can lose its proposal at election.
func TestMonitorRemovalWaitsForSurvivorElectionBeforeDispatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		control := &monitorLifecycleControl{members: []string{"a", "b", "c"}, quorum: []string{"a", "b", "c"}, holdElection: true}
		c := monitorLifecycleFixture(control)
		daemon := &monitorLifecycleDaemon{}
		b := &MonitorContainer{Container: daemon, DaemonName: "b", owner: c}
		c.members.roster.addMonitor("b", b)
		store, err := c.monStores.Begin("b")
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Remove(t.Context()); !errors.Is(err, context.DeadlineExceeded) || control.removals != 0 || daemon.kills != 1 || daemon.terminations != 0 || c.monStores.Store("b") != store || control.copies != 0 {
			t.Fatalf("removal raced the old quorum: %v removals=%d", err, control.removals)
		}
		control.quorum = []string{"a", "c"}
		if err := b.Remove(t.Context()); err != nil || control.removals != 1 || c.monStores.Store("b") != nil {
			t.Fatalf("retry after election: %v", err)
		}
	})
}

// Survivors can still name the old generation throughout the restart. Exercise
// the completion step of both operations after they publish the new handle.
func TestMonitorRejoinRequiresTheNewGeneration(t *testing.T) {
	for _, tc := range []struct {
		name, failure, joined string
	}{
		{"Reopen", "did not rejoin quorum", "peon"},
		{"Replace", "did not rejoin the quorum", "leader"},
	} {
		for _, scenario := range []string{"joined", "still probing", "absent locally", "absent from cluster"} {
			t.Run(tc.name+"/"+scenario, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					control := &monitorLifecycleControl{members: []string{"a", "b", "c"}, quorum: []string{"a", "b", "c"}}
					c := monitorLifecycleFixture(control)
					c.controlPlane.handle = control
					next := &MonitorContainer{DaemonName: "b", owner: c, Container: control}
					c.members.roster.addMonitor("b", next)
					if scenario == "absent from cluster" {
						control.quorum = []string{"a", "c"}
					}
					states := []string{"probing", "electing", tc.joined}
					socketReady := false
					joined := false
					control.localStatus = func(socket string) (string, error) {
						if socket != adminSocketPath("mon.b") {
							t.Fatalf("wrong socket %q", socket)
						}
						if !socketReady {
							socketReady = true
							return "", errors.New("admin socket unavailable")
						}
						state := states[0]
						if len(states) > 1 && scenario != "still probing" {
							states = states[1:]
						}
						quorum := "[0,1,2]"
						if scenario == "absent locally" || state == "probing" {
							quorum = "[0,2]"
						}
						joined = state == tc.joined && quorum == "[0,1,2]"
						return `{"name":"b","rank":1,"state":"` + state + `","election_epoch":14,"quorum":` + quorum + `,"monmap":{"fsid":"` + clientMonitorFSID + `","epoch":3,"mons":[{"name":"a","rank":0},{"name":"b","rank":1},{"name":"c","rank":2}]}}`, nil
					}
					ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
					defer cancel()
					got, err := c.monitorTopology().finishMonitorRejoin(ctx, next, tc.failure)
					if got != next || c.members.roster.monitor("b") != next {
						t.Fatal("lost the new handle")
					}
					if scenario == "joined" {
						if err != nil || !joined || control.copies == 0 {
							t.Fatalf("rejoin returned with local state %s, joined=%t, err=%v", states[0], joined, err)
						}
					} else if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), tc.failure) || control.copies != 0 {
						t.Fatalf("unconfirmed rejoin refreshed %d configurations, err=%v", control.copies, err)
					}
				})
			})
		}
	}
}
