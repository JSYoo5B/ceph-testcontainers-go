package ceph

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/containerd/errdefs"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

const osdLifecycleUUID = "36cb0de3-1526-4d8a-8e0b-519610e0b2db"
const osdLifecycleOtherUUID = "32d13cb4-0e57-41bd-83d1-3f0933eb3331"
const osdLifecycleForeignUUID = "41174ab4-654f-47e3-a7b2-c826b634f7bc"

func TestOSDRemovalDrainsExactIdentityAndCleansOwnedContainer(t *testing.T) {
	cluster, control, daemon := newOSDLifecycleFixture()
	if err := osdHandle(t, t.Context(), cluster, 3).Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cluster.fleet.osdHandles.get(3) != nil || cluster.fleet.osdHandles.get(4) == nil || control.native[4].UUID != osdLifecycleOtherUUID || daemon.stops != 1 || daemon.terminations != 1 {
		t.Fatal("removal lost a neighbor, retained ownership or skipped daemon cleanup")
	}
	want := []string{"osd crush reweight osd.3 0", "osd out 3", "osd safe-to-destroy 3", "osd purge 3 --yes-i-really-mean-it"}
	if !slices.Equal(control.actions, want) {
		t.Fatalf("unexpected removal actions: %v", control.actions)
	}
	// Reweight, out, drain, stop, down and purge must each use a fresh map;
	// a single preflight identity snapshot cannot guard the later phases.
	if control.dumps < 7 {
		t.Fatalf("removal reused an early identity snapshot: %d reads", control.dumps)
	}
}

func TestOSDRemovalWithoutCRUSHEntry(t *testing.T) {
	for _, errno := range []string{"ENOENT", "EPERM"} {
		cluster, control, _ := newOSDLifecycleFixture()
		control.reweightErr = &NativeFailure{Program: "ceph", Errno: errno}
		err := osdHandle(t, t.Context(), cluster, 3).Remove(t.Context())
		if errno == "ENOENT" {
			if err != nil || control.purges != 1 {
				t.Fatalf("missing CRUSH entry: %v %v", control.actions, err)
			}
		} else if err == nil || len(control.actions) != 1 {
			t.Fatalf("unexpected continuation: %v %v", control.actions, err)
		}
	}
}

func TestOSDRemovalRejectsMissingMalformedAndForeignIdentity(t *testing.T) {
	for _, scenario := range []string{"missing", "foreign", "native UUID malformed", "captured UUID unavailable", "captured UUID nil", "unissued absence"} {
		t.Run(scenario, func(t *testing.T) {
			cluster, control, daemon := newOSDLifecycleFixture()
			switch scenario {
			case "missing", "unissued absence":
				delete(control.native, 3)
			case "foreign":
				state := control.native[3]
				state.UUID = osdLifecycleForeignUUID
				control.native[3] = state
			case "native UUID malformed":
				state := control.native[3]
				state.UUID = "not-a-uuid"
				control.native[3] = state
			case "captured UUID unavailable":
				cluster.fleet.osdHandles.get(3).nativeUUID = ""
			case "captured UUID nil":
				cluster.fleet.osdHandles.get(3).nativeUUID = "urn:uuid:00000000-0000-0000-0000-000000000000"
			}
			owned := cluster.fleet.osdHandles.get(3)
			if err := osdHandle(t, t.Context(), cluster, 3).Remove(t.Context()); err == nil {
				t.Fatal("absent/malformed/replaced registration was accepted")
			}
			if len(control.actions) != 0 || daemon.stops != 0 || daemon.terminations != 0 || cluster.fleet.osdHandles.get(3) != owned || owned.purged || owned.purgeIssued {
				t.Fatal("identity rejection mutated native membership, daemon or ownership")
			}
		})
	}
}

func TestOSDRemovalRejectsMalformedNativeSnapshotBeforeMutation(t *testing.T) {
	for _, raw := range []string{
		`null`, `{}`, `{"epoch":1,"flags":"","osds":null}`,
		`{"epoch":1,"flags":"","osds":[{"osd":3,"uuid":"36cb0de3-1526-4d8a-8e0b-519610e0b2db","up":1,"in":1}]}`,
		`{"epoch":1,"flags":"","osds":[{"osd":3,"uuid":"36cb0de3-1526-4d8a-8e0b-519610e0b2db","up":2,"in":1,"weight":1}]}`,
	} {
		t.Run(raw, func(t *testing.T) {
			cluster, control, daemon := newOSDLifecycleFixture()
			control.raw = raw
			if _, err := decodeOSDPolicyDump([]byte(raw)); err == nil {
				t.Fatal("accepted malformed policy dump")
			}
			// Even a pending own purge cannot infer absence from malformed data.
			cluster.fleet.osdHandles.get(3).purgeIssued = true
			if err := osdHandle(t, t.Context(), cluster, 3).Remove(t.Context()); err == nil {
				t.Fatal("malformed OSDMap was accepted as a purge acknowledgement")
			}
			if len(control.actions) != 0 || daemon.stops != 0 || daemon.terminations != 0 || cluster.fleet.osdHandles.get(3).purged {
				t.Fatal("malformed snapshot reached native or Docker changes")
			}
		})
	}
}

func TestOSDRemovalRechecksIdentityBetweenAllRemovalPhases(t *testing.T) {
	for _, phase := range []string{"reweight", "out", "safe-to-destroy", "stop", "down read"} {
		t.Run(phase, func(t *testing.T) {
			cluster, control, daemon := newOSDLifecycleFixture()
			replace := func() {
				state := control.native[3]
				state.UUID = osdLifecycleForeignUUID
				control.native[3] = state
			}
			switch phase {
			case "stop":
				daemon.afterStop = replace
			case "down read":
				control.afterDump = func() {
					if daemon.stops != 0 {
						replace()
					}
				}
			default:
				control.afterAction = func(action string) {
					if strings.Contains(action, phase) {
						replace()
					}
				}
			}
			if err := osdHandle(t, t.Context(), cluster, 3).Remove(t.Context()); err == nil {
				t.Fatalf("replacement after %s reached successful purge", phase)
			}
			if control.purges != 0 || daemon.terminations != 0 || cluster.fleet.osdHandles.get(3) == nil || cluster.fleet.osdHandles.get(3).purgeIssued {
				t.Fatal("a later phase purged a replacement or discarded cleanup ownership")
			}
			if phase != "stop" && phase != "down read" && daemon.stops != 0 {
				t.Fatal("a daemon was stopped after its native identity changed")
			}
			if phase == "reweight" && slices.Contains(control.actions, "osd out 3") {
				t.Fatal("out was issued without rechecking UUID after reweight")
			}
		})
	}
}

func TestOSDRemovalLostPurgeReplyReconcilesFreshAbsence(t *testing.T) {
	cluster, control, daemon := newOSDLifecycleFixture()
	lost := errors.New("purge reply lost after commit")
	control.purgeErr, control.applyPurgeOnError = lost, true
	owned := cluster.fleet.osdHandles.get(3)
	if err := osdHandle(t, t.Context(), cluster, 3).Remove(t.Context()); !errors.Is(err, lost) {
		t.Fatalf("uncertain purge response lost its original error: %v", err)
	}
	if !owned.purgeIssued || owned.purged || cluster.fleet.osdHandles.get(3) != owned || daemon.terminations != 0 || control.purges != 1 {
		t.Fatal("uncertain purge discarded ownership or prematurely cleaned up")
	}
	beforeActions, beforeDumps := len(control.actions), control.dumps
	control.purgeErr = nil
	if err := osdHandle(t, t.Context(), cluster, 3).Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cluster.fleet.osdHandles.get(3) != nil || daemon.stops != 1 || daemon.terminations != 1 || control.purges != 1 || len(control.actions) != beforeActions || control.dumps != beforeDumps+1 {
		t.Fatal("lost-reply retry repeated mutation/stop or skipped fresh absence observation")
	}
}

func TestOSDRemovalPendingPurgeStillPresentCanRetryExactIdentity(t *testing.T) {
	cluster, control, daemon := newOSDLifecycleFixture()
	lost := errors.New("purge request response unavailable")
	control.purgeErr = lost
	if err := osdHandle(t, t.Context(), cluster, 3).Remove(t.Context()); !errors.Is(err, lost) {
		t.Fatal("uncertain purge error was lost", err)
	}
	if cluster.fleet.osdHandles.get(3).purged || !cluster.fleet.osdHandles.get(3).purgeIssued || control.native[3].UUID != osdLifecycleUUID || daemon.terminations != 0 {
		t.Fatal("an uncommitted purge was treated as absence")
	}
	control.purgeErr = nil
	if err := osdHandle(t, t.Context(), cluster, 3).Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	if control.purges != 2 || daemon.terminations != 1 || cluster.fleet.osdHandles.get(3) != nil {
		t.Fatal("fresh matching registration did not remain retryable")
	}
}

func TestOSDRemovalPendingPurgeRejectsForeignReplacementAndReadError(t *testing.T) {
	for _, scenario := range []string{"replacement", "read error"} {
		t.Run(scenario, func(t *testing.T) {
			cluster, control, daemon := newOSDLifecycleFixture()
			cluster.fleet.osdHandles.get(3).purgeIssued = true
			readErr := errors.New("cannot read fresh OSDMap")
			if scenario == "replacement" {
				state := control.native[3]
				state.UUID = osdLifecycleForeignUUID
				control.native[3] = state
			} else {
				control.dumpErr = readErr
			}
			err := osdHandle(t, t.Context(), cluster, 3).Remove(t.Context())
			if err == nil || (scenario == "read error" && !errors.Is(err, readErr)) {
				t.Fatalf("fresh state was adopted or error lost: %v", err)
			}
			if len(control.actions) != 0 || daemon.stops != 0 || daemon.terminations != 0 || cluster.fleet.osdHandles.get(3).purged {
				t.Fatal("unknown/replaced state reached purge or daemon cleanup")
			}
		})
	}
}

func TestOSDRemovalCompletedPurgeRetriesOnlyDockerCleanup(t *testing.T) {
	cluster, control, daemon := newOSDLifecycleFixture()
	cleanupErr := errors.New("Docker cleanup temporarily unavailable")
	daemon.terminateErr = cleanupErr
	owned := cluster.fleet.osdHandles.get(3)
	if err := osdHandle(t, t.Context(), cluster, 3).Remove(t.Context()); !errors.Is(err, cleanupErr) || !owned.purged || !owned.purgeIssued || cluster.fleet.osdHandles.get(3) != owned {
		t.Fatalf("completed native purge lost retryable Docker ownership: %v", err)
	}
	beforeDumps, beforeActions := control.dumps, len(control.actions)
	// The acknowledged purge does not adopt a later native reuse of the ID.
	control.native[3] = OSDState{ID: 3, UUID: osdLifecycleForeignUUID, Up: true, In: true, Weight: 1}
	daemon.terminateErr = nil
	if err := osdHandle(t, t.Context(), cluster, 3).Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	if cluster.fleet.osdHandles.get(3) != nil || control.dumps != beforeDumps || len(control.actions) != beforeActions || control.native[3].UUID != osdLifecycleForeignUUID || daemon.stops != 1 || daemon.terminations != 2 {
		t.Fatal("cleanup retry touched native replacement or repeated draining/stop")
	}
}

func TestOSDRemovalAcceptsAlreadyMissingOwnedDockerContainer(t *testing.T) {
	cluster, control, daemon := newOSDLifecycleFixture()
	daemon.stopErr = errdefs.ErrNotFound
	daemon.terminateErr = errdefs.ErrNotFound
	if err := osdHandle(t, t.Context(), cluster, 3).Remove(t.Context()); err != nil || cluster.fleet.osdHandles.get(3) != nil || control.purges != 1 {
		t.Fatalf("missing acknowledged-purge Docker container prevented cleanup: %v", err)
	}
}

func TestOSDRemovalProtectsLastNativeOwnedRegistration(t *testing.T) {
	for _, scenario := range []string{"last descriptor", "purged neighbor", "absent pending neighbor", "registered pending neighbor", "detaching neighbor", "registered without container", "foreign neighbor"} {
		t.Run(scenario, func(t *testing.T) {
			cluster, control, daemon := newOSDLifecycleFixture()
			switch scenario {
			case "last descriptor":
				cluster.fleet.osdHandles.forget(4)
				delete(control.native, 4)
			case "purged neighbor":
				cluster.fleet.osdHandles.get(4).purged = true
				delete(control.native, 4)
			case "absent pending neighbor":
				cluster.fleet.osdHandles.get(4).purgeIssued = true
				delete(control.native, 4)
			case "registered pending neighbor":
				cluster.fleet.osdHandles.get(4).purgeIssued = true
			case "detaching neighbor":
				cluster.fleet.osdHandles.get(4).detaching = true
			case "registered without container":
				cluster.fleet.osdHandles.get(4).Container = nil
				control.native[4] = OSDState{ID: 4, UUID: osdLifecycleOtherUUID}
			case "foreign neighbor":
				state := control.native[4]
				state.UUID = osdLifecycleForeignUUID
				control.native[4] = state
			}
			if err := osdHandle(t, t.Context(), cluster, 3).Remove(t.Context()); !errors.Is(err, ErrInvalidRequest) || !strings.Contains(err.Error(), "last OSD") {
				t.Fatalf("last actual owned registration was removable: %v", err)
			}
			if cluster.fleet.osdHandles.get(3).removing || len(control.actions) != 0 || daemon.stops != 0 || daemon.terminations != 0 {
				t.Fatal("last-OSD guard ran after draining or daemon changes")
			}
		})
	}
	// A last retained descriptor whose own purge was already issued can still
	// reconcile absent native state and finish its Docker-only cleanup.
	cluster, control, daemon := newOSDLifecycleFixture()
	cluster.fleet.osdHandles.forget(4)
	delete(control.native, 4)
	delete(control.native, 3)
	cluster.fleet.osdHandles.get(3).purgeIssued = true
	if err := osdHandle(t, t.Context(), cluster, 3).Remove(t.Context()); err != nil || daemon.terminations != 1 || len(control.actions) != 0 {
		t.Fatalf("last pending purge cleanup was blocked or changed native state: %v", err)
	}
}

func TestOSDRemovalDeadlineRetainsPartialOwnershipAndOriginalFailure(t *testing.T) {
	for _, phase := range []string{"drain", "down"} {
		t.Run(phase, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cluster, control, daemon := newOSDLifecycleFixture()
				cluster.settings.startupTimeout = 20 * time.Millisecond
				busy := errors.New("not yet safe to destroy")
				if phase == "drain" {
					control.safeErr = busy
				} else {
					daemon.keepUp = true
				}
				err := osdHandle(t, t.Context(), cluster, 3).Remove(t.Context())
				if !errors.Is(err, context.DeadlineExceeded) || (phase == "drain" && !errors.Is(err, busy)) {
					t.Fatalf("partial removal lost deadline or native failure: %v", err)
				}
				if cluster.fleet.osdHandles.get(3) == nil || cluster.fleet.osdHandles.get(3).purged || cluster.fleet.osdHandles.get(3).purgeIssued || control.purges != 0 || daemon.terminations != 0 {
					t.Fatal("deadline discarded ownership or reached purge")
				}
				if phase == "drain" && daemon.stops != 0 {
					t.Fatal("undrained OSD was stopped")
				}
				if phase == "down" && daemon.stops != 1 {
					t.Fatalf("expected to wait for the stopped OSD to go down, got %d stop calls", daemon.stops)
				}
				beforeDumps, beforeActions := control.dumps, len(control.actions)
				if err := osdHandle(t, t.Context(), cluster, 3).SetIn(t.Context(), true); !errors.Is(err, ErrInvalidRequest) ||
					control.dumps != beforeDumps || len(control.actions) != beforeActions || control.native[3].In {
					t.Fatalf("SetIn during partial %s removal: err=%v, dumps=%d, actions=%v, OSD=%+v", phase, err, control.dumps, control.actions, control.native[3])
				}
				survivor := osdHandle(t, t.Context(), cluster, 4)
				if err := survivor.Remove(t.Context()); !errors.Is(err, ErrInvalidRequest) || !strings.Contains(err.Error(), "last OSD") {
					t.Fatalf("removing the survivor during %s: %v", phase, err)
				}
				if survivor.removing || !control.native[4].In || len(control.actions) != beforeActions {
					t.Fatalf("removal changed the survivor: removing=%t, actions=%v, state=%+v", survivor.removing, control.actions, control.native[4])
				}
				cluster.settings.startupTimeout = time.Second
				control.safeErr, daemon.keepUp = nil, false
				if err := osdHandle(t, t.Context(), cluster, 3).Remove(t.Context()); err != nil || cluster.fleet.osdHandles.get(3) != nil {
					t.Fatalf("fresh-context partial removal retry failed: %v", err)
				}
			})
		})
	}
}

// drainInterruptedControl refuses the first safe-to-destroy check with busy
// and answers no later one before its context ends.
type drainInterruptedControl struct {
	*osdLifecycleControl
	// late makes the later check fail at the deadline, before its context ends.
	late   bool
	busy   error
	checks int
}

func (control *drainInterruptedControl) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if strings.Join(args[3:], " ") != "osd safe-to-destroy 3" {
		return control.osdLifecycleControl.Exec(ctx, args, opts...)
	}
	if control.checks++; control.checks == 1 {
		return 0, nil, control.busy
	}
	if control.late {
		return 0, nil, failAtDeadline(ctx)
	}
	<-ctx.Done()
	return 0, nil, ctx.Err()
}

// The deadline can also end a running drain check, whose context error must
// not replace the refusal before it.
func TestOSDRemovalKeepsTheRefusalBeforeAnInterruptedDrainCheck(t *testing.T) {
	for _, late := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			cluster, control, daemon := newOSDLifecycleFixture()
			interrupted := &drainInterruptedControl{osdLifecycleControl: control, late: late, busy: errors.New("not yet safe to destroy")}
			cluster.Container = interrupted
			cluster.settings.startupTimeout = time.Minute
			ctx, cancel := lateDeadline(t.Context(), 600*time.Millisecond) // the second check starts at 500 ms
			defer cancel()
			err := osdHandle(t, ctx, cluster, 3).Remove(ctx)
			if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, interrupted.busy) || interrupted.checks != 2 {
				t.Fatalf("late=%t, after %d checks: %v", late, interrupted.checks, err)
			}
			if daemon.stops != 0 || control.purges != 0 {
				t.Fatal("an undrained OSD was stopped or purged")
			}
		})
	}
}

func TestOSDRemovalCanceledAndClosedDoNotChangeState(t *testing.T) {
	for _, scenario := range []string{"canceled parent", "closed", "zero startup timeout", "cancel during map read"} {
		t.Run(scenario, func(t *testing.T) {
			cluster, control, daemon := newOSDLifecycleFixture()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch scenario {
			case "canceled parent":
				cancel()
			case "closed":
				cluster.closed = true
			case "zero startup timeout":
				cluster.settings.startupTimeout = 0
			case "cancel during map read":
				control.afterDump = cancel
			}
			if err := osdHandle(t, ctx, cluster, 3).Remove(ctx); err == nil {
				t.Fatal("expired/closed operation was accepted")
			}
			if len(control.actions) != 0 || daemon.stops != 0 || daemon.terminations != 0 || cluster.fleet.osdHandles.get(3) == nil || cluster.fleet.osdHandles.get(3).removing || cluster.fleet.osdHandles.get(3).purgeIssued {
				t.Fatal("expired/closed operation changed native or cleanup state")
			}
		})
	}
}

func TestOSDAdditionRefusesPendingPurgeBeforeReusingNativeID(t *testing.T) {
	for _, phase := range []string{"pending purge", "completed purge"} {
		t.Run(phase, func(t *testing.T) {
			cluster, control, _ := newOSDLifecycleFixture()
			owned := cluster.fleet.osdHandles.get(3)
			owned.purgeIssued = true
			owned.purged = phase == "completed purge"
			osd, err := cluster.AddOSD(t.Context())
			if !errors.Is(err, ErrInvalidRequest) || osd != nil || control.dumps != 0 || len(control.actions) != 0 || cluster.fleet.osdHandles.get(3) != owned {
				t.Fatal("new registration reused an ID before pending container cleanup")
			}
		})
	}
}

type osdLifecycleControl struct {
	testcontainers.Container
	native                        map[int]OSDState
	actions                       []string
	dumps, purges                 int
	raw                           string
	dumpErr, safeErr, reweightErr error
	purgeErr                      error
	applyPurgeOnError             bool
	afterAction                   func(string)
	afterDump                     func()
}

func (control *osdLifecycleControl) Exec(ctx context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	if len(args) < 4 || args[0] != "ceph" {
		return 0, nil, fmt.Errorf("unexpected lifecycle command: %v", args)
	}
	action := strings.Join(args[3:], " ")
	var output []byte
	if action == "osd dump --format json" {
		control.dumps++
		if control.dumpErr != nil {
			return 0, nil, control.dumpErr
		}
		rows := make([]map[string]any, 0, len(control.native))
		for _, state := range control.native {
			up, in := 0, 0
			if state.Up {
				up = 1
			}
			if state.In {
				in = 1
			}
			rows = append(rows, map[string]any{"osd": state.ID, "uuid": state.UUID, "up": up, "in": in, "weight": state.Weight})
		}
		output, _ = json.Marshal(map[string]any{"epoch": 1, "flags": "", "osds": rows})
		if control.raw != "" {
			output = []byte(control.raw)
		}
		if control.afterDump != nil {
			control.afterDump()
		}
	} else {
		control.actions = append(control.actions, action)
		switch action {
		case "osd crush reweight osd.3 0":
			if control.reweightErr != nil {
				return 0, nil, control.reweightErr
			}
		case "osd out 3":
			state := control.native[3]
			state.In, state.Weight = false, 0
			control.native[3] = state
		case "osd safe-to-destroy 3":
			if control.safeErr != nil {
				return 0, nil, control.safeErr
			}
		case "osd purge 3 --yes-i-really-mean-it":
			control.purges++
			if control.purgeErr == nil || control.applyPurgeOnError {
				delete(control.native, 3)
			}
			if control.purgeErr != nil {
				return 0, nil, control.purgeErr
			}
		default:
			return 0, nil, fmt.Errorf("unexpected removal action: %s", action)
		}
		if control.afterAction != nil {
			control.afterAction(action)
		}
	}
	var header [8]byte
	header[0] = 1
	binary.BigEndian.PutUint32(header[4:], uint32(len(output)))
	var stream bytes.Buffer
	stream.Write(header[:])
	stream.Write(output)
	return 0, &stream, nil
}

type osdLifecycleDaemon struct {
	testcontainers.Container
	id                    int
	control               *osdLifecycleControl
	stops, terminations   int
	stopErr, terminateErr error
	keepUp                bool
	afterStop             func()
}

func (daemon *osdLifecycleDaemon) Logs(context.Context) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader("")), nil
}

func (daemon *osdLifecycleDaemon) GetContainerID() string {
	return fmt.Sprintf("osd-lifecycle-%d", daemon.id)
}

func (daemon *osdLifecycleDaemon) Stop(ctx context.Context, _ *time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	daemon.stops++
	if !daemon.keepUp {
		state := daemon.control.native[daemon.id]
		state.Up = false
		daemon.control.native[daemon.id] = state
	}
	if daemon.afterStop != nil {
		daemon.afterStop()
	}
	return daemon.stopErr
}

func (daemon *osdLifecycleDaemon) Terminate(ctx context.Context, _ ...testcontainers.TerminateOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	daemon.terminations++
	return daemon.terminateErr
}

func newOSDLifecycleFixture() (*Container, *osdLifecycleControl, *osdLifecycleDaemon) {
	control := &osdLifecycleControl{native: map[int]OSDState{
		3: {ID: 3, UUID: osdLifecycleUUID, Up: true, In: true, Weight: 1},
		4: {ID: 4, UUID: osdLifecycleOtherUUID, Up: true, In: true, Weight: 1},
	}}
	daemon := &osdLifecycleDaemon{id: 3, control: control}
	cluster := &Container{
		Container: control,
		settings:  options{startupTimeout: time.Second},
		fleet: osdFleetState{osdHandles: osdRegistry{owned: map[int]*OSDContainer{
			3: {Container: daemon, ID: 3, nativeUUID: osdLifecycleUUID},
			4: {Container: &osdLifecycleDaemon{id: 4, control: control}, ID: 4, nativeUUID: osdLifecycleOtherUUID},
		}}},
	}
	return cluster, control, daemon
}

// SetIn waits for a concurrent topology change only while its context lasts.
func TestOSDSetInQueuedBehindTopologyHonoursTheContext(t *testing.T) {
	cluster, control, _ := newOSDLifecycleFixture()
	osd := cluster.fleet.osdHandles.get(3)
	osd.owner = cluster
	cluster.mu.Lock()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	err := osd.SetIn(ctx, false)
	cluster.mu.Unlock()
	if !errors.Is(err, context.DeadlineExceeded) || len(control.actions) != 0 {
		t.Fatalf("SetIn behind a held topology lock: %v, actions %v", err, control.actions)
	}
}

func TestBlockDeviceRefusalsPrecedeOSDRegistration(t *testing.T) {
	for _, settings := range []options{{zones: zoneSettings{names: []string{"one", "two"}}}, {osdVolumeStorage: true}, {osdMemorySize: 1 << 30}, {osdCapacity: 1 << 30}, {osdObjectStore: OSDMemStore}} {
		c := &Container{settings: settings}
		if err := (faultHooks{}).CheckBlockDeviceOSD(c); !errors.Is(err, ErrInvalidRequest) {
			t.Fatal(err)
		}
		if osd, err := c.addBlockDeviceOSD(t.Context(), osdBlockDevice{}, ""); osd != nil || !errors.Is(err, ErrInvalidRequest) {
			t.Fatal(osd, err)
		}
	}
}
