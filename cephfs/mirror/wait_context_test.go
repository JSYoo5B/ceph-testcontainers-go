package mirror

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestMultiClusterWaitManagerRejectsLateReadyCancellation(t *testing.T) {
	for _, deadline := range []bool{false, true} {
		t.Run(map[bool]string{false: "cancel", true: "deadline"}[deadline], func(t *testing.T) {
			cancelable, cancel := context.WithCancel(t.Context())
			defer cancel()
			ctx, end := context.Context(cancelable), cancel
			want := error(context.Canceled)
			if deadline {
				// The deadline passes during the first observation, rather than
				// after a wall-clock interval that a slow (race-instrumented) run
				// can spend before the wait observes the manager map at all.
				expiring := clustertest.NewSignalDeadline(t.Context())
				ctx, end = expiring, expiring.Expire
				want = context.DeadlineExceeded
			}
			b := &ceph.ManagerContainer{DaemonName: "b", Container: &cephFSManagerCandidate{id: "manager-b", running: true}}
			calls := 0
			ids, err := waitForCephFSManagerCandidates(ctx, time.Millisecond, func(context.Context) (ceph.ManagerStatus, []*ceph.ManagerContainer, error) {
				calls++
				end()
				return ceph.ManagerStatus{Available: true, ActiveName: "b", ActiveGID: 77}, []*ceph.ManagerContainer{b}, nil
			})
			if err == nil || !errors.Is(err, want) || len(ids) != 0 || calls != 1 {
				t.Fatalf("late manager response published success: ids=%v calls=%d err=%v", ids, calls, err)
			}
		})
	}
}

// A Deadline call after the main test holds the owner proves that the next
// public Status attempt has started, before its owner admission. A call after
// the first native failure while the owner is not held means the next attempt
// started before the test took the owner, and calls missed. The probe reports
// a deadline earlier than the public 2 minute wait deadlines but later than the
// 30 second attempt deadline, so the wait's context retains this probe and
// each attempt consults it once; the context still ends only on cancel or
// Expire, not at that time.
type multiClusterWaitAdmissionProbe struct {
	context.Context
	reported time.Time
	held     *atomic.Bool
	first    <-chan struct{}
	missed   func()
	queued   chan struct{}
	once     sync.Once
}

func (p *multiClusterWaitAdmissionProbe) Deadline() (time.Time, bool) {
	if p.held.Load() {
		p.once.Do(func() { close(p.queued) })
	} else {
		select {
		case <-p.first:
			p.missed()
		default:
		}
	}
	return p.reported, true
}

type multiClusterWaitRemovalResult struct {
	problem, state string
	policyRemoved  bool
	terminal       bool
	err            error
}

func TestMultiClusterWaitRemovalRetainsReportAcrossOwnerAdmissionCancel(t *testing.T) {
	for _, kind := range []string{"peer", "directory"} {
		for _, deadline := range []bool{false, true} {
			name := kind + "/cancel"
			if deadline {
				name = kind + "/deadline"
			}
			t.Run(name, func(t *testing.T) {
				first := make(chan struct{})
				var signal sync.Once
				var mirror *Container
				var wait func(context.Context) multiClusterWaitRemovalResult
				if kind == "peer" {
					r, m, _, _, a, _ := beginPeerRemovalFixture(t)
					mirror = m
					a.queryError = errPeerRemovalTransport
					a.execHook = func(*peerRemovalDaemonFake, []string) { signal.Do(func() { close(first) }) }
					wait = func(ctx context.Context) multiClusterWaitRemovalResult {
						s, err := r.WaitDrained(ctx)
						return multiClusterWaitRemovalResult{s.Daemons["a"].Problem, s.Daemons["a"].State, s.PolicyRemoved, s.Drained, err}
					}
				} else {
					r, m, _, _, a, _ := beginDirectoryRemovalFixture(t)
					mirror = m
					a.statsError = errPeerRemovalTransport
					a.statsHook = func(*directoryRemovalDaemonFake) { signal.Do(func() { close(first) }) }
					wait = func(ctx context.Context) multiClusterWaitRemovalResult {
						s, err := r.WaitReleased(ctx)
						return multiClusterWaitRemovalResult{s.Daemons["a"].Problem, s.Daemons["a"].State, s.PolicyRemoved, s.Released, err}
					}
				}
				// The caller's deadline passes once the next observation is queued
				// on the held owner, rather than after a wall-clock interval that
				// a slow (race-instrumented) run can use up before that point.
				cancelable, cancel := context.WithCancel(t.Context())
				defer cancel()
				ctx, end := context.Context(cancelable), cancel
				if deadline {
					expiring := clustertest.NewSignalDeadline(t.Context())
					ctx, end = expiring, expiring.Expire
				}
				// The test must take the owner before the wait starts its next
				// attempt; a slow observation that still holds it cannot expire
				// this gate, only a wait that keeps the owner across its poll.
				gate := clustertest.NewSignalDeadline(t.Context())
				var held atomic.Bool
				probe := &multiClusterWaitAdmissionProbe{Context: ctx, reported: time.Now().Add(time.Minute), held: &held, first: first, missed: gate.Expire, queued: make(chan struct{})}
				done, exited := make(chan multiClusterWaitRemovalResult, 1), make(chan struct{})
				unlock := func() {
					if held.Swap(false) {
						mirror.mu.Unlock()
					}
				}
				join := func() {
					select {
					case <-exited:
					case <-time.After(time.Second):
						t.Error("wait worker did not join after cancel and gate release")
					}
				}
				// Install cleanup before launch; only a successfully acquired owner
				// sets held. Late hooks signal only and never acquire an orphan gate.
				t.Cleanup(func() { end(); unlock(); join() })
				go func() { defer close(exited); done <- wait(probe) }()
				select {
				case <-first:
				case <-time.After(500 * time.Millisecond):
					t.Fatal("wait never reached the original native failure")
				}
				if gateErr := clusterutil.LockMutex(gate, &mirror.mu); gateErr != nil {
					t.Fatal("wait held the owner across polls", gateErr)
				}
				held.Store(true)
				select {
				case <-probe.queued:
				case <-time.After(800 * time.Millisecond):
					t.Fatal("next public observation did not reach owner admission")
				}
				want := error(context.DeadlineExceeded)
				if !deadline {
					want = context.Canceled
				}
				end()
				var result multiClusterWaitRemovalResult
				select {
				case result = <-done:
				case <-time.After(time.Second):
					t.Fatal("queued observation ignored caller context")
				}
				unlock()
				join()
				if result.terminal || !result.policyRemoved || result.state != "unavailable" || result.problem == "" || !errors.Is(result.err, want) || !errors.Is(result.err, errPeerRemovalTransport) {
					t.Fatalf("unadmitted cancellation erased native report/cause: %+v", result)
				}
			})
		}
	}
}

func TestMultiClusterWaitAdmittedReportReplacesOlderPartial(t *testing.T) {
	for _, kind := range []string{"peer", "directory"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			var err error
			var result multiClusterWaitRemovalResult
			if kind == "peer" {
				status, cause := waitCephFSPeerDrainWithAdmission(ctx, time.Millisecond, func(context.Context) (PeerRemovalStatus, bool, error) {
					calls++
					current := PeerRemovalStatus{PeerID: "original", Daemons: map[string]PeerRemovalDaemonStatus{"a": {State: "unobserved"}}}
					if calls == 1 {
						current.PolicyRemoved = true
						current.Daemons["a"] = PeerRemovalDaemonStatus{State: "unavailable", Problem: "old native problem"}
						return current, true, cephFSObserveQuery("native query", errPeerRemovalTransport)
					}
					cancel()
					// Admitted newer observations can have initial-looking fields,
					// e.g. a policy-presence read before context expiration.
					return current, true, context.Canceled
				})
				err = cause
				result = multiClusterWaitRemovalResult{status.Daemons["a"].Problem, status.Daemons["a"].State, status.PolicyRemoved, status.Drained, cause}
			} else {
				status, cause := waitCephFSDirectoryReleasedWithAdmission(ctx, time.Millisecond, func(context.Context) (DirectoryRemovalStatus, bool, error) {
					calls++
					current := DirectoryRemovalStatus{Directory: "/owned", Daemons: map[string]DirectoryRemovalDaemonStatus{"a": {State: "unobserved"}}}
					if calls == 1 {
						current.PolicyRemoved = true
						current.Daemons["a"] = DirectoryRemovalDaemonStatus{State: "unavailable", Problem: "old native problem"}
						return current, true, cephFSObserveQuery("native query", errPeerRemovalTransport)
					}
					cancel()
					return current, true, context.Canceled
				})
				err = cause
				result = multiClusterWaitRemovalResult{status.Daemons["a"].Problem, status.Daemons["a"].State, status.PolicyRemoved, status.Released, cause}
			}
			if calls != 2 || result.problem != "" || result.state != "unobserved" || result.policyRemoved || result.terminal || !errors.Is(err, context.Canceled) || !errors.Is(err, errPeerRemovalTransport) {
				t.Fatalf("new admitted report was replaced by stale proof: %+v calls=%d", result, calls)
			}
		})
	}
}

func TestMultiClusterWaitLegacyRetainsNativeCauseAcrossContextOnlyAttempt(t *testing.T) {
	for _, kind := range []string{"directory"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			native := errors.New("private-native-query-marker")
			calls := 0
			var err error
			previous := DirectoryStatus{SourceFilesystemID: 1, DestinationFilesystemID: 2, PeerID: cephFSObserverDraftPeer, Directory: "/owned", State: "syncing"}
			var status DirectoryStatus
			status, err = waitCephFSObservedDirectory(ctx, time.Millisecond, func(context.Context) (DirectoryStatus, error) {
				calls++
				if calls == 1 {
					return previous, cephFSObserveQuery("read directory", native)
				}
				cancel()
				return DirectoryStatus{}, context.Canceled
			}, func(s DirectoryStatus) bool { return s.Ready })
			if status.SourceFilesystemID != previous.SourceFilesystemID || status.State != previous.State || status.Ready {
				t.Fatalf("directory report changed: %+v", status)
			}

			if calls != 2 || !errors.Is(err, context.Canceled) || !errors.Is(err, native) || strings.Contains(err.Error(), native.Error()) {
				t.Fatalf("context-only attempt erased/exposed native cause: calls=%d err=%v", calls, err)
			}
		})
	}
}

func TestMultiClusterWaitLegacyUsesLatestIndependentCause(t *testing.T) {
	for _, kind := range []string{"directory"} {
		for _, inner := range []bool{false, true} {
			name := kind + "/mixed-native-context"
			if inner {
				name = kind + "/inner-deadline"
			}
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				first, latest := errors.New("old-native-marker"), errors.New("latest-native-marker")
				calls := 0
				observe := func() (bool, error) {
					calls++
					if calls == 1 {
						return true, first
					}
					if inner && calls == 2 {
						if ctx.Err() != nil {
							t.Error("outer caller expired before inner attempt timeout")
						}
						return true, context.DeadlineExceeded
					}
					cancel()
					if inner {
						return false, context.Canceled
					}
					return true, errors.Join(latest, context.Canceled)
				}
				var err error
				_, err = waitCephFSObservedDirectory(ctx, time.Millisecond, func(context.Context) (DirectoryStatus, error) {
					present, cause := observe()
					status := DirectoryStatus{}
					if present {
						status.SourceFilesystemID, status.DestinationFilesystemID, status.PeerID, status.Directory = 1, 2, "original", "/owned"
					}
					return status, cephFSObserveQuery("native directory query", cause)
				}, func(s DirectoryStatus) bool { return s.Ready })

				wantCalls := 2
				want := latest
				if inner {
					wantCalls, want = 3, context.DeadlineExceeded
				}
				if calls != wantCalls || !errors.Is(err, context.Canceled) || !errors.Is(err, want) || errors.Is(err, first) || strings.Contains(err.Error(), "native-marker") {
					t.Fatalf("inner/mixed error was mistaken for caller-only failure: calls=%d err=%v", calls, err)
				}
			})
		}
	}
}

// The deadline of a wait can pass while a native query runs. The error must
// still name what the wait observed before that query.
func TestCephFSWaitsKeepLastObservationWhenDeadlineEndsAQuery(t *testing.T) {
	for _, query := range []string{"list", "state"} {
		t.Run("policy/"+query, func(t *testing.T) {
			ctx := clustertest.NewSignalDeadline(t.Context())
			lists, states := 0, 0
			_, err := waitCephFSMirrorPolicyIdle(ctx, func(queryCtx context.Context) ([]string, error) {
				if lists++; lists == 2 && query == "list" {
					ctx.Expire()
					return nil, queryCtx.Err()
				}
				return []string{"/owned"}, nil
			}, func(queryCtx context.Context, _ string) (string, error) {
				if states++; states == 2 {
					ctx.Expire()
					return "", queryCtx.Err()
				}
				return "mapping", nil
			}, time.Millisecond)
			if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "/owned is mapping") {
				t.Fatalf("wait lost its last state: %v", err)
			}
		})
	}
	t.Run("registrations", func(t *testing.T) {
		ctx := clustertest.NewSignalDeadline(t.Context())
		m, s, _, _, _ := newDirectoryRemovalFixture()
		m.pair.source.Container = &secondQueryExpires{Container: s, expire: ctx.Expire}
		err := m.waitForDaemonRegistrations(ctx, 3)
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "owned native registered daemons=2 want=3") {
			t.Fatalf("wait lost its last state: %v", err)
		}
	})
	t.Run("managers", func(t *testing.T) {
		ctx := clustertest.NewSignalDeadline(t.Context())
		calls := 0
		_, err := waitForCephFSManagerCandidates(ctx, time.Millisecond, func(queryCtx context.Context) (ceph.ManagerStatus, []*ceph.ManagerContainer, error) {
			if calls++; calls == 2 {
				ctx.Expire()
				return ceph.ManagerStatus{}, nil, queryCtx.Err()
			}
			return ceph.ManagerStatus{ActiveName: "b", ActiveGID: 77}, nil, nil
		})
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), `available=false active="b" gid=77`) {
			t.Fatalf("wait lost its last state: %v", err)
		}
	})
	t.Run("directory removal", func(t *testing.T) {
		ctx := clustertest.NewSignalDeadline(t.Context())
		m, s, _, _, _ := newDirectoryRemovalFixture()
		s.directories = append(s.directories, "/other")
		s.states = map[string]string{"/other": `{"state":"mapping"}`}
		reads := 0
		s.hook = func(_ *directoryRemovalControlFake, args []string) {
			if args[len(args)-1] == "/other" {
				if reads++; reads == 2 {
					ctx.Expire()
				}
			}
		}
		_, err := m.beginDirectoryRemoval(ctx, "/owned", peerRemovalClusterReader)
		if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "/other is mapping") || s.removals != 0 {
			t.Fatalf("removal lost the state it waited for: %v", err)
		}
	})
}

// secondQueryExpires ends the caller's deadline inside its second native
// query, which then fails with the context's error.
type secondQueryExpires struct {
	testcontainers.Container
	expire func()
	calls  int
}

func (c *secondQueryExpires) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if c.calls++; c.calls == 2 {
		c.expire()
		return 0, nil, ctx.Err()
	}
	return c.Container.Exec(ctx, args, opts...)
}

// failingControl fails every native query with its exit code or err.
type failingControl struct {
	testcontainers.Container
	code  int
	err   error
	after func()
}

func (c *failingControl) Exec(context.Context, []string, ...tcexec.ProcessOption) (int, io.Reader, error) {
	c.after()
	return c.code, strings.NewReader(""), c.err
}

// A wait that its context ends matches the context error and the last failed
// read. A read that timed out on its own does not give a canceled wait a
// deadline.
func TestCephFSWaitsMatchTheLastFailedRead(t *testing.T) {
	waits := map[string]func(ctx context.Context, end func(), failure error) error{
		"registrations": func(ctx context.Context, end func(), failure error) error {
			m, _, _, _, _ := newDirectoryRemovalFixture()
			m.pair.source.Container = &failingControl{code: 5, err: failure, after: end}
			return m.waitForDaemonRegistrations(ctx, 2)
		},
		"managers": func(ctx context.Context, end func(), failure error) error {
			if failure == nil {
				failure = &ceph.NativeFailure{Program: "ceph", ExitCode: 5}
			}
			_, err := waitForCephFSManagerCandidates(ctx, time.Millisecond, func(context.Context) (ceph.ManagerStatus, []*ceph.ManagerContainer, error) {
				end()
				return ceph.ManagerStatus{}, nil, failure
			})
			return err
		},
	}
	for name, wait := range waits {
		t.Run(name+"/deadline", func(t *testing.T) {
			ctx := clustertest.NewSignalDeadline(t.Context())
			err := wait(ctx, ctx.Expire, nil)
			var native *ceph.NativeFailure
			if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ceph.ErrNativeFailure) || !errors.As(err, &native) || native.ExitCode != 5 {
				t.Fatalf("wait error = %v", err)
			}
		})
		t.Run(name+"/canceled after a timed out read", func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			own := errors.New("the read's own limit")
			err := wait(ctx, cancel, errors.Join(own, context.DeadlineExceeded))
			if !errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, own) {
				t.Fatalf("wait error = %v", err)
			}
		})
	}
}
