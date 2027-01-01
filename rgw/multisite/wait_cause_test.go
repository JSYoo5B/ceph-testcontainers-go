package multisite

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// failingUntilDeadline is a CLI client whose commands exit 5 at once, except
// one that starts within the last two seconds of its context: the deadline
// cuts that one before it answers.
type failingUntilDeadline struct {
	testcontainers.Container
	failures, cut int
}

func (c *failingUntilDeadline) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < 2*time.Second {
		c.cut++
		<-ctx.Done()
		return 0, nil, ctx.Err()
	}
	if clustertest.Supervised(args) {
		return clustertest.Supervise(ctx, args, opts, c.Exec)
	}
	c.failures++
	return 5, policyImportStderr("secret-marker"), nil
}

// requireWaitCause checks an ended wait that never had a successful read.
func requireWaitCause(t *testing.T, cli *failingUntilDeadline, err error) {
	t.Helper()
	if cli.failures == 0 || cli.cut == 0 {
		t.Fatalf("the wait had %d failed and %d cut attempts", cli.failures, cli.cut)
	}
	var failure *ceph.NativeFailure
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ceph.ErrNativeFailure) || !errors.As(err, &failure) || failure.ExitCode != 5 {
		t.Fatalf("the wait lost its native cause: %v", err)
	}
	if strings.Contains(err.Error(), "secret-marker") {
		t.Fatalf("the wait shows native output: %v", err)
	}
}

func TestTopologyWaitsKeepTheNativeCauseAtTheDeadline(t *testing.T) {
	for name, wait := range map[string]func(context.Context, *Fixture, []*rgwZoneState) error{
		"periods": func(ctx context.Context, f *Fixture, states []*rgwZoneState) error {
			return f.waitZonePeriods(ctx, states[0], states)
		},
		"metadata bootstrap": func(ctx context.Context, f *Fixture, states []*rgwZoneState) error {
			return f.realm.waitZoneMetadataBootstrap(ctx, states[0], states)
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cli := &failingUntilDeadline{}
				f := newPairFixture(realmSpec{Realm: "realm", Zonegroup: "us", SourceZone: "a", DestinationZone: "b", destinationZonegroup: "us"})
				running := &rgw.Gateway{Container: &rgwLifecycleContainer{running: true}}
				states := []*rgwZoneState{{Zone: Zone{Name: "a", ID: "a-id", Gateway: running}, client: cli}, {Zone: Zone{Name: "b", ID: "b-id", Gateway: running}, client: cli}}
				ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
				defer cancel()
				requireWaitCause(t, cli, wait(ctx, f, states))
			})
		})
	}
}

func TestBucketPolicyWaitKeepsTheNativeCauseAtTheDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, imported, g := newRGWPolicyImportFixture(t)
		cli := &failingUntilDeadline{}
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		// The admission and one sample succeed, then every read fails.
		client := &replacedClient{Container: imported}
		f.realm.destinationClient, imported.policyLagReads = client, 1
		imported.onLocalPolicyRead = func() { client.next = cli }
		state, err := g.WaitBucketPolicyReady(ctx, "destination")
		if state.Imported {
			t.Fatal("a failed read was reported as an import")
		}
		requireWaitCause(t, cli, err)
	})
}

// A read that succeeds replaces the earlier failure: the wait then ended
// because the policy was not imported yet.
func TestBucketPolicyWaitDropsAnOutdatedCause(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, cli, g := newRGWPolicyImportFixture(t)
		cli.policyLagReads = 1000
		failed := false
		cli.onLocalPolicyRead = func() {
			if !failed {
				failed, cli.remainingReadFailures = true, 1
			}
		}
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		state, err := g.WaitBucketPolicyReady(ctx, "destination")
		if !failed || state.Imported || !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ceph.ErrEnvironmentUnavailable) || strings.Count(err.Error(), "deadline exceeded") != 1 {
			t.Fatalf("wait after a recovered read = %+v, %v", state, err)
		}
	})
}

// replacedClient answers through Container until next is set.
type replacedClient struct {
	testcontainers.Container
	next testcontainers.Container
}

func (c *replacedClient) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if c.next != nil {
		return c.next.Exec(ctx, args, opts...)
	}
	return c.Container.Exec(ctx, args, opts...)
}

// switchingBucketFixture is a bucket sync fixture whose checkpoint lags. Both
// zones' clients answer through cli until next of the returned client is set.
func switchingBucketFixture(t *testing.T) (*Fixture, *rgwSyncCLI, *SyncGroup, *replacedClient) {
	t.Helper()
	f, cli, g := newRGWSyncBucketStatusFixture(t)
	cli.bucketStatusOutput = strings.Replace(rgwReadyBucketStatus, `"behind_shards":[]`, `"behind_shards":[{"shard_id":0}]`, 1)
	client := &replacedClient{Container: cli}
	f.realm.sourceClient, f.realm.destinationClient = client, client
	return f, cli, g, client
}

// The default limit of four minutes holds more than a hundred failed
// attempts, and the error stays short.
func TestSyncReadyWaitKeepsTheNativeCauseInABoundedError(t *testing.T) {
	for name, sources := range map[string][]string{"metadata": nil, "data": {"source"}} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, _, _, _ := newRGWSyncTestFixture()
				cli := &failingUntilDeadline{}
				f.realm.sourceClient, f.realm.destinationClient = cli, cli
				_, err := f.WaitSyncReady(t.Context(), "destination", sources...)
				requireWaitCause(t, cli, err)
				if size := len(err.Error()); cli.failures < 100 || size > 2048 {
					t.Fatalf("%d failures gave an error of %d bytes", cli.failures, size)
				}
				if sources == nil && (!strings.Contains(err.Error(), "last_complete=0; attempts=2") || !strings.Contains(err.Error(), "period exit=5")) {
					t.Fatalf("the error lost its attempts: %v", err)
				}
			})
		})
	}
}

func TestMetadataAttemptsKeepTheLastCompleteOne(t *testing.T) {
	var attempts metadataAttempts
	for i := range 300 {
		attempts.add("state", i == 99)
	}
	if got, want := attempts.detail(), "; last_complete=100; attempts=300: 100(state) 296(state) 297(state) 298(state) 299(state) 300(state)"; got != want {
		t.Fatalf("detail %q, want %q", got, want)
	}
}

func TestBucketSyncWaitKeepsTheNativeCauseAtTheDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, cli, g, client := switchingBucketFixture(t)
		failing := &failingUntilDeadline{}
		cli.cancelOnBucketStatus = func() { client.next = failing }
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		status, err := g.WaitBucketSyncReady(ctx, "selected", "source", "destination")
		requireWaitCause(t, failing, err)
		if status.BehindShards != 1 || !strings.Contains(err.Error(), "behind_shards=1") {
			t.Fatalf("the wait lost its last status: %+v, %v", status, err)
		}
	})
}

func TestBucketSyncWaitReportsItsLastReadWhileQueued(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, cli, g, client := switchingBucketFixture(t)
		cli.cancelOnBucketStatus = func() { client.next = &failingUntilDeadline{} }
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := g.WaitBucketSyncReady(ctx, "selected", "source", "destination")
			done <- err
		}()
		time.Sleep(10 * time.Second)
		f.topologyMu.Lock()
		<-ctx.Done()
		err := <-done
		f.topologyMu.Unlock()
		if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, ceph.ErrNativeFailure) || !strings.Contains(err.Error(), "state=incremental; behind_shards=1") {
			t.Fatalf("the queued wait ended with %v", err)
		}
	})
}

func TestBucketPolicyWatchBaselineKeepsTheNativeCauseAtTheDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, imported, g := newRGWPolicyImportFixture(t)
		cli := &failingUntilDeadline{}
		client := &replacedClient{Container: imported}
		f.realm.destinationClient = client
		// Admission ends with the master's bucket instance.
		imported.rgwSyncCLI.onExec = func(_ context.Context, args []string) {
			if syncTestCommand(args, "metadata", "get") {
				client.next = cli
			}
		}
		w, err := g.WatchBucketPolicy(t.Context(), ceph.WatchConfig{QueryTimeout: 20 * time.Second}, "destination")
		if w != nil {
			t.Fatal("a failed baseline started a watch")
		}
		requireWaitCause(t, cli, err)
	})
}

// hangingClient answers no command before its context ends.
type hangingClient struct{ testcontainers.Container }

func (hangingClient) Exec(ctx context.Context, _ []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	<-ctx.Done()
	return 0, nil, ctx.Err()
}

// The first attempt reaches its own limit of 30 seconds and the caller
// cancels during the second one.
func TestCanceledMultisiteWaitsDoNotMatchADeadline(t *testing.T) {
	for name, wait := range map[string]func(*testing.T, context.Context) error{
		"zone sync": func(t *testing.T, ctx context.Context) error {
			f, _, _, _ := newRGWSyncTestFixture()
			f.realm.sourceClient, f.realm.destinationClient = hangingClient{}, hangingClient{}
			_, err := f.WaitSyncReady(ctx, "destination")
			return err
		},
		"bucket sync": func(t *testing.T, ctx context.Context) error {
			_, cli, g, client := switchingBucketFixture(t)
			cli.cancelOnBucketStatus = func() { client.next = hangingClient{} }
			_, err := g.WaitBucketSyncReady(ctx, "selected", "source", "destination")
			return err
		},
		"bucket policy": func(t *testing.T, ctx context.Context) error {
			f, imported, g := newRGWPolicyImportFixture(t)
			client := &replacedClient{Container: imported}
			f.realm.destinationClient, imported.policyLagReads = client, 1
			imported.onLocalPolicyRead = func() { client.next = hangingClient{} }
			_, err := g.WaitBucketPolicyReady(ctx, "destination")
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				time.AfterFunc(45*time.Second, cancel)
				if err := wait(t, ctx); !errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("the canceled wait ended with %v", err)
				}
			})
		})
	}
}

// A checkpoint pins its bucket instances and its group, so the read that
// shows another one is the last. The change comes after the first poll.
func TestBucketSyncWaitEndsOnAChangedCheckpoint(t *testing.T) {
	for name, tc := range map[string]struct {
		cause  error
		change func(*rgwSyncCLI, *SyncGroup)
	}{
		"bucket of the group recreated": {errSyncScopeRecreated, func(cli *rgwSyncCLI, _ *SyncGroup) { cli.bucketID = "bucket-recreated" }},
		"group changed": {errSyncPolicyChanged, func(cli *rgwSyncCLI, g *SyncGroup) {
			syncNativeGroup(cli.bucketPolicy, g.ID())["status"] = "forbidden"
		}},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				_, cli, g, _ := switchingBucketFixture(t)
				polls := 0
				cli.cancelOnBucketStatus = func() { polls++; tc.change(cli, g) }
				started := time.Now()
				status, err := g.WaitBucketSyncReady(t.Context(), "selected", "source", "destination")
				if !errors.Is(err, tc.cause) || !errors.Is(err, ceph.ErrInvalidRequest) || errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("the wait ended with %v", err)
				}
				if polls != 1 || status.BehindShards != 1 || time.Since(started) > 2*time.Second {
					t.Fatalf("%d polls in %v returned %+v", polls, time.Since(started), status)
				}
			})
		})
	}
}

func TestBucketSyncWaitEndsOnARecreatedSourceBucket(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, cli, _, _ := newRGWSyncTestFixture()
		cli.additionalBuckets = map[string]string{"input": "source-instance", "output": "destination-instance"}
		g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "published", Status: SyncEnabled})
		if err != nil {
			t.Fatal(err)
		}
		if err := g.CreatePipe(t.Context(), SyncPipeConfig{ID: "selected", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}, SourceBucket: &SyncBucketSelector{Name: "input"}, DestinationBucket: &SyncBucketSelector{Name: "output"}}); err != nil {
			t.Fatal(err)
		}
		if err := g.Apply(t.Context()); err != nil {
			t.Fatal(err)
		}
		cli.cancelOnBucketStatus = func() { cli.additionalBuckets["input"] = "replacement" }
		started := time.Now()
		_, err = g.WaitBucketSyncReady(t.Context(), "selected", "source", "destination")
		if !errors.Is(err, errSyncBucketRecreated) || !errors.Is(err, ceph.ErrInvalidRequest) || time.Since(started) > 2*time.Second {
			t.Fatalf("the wait ended after %v with %v", time.Since(started), err)
		}
	})
}

func TestBucketSyncWaitRecoversFromAFailedRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, cli, g, _ := switchingBucketFixture(t)
		cli.cancelOnBucketStatus = func() {
			cli.cancelOnBucketStatus = nil
			cli.remainingReadFailures, cli.bucketStatusOutput = 1, rgwReadyBucketStatus
		}
		if status, err := g.WaitBucketSyncReady(t.Context(), "selected", "source", "destination"); err != nil || !status.CaughtUp {
			t.Fatalf("the wait did not recover: %+v, %v", status, err)
		}
	})
}
