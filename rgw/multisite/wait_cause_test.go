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
