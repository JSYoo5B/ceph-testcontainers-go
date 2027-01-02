package ceph

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/testcontainers/testcontainers-go"
)

type reopenReplyContainer struct{ testcontainers.Container }
type reopenReplyCustomizer struct{}

func (*reopenReplyCustomizer) Customize(*testcontainers.GenericContainerRequest) error { return nil }

// The fault forwards the request and every failure of the runtime unchanged,
// and acts only after a successful reply: it cancels the caller's context or
// withholds the reply.
func TestReopenFaultActsOnlyAfterASuccessfulReply(t *testing.T) {
	injected := errors.New("injected client-side reply loss")
	actual := errors.New("actual runner failure")
	observed := &reopenReplyContainer{}
	option := &reopenReplyCustomizer{}
	for _, tc := range []struct {
		name    string
		ctr     testcontainers.Container
		err     error
		success bool
	}{
		{"completed native creation", observed, nil, true},
		{"actual partial runtime failure", observed, actual, false},
		{"actual precreation failure", nil, actual, false},
		{"nil runner result", nil, nil, false},
	} {
		for _, lost := range []error{nil, injected} {
			name := tc.name + ", canceled"
			if lost != nil {
				name = tc.name + ", withheld"
			}
			t.Run(name, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				delegated := 0
				fault := &reopenFault{
					after: func() error { cancel(); return lost },
					next: func(got context.Context, image string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
						delegated++
						if got != ctx || image != "synthetic-image" || len(opts) != 1 || opts[0] != option {
							t.Fatal("request changed before runtime dispatch")
						}
						if got.Err() != nil {
							t.Fatal("the fault acted before the runner replied")
						}
						return tc.ctr, tc.err
					}}
				got, err := fault.run(ctx, "synthetic-image", option)
				if delegated != 1 || fault.calls != 1 {
					t.Fatal("runner replayed")
				}
				if tc.success != (ctx.Err() != nil) || tc.success != (fault.observed != nil) {
					t.Fatalf("the fault differs: success %v, context %v, observed %v", tc.success, ctx.Err(), fault.observed)
				}
				if tc.success && lost != nil {
					if got != nil || err != lost || fault.observed != observed {
						t.Fatal("successful reply was not withheld")
					}
				} else if got != tc.ctr || err != tc.err {
					t.Fatal("actual runtime result was replaced")
				}
			})
		}
	}
}

// A cancellation after the creation request was dispatched leaves the
// candidate owned, with its container, and the detached handle consumed. The
// candidate can then be detached again with a fresh context and reopened.
func TestReopenCanceledAfterCreationKeepsTheCandidateRecoverable(t *testing.T) {
	f := newRetainedFixture(t)
	detached, err := osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	fault := &reopenFault{next: f.cluster.fleet.stores.runner, after: func() error { cancel(); return nil }}
	f.cluster.fleet.stores.runner = fault.run
	osd, err := detached.Reopen(ctx)
	if err == nil || ctx.Err() == nil || osd == nil || osd.Container == nil || f.cluster.fleet.osdHandles.get(3) != osd || !detached.reopened || f.cluster.fleet.osdHandles.detachedOf(3) != nil {
		t.Fatalf("canceled reopen: %v %+v", err, osd)
	}
	if again, err := detached.Reopen(t.Context()); err == nil || again != nil || !strings.Contains(err.Error(), "already reopened") || f.runs != 1 {
		t.Fatalf("consumed detached handle admitted a retry: %v runs=%d", err, f.runs)
	}
	if fault.calls != 1 || fault.observed != osd.Container {
		t.Fatalf("runner dispatches %d, observed %v", fault.calls, fault.observed)
	}
	// A fresh context settles the candidate: it is detached and reopened as a
	// second distinct instance, with one more dispatch of the ordinary runner.
	again, err := osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context())
	if err != nil || again == nil || f.cluster.fleet.osdHandles.get(3) != nil {
		t.Fatalf("detach of the canceled candidate: %v", err)
	}
	f.cluster.fleet.stores.runner = fault.next
	second, err := again.Reopen(t.Context())
	if err != nil || second == nil || second == osd || f.cluster.fleet.osdHandles.get(3) != second || f.runs != 2 {
		t.Fatalf("reopen after the canceled candidate: %v runs=%d", err, f.runs)
	}
}
