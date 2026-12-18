//go:build all || (integration && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

package cephfs_test

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
)

func TestCephFSTenantMountRelease(t *testing.T) {
	inherited := kernelclient.Holder{MountPoints: []string{"/mount"}}
	r := kernelclient.Resource{ID: "tenant", Kind: kernelclient.KindCephFSMount,
		Outcome: kernelclient.OutcomeRetained, Holders: []kernelclient.Holder{inherited}}
	refusal := func(resources ...kernelclient.Resource) error {
		return &kernelclient.UnresolvedError{Resources: resources}
	}
	retained := refusal(r)
	other, ambiguous, mapping, empty, mixed, extra := r, r, r, r, r, r
	other.ID = "another"
	ambiguous.Outcome = kernelclient.OutcomeAmbiguous
	mapping.Kind = kernelclient.KindRBDMapping
	empty.Holders = nil
	mixed.Holders = []kernelclient.Holder{inherited, {ContainerID: "live", MountPoints: []string{"/mount"}}}
	extra.Holders = []kernelclient.Holder{{MountPoints: []string{"/mount", "/data"}}}
	for name, failure := range map[string]error{
		"other record": refusal(other), "ambiguous": refusal(ambiguous), "mapping": refusal(mapping),
		"no holders": refusal(empty), "live consumer": refusal(mixed), "additional bind": refusal(extra),
		"multiple records": refusal(r, other), "joined": errors.Join(retained, context.Canceled),
	} {
		t.Run(name, func(t *testing.T) {
			calls := 0
			err := releaseTenantMount(t, t.Context(), "tenant", "/mount", func(context.Context) error {
				calls++
				if calls > 1 {
					t.Fatal("retried a terminal failure")
				}
				return failure
			})
			if err != failure {
				t.Fatalf("got %v, want original failure %v", err, failure)
			}
		})
	}
	for _, next := range []error{nil, refusal(ambiguous)} {
		synctest.Test(t, func(t *testing.T) {
			calls := 0
			err := releaseTenantMount(t, t.Context(), "tenant", "/mount", func(context.Context) error {
				calls++
				if calls == 1 {
					return retained
				}
				return next
			})
			if calls != 2 || err != next {
				t.Fatalf("after retention: %d calls, %v, want two calls and %v", calls, err, next)
			}
		})
	}
	synctest.Test(t, func(t *testing.T) {
		err := releaseTenantMount(t, t.Context(), "tenant", "/mount", func(context.Context) error { return retained })
		if !errors.Is(err, retained) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("persistent holder: %v", err)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		err := releaseTenantMount(t, ctx, "tenant", "/mount", func(attempt context.Context) error {
			if attempt == ctx {
				return retained
			}
			<-attempt.Done()
			return nil
		})
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("late success: %v", err)
		}
	})
}
