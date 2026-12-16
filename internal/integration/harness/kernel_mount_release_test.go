package harness

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
)

func TestRetryMountRelease(t *testing.T) {
	const kind = kernelclient.KindRBDMapping
	inherited := kernelclient.Holder{MountPoints: []string{"/mount"}}
	r := kernelclient.Resource{ID: "volume", Kind: kind, Outcome: kernelclient.OutcomeRetained, Holders: []kernelclient.Holder{inherited}}
	refusal := func(resources ...kernelclient.Resource) error {
		return &kernelclient.UnresolvedError{Resources: resources}
	}
	retained := refusal(r)
	live, mixed, other, ambiguous := r, r, r, r
	live.Holders = []kernelclient.Holder{{ContainerID: "sut", MountPoints: []string{"/data"}}}
	mixed.Holders = []kernelclient.Holder{inherited, live.Holders[0]}
	other.Kind = kernelclient.KindCephFSMount
	ambiguous.Outcome = kernelclient.OutcomeAmbiguous
	for name, failure := range map[string]error{
		"live": refusal(live), "mixed": refusal(mixed), "wrong kind": refusal(other),
		"ambiguous": refusal(ambiguous), "joined": errors.Join(retained, context.Canceled),
		"multiple records": refusal(r, other),
	} {
		t.Run(name, func(t *testing.T) {
			err := RetryMountRelease(t.Context(), kind, r.ID, "/mount", failure, func(context.Context) error {
				t.Fatal("retried an unsafe release")
				return nil
			})
			if err != failure {
				t.Fatalf("got %v, want original refusal %v", err, failure)
			}
		})
	}
	for _, next := range []error{nil, refusal(live)} {
		synctest.Test(t, func(t *testing.T) {
			calls := 0
			err := RetryMountRelease(t.Context(), kind, r.ID, "/mount", retained, func(context.Context) error {
				calls++
				if calls == 1 {
					return retained
				}
				return next
			})
			if calls != 2 || err != next {
				t.Fatalf("got %d retries and %v, want two retries and %v", calls, err, next)
			}
		})
	}
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		err := RetryMountRelease(ctx, kind, r.ID, "/mount", retained, func(context.Context) error {
			t.Fatal("retried after cancellation")
			return nil
		})
		if !errors.Is(err, retained) || !errors.Is(err, context.Canceled) {
			t.Fatalf("lost refusal or cancellation: %v", err)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		err := RetryMountRelease(t.Context(), kind, r.ID, "/mount", retained, func(context.Context) error { return retained })
		if !errors.Is(err, retained) || !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != 30*time.Second {
			t.Fatalf("persistent holder after %v: %v", time.Since(start), err)
		}
	})
}

func TestMountRetention(t *testing.T) {
	const kind = kernelclient.KindCephFSMount
	copyHolder := kernelclient.Holder{MountPoints: []string{"/mount"}}
	extra := kernelclient.Holder{MountPoints: []string{"/mount", "/bind"}}
	live := kernelclient.Holder{ContainerID: "sut", MountPoints: []string{"/mount"}}
	victim := kernelclient.Resource{ID: "victim", Kind: kind, Outcome: kernelclient.OutcomeRetained}
	other := victim
	other.ID = "other"
	other.Holders = []kernelclient.Holder{copyHolder}
	inventory := &kernelclient.Inventory{Resources: []kernelclient.Resource{other, victim}}
	for _, tc := range []struct {
		name    string
		holders []kernelclient.Holder
		retry   bool
	}{
		{"copy", []kernelclient.Holder{copyHolder}, true},
		{"extra bind", []kernelclient.Holder{extra}, false},
		{"mixed", []kernelclient.Holder{copyHolder, live}, false},
		{"unknown", nil, false},
	} {
		inventory.Resources[1].Holders = tc.holders
		err := mountRetention(inventory, kind, victim.ID)
		if !errors.Is(err, kernelclient.ErrUnresolved) || onlyMountCopies(err, kind, victim.ID, "/mount") != tc.retry {
			t.Errorf("%s: got %v, want retention with retry=%t", tc.name, err, tc.retry)
		}
	}
	inventory.Resources[1].Outcome = kernelclient.OutcomeOrphaned
	if err := mountRetention(inventory, kind, victim.ID); err != nil {
		t.Fatalf("unrelated retention blocked the orphan: %v", err)
	}
}
