package ceph

import (
	"context"
	"errors"
	"testing"
	"time"
)

// Ownership admission keeps the caller's context: while the feature client's
// publication is blocked, cancelling the caller ends the lookup with its
// error instead of waiting for the publication or reporting a negative
// result.
func TestFaultOwnershipLookupEndsWithTheCallerContext(t *testing.T) {
	c := &Container{}
	c.toolkit.publishMu.Lock()
	released := false
	release := func() {
		if !released {
			released = true
			c.toolkit.publishMu.Unlock()
		}
	}
	defer release()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered := make(chan struct{})
	type lookup struct {
		owned bool
		err   error
	}
	done := make(chan lookup, 1)
	go func() {
		var result lookup
		err := faultHooks{}.WithTopology(ctx, c, func() error {
			close(entered)
			result.owned, result.err = faultHooks{}.Owns(ctx, c, "external-target")
			return nil
		})
		if result.err == nil {
			result.err = err
		}
		done <- result
	}()
	<-entered
	cancel()
	select {
	case result := <-done:
		if result.owned || !errors.Is(result.err, context.Canceled) {
			t.Fatalf("cancelled lookup reported owned=%v, err=%v", result.owned, result.err)
		}
	case <-time.After(5 * time.Second):
		release()
		<-done
		t.Fatal("ownership lookup waited for the blocked publication after cancellation")
	}
}

// A completed lookup reports an owned daemon, the owned feature client and an
// external container as such, without an error.
func TestFaultOwnershipLookupResults(t *testing.T) {
	daemon := &diagnosticsTestContainer{id: "first-mon"}
	client := &diagnosticsTestContainer{id: "feature-client"}
	c := &Container{Container: daemon}
	c.toolkit.publish(client)
	for id, want := range map[string]bool{"first-mon": true, "feature-client": true, "external-target": false} {
		var owned bool
		var lookupErr error
		if err := (faultHooks{}).WithTopology(t.Context(), c, func() error {
			owned, lookupErr = faultHooks{}.Owns(t.Context(), c, id)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if lookupErr != nil || owned != want {
			t.Errorf("%s: owned=%v, err=%v; want owned=%v", id, owned, lookupErr, want)
		}
	}
}
