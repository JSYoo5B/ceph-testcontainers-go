package override

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
)

func fence(t *testing.T, c *ceph.Container) *BlocklistHandle {
	t.Helper()
	handle, err := AddBlocklist(t.Context(), c, blocklistTestAddress, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	return handle
}

// wantUnknown requires an error with text that carries no comparison and
// matches target, unless target is nil.
func wantUnknown(t *testing.T, ctx context.Context, handle *BlocklistHandle, target error, text string) {
	t.Helper()
	status, err := handle.Status(ctx)
	if err == nil || status != (BlocklistStatus{}) || target != nil && !errors.Is(err, target) || !strings.Contains(err.Error(), text) {
		t.Fatalf("status %+v, %v; want %v with %q", status, err, target, text)
	}
}

func TestBlocklistStatusComparesTheExactEntry(t *testing.T) {
	c, native := newBlocklistFixture(t)
	handle := fence(t, c)
	original := native.entries[blocklistTestAddress]
	status, err := handle.Status(t.Context())
	if err != nil || status.State != BlocklistEntryUnchanged || !status.OriginalUntil.Equal(original) || !status.CurrentUntil.Equal(original) {
		t.Fatalf("held entry: %+v, %v", status, err)
	}

	// Another nonce and a range that covers the address are not the entry.
	delete(native.entries, blocklistTestAddress)
	native.entries["192.0.2.7:0/5678"] = original
	native.ranges = append(native.ranges, map[string]string{"range": "192.0.2.0:0/24", "until": original.Format("2006-01-02T15:04:05.999999-0700")})
	status, err = handle.Status(t.Context())
	if err != nil || status.State != BlocklistEntryAbsent || !status.OriginalUntil.Equal(original) || !status.CurrentUntil.IsZero() {
		t.Fatalf("absent entry: %+v, %v", status, err)
	}
	if held(c)[blocklistTestAddress] != handle || handle.state.restored {
		t.Fatal("observing absence released the reservation")
	}

	renewed := original.Add(time.Hour)
	native.entries[blocklistTestAddress] = renewed
	status, err = handle.Status(t.Context())
	if err != nil || status.State != BlocklistEntryChanged || !status.OriginalUntil.Equal(original) || !status.CurrentUntil.Equal(renewed) {
		t.Fatalf("renewed entry: %+v, %v", status, err)
	}
	// The observation does not turn the outside entry into the handle's own.
	if err := handle.Restore(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || native.removals != 0 || !native.entries[blocklistTestAddress].Equal(renewed) {
		t.Fatalf("Restore after observing a renewal: %v", err)
	}
	if status, err := handle.Status(t.Context()); err != nil || status.State != BlocklistEntryChanged {
		t.Fatalf("status after the refused Restore: %+v, %v", status, err)
	}
	delete(native.entries, blocklistTestAddress)
	if err := handle.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestBlocklistStatusNeedsTheOriginalReadback(t *testing.T) {
	// The add failed, but its readback captured the entry.
	c, native := newBlocklistFixture(t)
	native.loseAdd = true
	handle, err := AddBlocklist(t.Context(), c, blocklistTestAddress, time.Minute)
	if err == nil {
		t.Fatal("a failed add was accepted")
	}
	if status, err := handle.Status(t.Context()); err != nil || status.State != BlocklistEntryUnchanged {
		t.Fatalf("captured entry of a failed add: %+v, %v", status, err)
	}

	// The add succeeded, but its readback was lost.
	c, native = newBlocklistFixture(t)
	native.failReadAfterAdd = true
	handle, err = AddBlocklist(t.Context(), c, blocklistTestAddress, time.Minute)
	if err == nil {
		t.Fatal("a lost readback was accepted")
	}
	wantUnknown(t, t.Context(), handle, nil, "no original expiration")
	delete(native.entries, blocklistTestAddress)
	wantUnknown(t, t.Context(), handle, nil, "no original expiration")
	if held(c)[blocklistTestAddress] != handle || handle.state.known {
		t.Fatal("the observation changed the uncertain ownership")
	}
}

func TestBlocklistStatusFailedReadsEstablishNothing(t *testing.T) {
	c, native := newBlocklistFixture(t)
	handle := fence(t, c)
	native.failNextRead = true
	wantUnknown(t, t.Context(), handle, nil, "lost readback")

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	wantUnknown(t, canceled, handle, context.Canceled, "canceled")

	ranges := native.ranges
	native.ranges = []map[string]string{{"range": "198.51.100.0:0/24", "until": "soon"}}
	wantUnknown(t, t.Context(), handle, nil, "")
	native.ranges = ranges
	if status, err := handle.Status(t.Context()); err != nil || status.State != BlocklistEntryUnchanged {
		t.Fatalf("status after the failed reads: %+v, %v", status, err)
	}

	testhelper.TestSetClosed(c, true)
	commands := native.commands
	wantUnknown(t, t.Context(), handle, terminatedError(t, c), "")
	if native.commands != commands {
		t.Fatal("a terminated cluster was read")
	}
}

// A canceled add may still reach the MON: until it settles, the listing
// proves neither absence nor a match.
func TestBlocklistStatusWaitsForAnUnsettledAdd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, native := newBlocklistFixture(t)
		delayed := &delayedMutation{Container: native, match: []string{"osd", "blocklist", "add"}, started: make(chan struct{}), release: make(chan struct{})}
		testhelper.TestSetStartupTimeout(c, 20*time.Second)
		testhelper.TestSetControlPlane(c, delayed)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go func() { <-delayed.started; cancel() }()
		type outcome struct {
			handle *BlocklistHandle
			err    error
		}
		added := make(chan outcome, 1)
		go func() {
			handle, err := AddBlocklist(ctx, c, blocklistTestAddress, time.Minute)
			added <- outcome{handle, err}
		}()
		result := <-added
		if !errors.Is(result.err, context.Canceled) {
			t.Fatalf("canceled add: %v", result.err)
		}
		short, stop := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer stop()
		wantUnknown(t, short, result.handle, context.DeadlineExceeded, "")
		close(delayed.release)
		testhelper.TestSetControlPlane(c, native)
		wantUnknown(t, t.Context(), result.handle, nil, "no original expiration")
		if held(c)[blocklistTestAddress] != result.handle {
			t.Fatal("the observation released the reservation")
		}
	})
}

func TestBlocklistStatusOfHandlesWithoutAnEntry(t *testing.T) {
	c, native := newBlocklistFixture(t)
	handle := fence(t, c)
	copied := *handle
	refused, err := AddBlocklist(t.Context(), c, blocklistTestAddress, time.Minute)
	if err == nil {
		t.Fatal("overlap accepted")
	}
	commands := native.commands
	wantUnknown(t, t.Context(), refused, ceph.ErrInvalidRequest, "not applied")
	var missing *BlocklistHandle
	wantUnknown(t, t.Context(), missing, nil, "unavailable")
	wantUnknown(t, t.Context(), &BlocklistHandle{}, nil, "unavailable")
	forged := &BlocklistHandle{owner: c, address: handle.address, state: &blocklistState{until: handle.state.until, known: true}}
	wantUnknown(t, t.Context(), forged, nil, "not tracked")

	if native.commands != commands {
		t.Fatal("a handle without an entry read the cluster")
	}
	if err := handle.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	// A new entry on the same address does not revive the old copies.
	successor := fence(t, c)
	for _, old := range []*BlocklistHandle{handle, &copied} {
		wantUnknown(t, t.Context(), old, ceph.ErrInvalidRequest, "was restored")
	}
	if status, err := successor.Status(t.Context()); err != nil || status.State != BlocklistEntryUnchanged {
		t.Fatalf("successor: %+v, %v", status, err)
	}
}

// Run with the race detector: a copy that reads during a Restore sees the
// entry either held or restored, never absent.
func TestBlocklistStatusOfACopyDuringRestore(t *testing.T) {
	c, _ := newBlocklistFixture(t)
	for range 20 {
		handle := fence(t, c)
		copied := *handle
		var group sync.WaitGroup
		group.Go(func() {
			status, err := copied.Status(t.Context())
			if err == nil && status.State != BlocklistEntryUnchanged || err != nil && !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Errorf("status during Restore: %+v, %v", status, err)
			}
		})
		if err := handle.Restore(t.Context()); err != nil {
			t.Error(err)
		}
		group.Wait()
	}
}
