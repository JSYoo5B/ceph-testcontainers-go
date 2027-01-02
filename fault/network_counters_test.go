package fault

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/testcontainers/testcontainers-go"
)

// report makes the model's tc print these members for the netem qdisc, the
// selected child with peers. A nil value removes the member; the raw text
// null prints JSON null.
func (n *fakeNetem) report(members map[string]any) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.editQdiscs = func(qdiscs []map[string]any) {
		for _, qdisc := range qdiscs {
			if qdisc["kind"] != "netem" {
				continue
			}
			for name, value := range members {
				if value == nil {
					delete(qdisc, name)
				} else {
					qdisc[name] = value
				}
			}
		}
	}
}

func countersLease(t *testing.T, netem *fakeNetem, profile NetworkProfile) *NetworkProfileLease {
	t.Helper()
	cluster, osd := profileCluster(netem)
	lease, err := cluster.ApplyNetworkProfile(t.Context(), osd, profile)
	if err != nil {
		t.Fatal(err)
	}
	return lease
}

func sample(t *testing.T, lease *NetworkProfileLease) NetworkCounterSample {
	t.Helper()
	read, err := lease.Counters(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return read
}

// wantMismatch requires exactly reason, or a comparable pair for "".
func wantMismatch(t *testing.T, later, earlier NetworkCounterSample, counter NetworkCounter, reason NetworkCounterMismatchReason) {
	t.Helper()
	err := later.CheckComparable(earlier, counter)
	mismatch, _ := errors.AsType[*NetworkCounterMismatchError](err)
	switch {
	case reason == "" && err != nil:
		t.Fatalf("%s is not comparable: %v", counter, err)
	case reason != "" && (mismatch == nil || mismatch.Reason != reason || mismatch.Counter != counter):
		t.Fatalf("%s: %v, want %s", counter, err, reason)
	}
}

func TestNetworkCountersCompareObservedValues(t *testing.T) {
	null := json.RawMessage("null")
	for name, tc := range map[string]struct {
		before, after map[string]any
		reason        NetworkCounterMismatchReason
	}{
		"unchanged":                    {before: map[string]any{"packets": 90}, after: map[string]any{"packets": 90}},
		"observed zero":                {before: map[string]any{"packets": 0}, after: map[string]any{"packets": 0}},
		"increase":                     {before: map[string]any{"packets": 90}, after: map[string]any{"packets": 94}},
		"reset":                        {before: map[string]any{"packets": 90}, after: map[string]any{"packets": 4}, reason: NetworkCounterDecreased},
		"omitted first":                {before: map[string]any{"packets": nil}, after: map[string]any{"packets": 90}, reason: NetworkCounterMissing},
		"null first":                   {before: map[string]any{"packets": null}, after: map[string]any{"packets": 90}, reason: NetworkCounterMissing},
		"null last":                    {before: map[string]any{"packets": 0}, after: map[string]any{"packets": null}, reason: NetworkCounterMissing},
		"malformed first":              {before: map[string]any{"packets": "many"}, after: map[string]any{"packets": 90}, reason: NetworkCounterMissing},
		"unrelated counter is missing": {before: map[string]any{"packets": 90, "requeues": nil}, after: map[string]any{"packets": 91, "requeues": null}},
	} {
		t.Run(name, func(t *testing.T) {
			netem := newFakeNetem()
			lease := countersLease(t, netem, testDelay)
			netem.report(tc.before)
			before := sample(t, lease)
			netem.report(tc.after)
			after := sample(t, lease)
			wantMismatch(t, after, before, NetworkCounterPackets, tc.reason)
			// Missing statistics do not decide who owns the qdisc.
			if err := lease.Restore(t.Context()); err != nil || netem.root("osd-0") != nil {
				t.Fatalf("Restore depends on the statistics: %v", err)
			}
		})
	}
}

func TestNetworkCounterValueTellsAbsenceFromZero(t *testing.T) {
	netem := newFakeNetem()
	lease := countersLease(t, netem, testDelay)
	netem.report(map[string]any{"packets": 0, "bytes": nil, "drops": json.RawMessage("null"), "overlimits": 3, "requeues": -1, "backlog": 9000, "qlen": 6})
	read := sample(t, lease)
	for counter, want := range map[NetworkCounter]struct {
		value   uint64
		present bool
	}{
		NetworkCounterPackets: {0, true}, NetworkCounterBytes: {}, NetworkCounterDrops: {}, NetworkCounterOverlimits: {3, true},
		NetworkCounterRequeues: {}, NetworkCounterBacklog: {9000, true}, NetworkCounterQueueLength: {6, true}, "unknown": {},
	} {
		if value, present := read.Value(counter); value != want.value || present != want.present {
			t.Errorf("%s: %d, %t, want %+v", counter, value, present, want)
		}
	}
	// Status has no way to report an unreadable counter, so it still fails.
	if _, err := lease.Status(t.Context()); err == nil {
		t.Fatal("Status read a malformed counter as zero")
	}
	for _, counter := range []NetworkCounter{NetworkCounterBacklog, NetworkCounterQueueLength, "unknown"} {
		if err := sample(t, lease).CheckComparable(read, counter); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s was compared as a cumulative counter: %v", counter, err)
		}
	}
}

// The root of a peer selection counts all traffic; only the child's counters
// are the profile's.
func TestNetworkCountersReadTheSelectedChild(t *testing.T) {
	netem := newFakeNetem()
	lease := countersLease(t, netem, peerDelay)
	netem.report(map[string]any{"packets": 90})
	before := sample(t, lease)
	after := sample(t, lease)
	if first, last := rootPackets(t, before), rootPackets(t, after); last <= first {
		t.Fatalf("the root is not a control: %d then %d packets", first, last)
	}
	wantMismatch(t, after, before, NetworkCounterPackets, "")
	if value, present := after.Value(NetworkCounterPackets); !present || value != 90 {
		t.Fatalf("selected child: %d, %t", value, present)
	}
	netem.report(map[string]any{"packets": nil})
	wantMismatch(t, sample(t, lease), after, NetworkCounterPackets, NetworkCounterMissing)
}

func rootPackets(t *testing.T, read NetworkCounterSample) uint64 {
	t.Helper()
	var qdiscs []struct {
		Root    bool   `json:"root"`
		Packets uint64 `json:"packets"`
	}
	if err := json.Unmarshal(read.Status.Qdiscs, &qdiscs); err != nil || len(qdiscs) == 0 || !qdiscs[0].Root {
		t.Fatalf("qdiscs %s: %v", read.Status.Qdiscs, err)
	}
	return qdiscs[0].Packets
}

func TestNetworkCountersBindTheLeaseAndOrder(t *testing.T) {
	netem := newFakeNetem()
	cluster, osd := profileCluster(netem)
	netem.report(map[string]any{"packets": 90})
	first, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
	if err != nil {
		t.Fatal(err)
	}
	before, stale := sample(t, first), sample(t, first)
	wantMismatch(t, before, stale, NetworkCounterPackets, NetworkCounterReversedOrder)
	wantMismatch(t, before, before, NetworkCounterPackets, NetworkCounterReversedOrder)
	wantMismatch(t, before, NetworkCounterSample{}, NetworkCounterPackets, NetworkCounterIncompleteSample)
	wantMismatch(t, NetworkCounterSample{Status: before.Status}, before, NetworkCounterPackets, NetworkCounterIncompleteSample)

	if err := first.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if read, err := first.Counters(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || read.CheckComparable(before, NetworkCounterPackets) == nil {
		t.Fatalf("a restored lease was sampled: %v", err)
	}
	// Both reads were complete before the restore, so they stay comparable.
	wantMismatch(t, stale, before, NetworkCounterPackets, "")

	second, err := cluster.ApplyNetworkProfile(t.Context(), osd, testDelay)
	if err != nil {
		t.Fatal(err)
	}
	reapplied := sample(t, second)
	wantMismatch(t, reapplied, stale, NetworkCounterPackets, NetworkCounterDifferentLease)
	// Neither the reported state nor the lease's exported fields can make the
	// samples of two leases comparable.
	reapplied.Status = stale.Status
	second.Interface, second.InterfaceIndex, second.Namespace = first.Interface, first.InterfaceIndex, first.Namespace
	wantMismatch(t, reapplied, stale, NetworkCounterPackets, NetworkCounterDifferentLease)
	if err := second.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// A new helper in the same namespace reads the same qdisc. A reconnect gives
// the same name and address to another interface.
func TestNetworkCountersFollowTheInterfaceNotTheHelper(t *testing.T) {
	netem := newFakeNetem()
	lease := countersLease(t, netem, testDelay)
	netem.report(map[string]any{"packets": 90})
	before := sample(t, lease)
	netem.mu.Lock()
	lease.helper.(*fakeNetemHelper).removed = true
	netem.mu.Unlock()
	replaced := sample(t, lease)
	wantMismatch(t, replaced, before, NetworkCounterPackets, "")

	netem.mu.Lock()
	links := netem.targets["osd-0"].namespace.links
	links[1] = &fakeLink{name: links[1].name, index: links[1].index + 100, mac: links[1].mac, address: links[1].address, root: links[1].root}
	netem.mu.Unlock()
	reconnected := sample(t, lease)
	if !reconnected.Status.Gone {
		t.Fatalf("another interface was sampled: %+v", reconnected.Status)
	}
	wantMismatch(t, reconnected, replaced, NetworkCounterPackets, NetworkCounterLostInterface)
}

func TestNetworkCountersRefuseAChangedHierarchyAndAFailedRead(t *testing.T) {
	netem := newFakeNetem()
	lease := countersLease(t, netem, peerDelay)
	netem.report(map[string]any{"packets": 90})
	before := sample(t, lease)
	link := netem.eth0("osd-0")
	netem.mu.Lock()
	filters := link.filters
	link.filters = nil
	netem.mu.Unlock()
	changed := sample(t, lease)
	// The root still has the lease's handle.
	if changed.Status.RootHandle != before.Status.RootHandle {
		t.Fatalf("root %s, want %s", changed.Status.RootHandle, before.Status.RootHandle)
	}
	wantMismatch(t, changed, before, NetworkCounterPackets, NetworkCounterChangedHierarchy)
	netem.mu.Lock()
	link.filters = filters
	netem.mu.Unlock()

	lease.backend = failingRead{netem}
	failed, err := lease.Counters(t.Context())
	if err == nil {
		t.Fatal("a failed read returned a sample")
	}
	wantMismatch(t, failed, before, NetworkCounterPackets, NetworkCounterIncompleteSample)
	lease.backend = netem
	wantMismatch(t, sample(t, lease), before, NetworkCounterPackets, "")

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := lease.Counters(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled read: %v", err)
	}
}

// failingRead loses the reply of every helper command.
type failingRead struct{ *fakeNetem }

func (failingRead) run(context.Context, testcontainers.Container, string, ...string) (supervised.Report, error) {
	return supervised.Report{}, errors.New("lost reply")
}

func TestNetworkCountersRefuseUnavailableLeases(t *testing.T) {
	var missing *NetworkProfileLease
	if _, err := missing.Counters(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("nil lease: %v", err)
	}
	if _, err := (&NetworkProfileLease{}).Counters(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("a lease without its own endpoint: %v", err)
	}
}
