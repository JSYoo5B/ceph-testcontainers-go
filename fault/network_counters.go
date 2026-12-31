package fault

import (
	"context"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/netem"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
)

// networkCountersTimeout bounds one Counters read, including the replacement
// of a lost helper.
const networkCountersTimeout = time.Minute

// NetworkCounter names one statistic of a profile's netem qdisc.
type NetworkCounter string

const (
	// NetworkCounterPackets and the counters up to NetworkCounterRequeues
	// accumulate while the qdisc exists.
	NetworkCounterPackets    NetworkCounter = "packets"
	NetworkCounterBytes      NetworkCounter = "bytes"
	NetworkCounterDrops      NetworkCounter = "drops"
	NetworkCounterOverlimits NetworkCounter = "overlimits"
	NetworkCounterRequeues   NetworkCounter = "requeues"
	// NetworkCounterBacklog (bytes) and NetworkCounterQueueLength (packets)
	// are what waits in the queue at the read. They are never comparable.
	NetworkCounterBacklog     NetworkCounter = "backlog"
	NetworkCounterQueueLength NetworkCounter = "queue-length"
)

// NetworkCounterSample is one read of a lease's netem counters. It keeps the
// evidence that CheckComparable needs in private fields, bound when the read
// succeeded. Editing Status therefore changes neither Value nor the
// comparison. The zero value is an incomplete sample.
type NetworkCounterSample struct {
	// Status is what the same read reported.
	Status NetworkProfileStatus

	// lease and order identify a completed read. The lease pointer covers the
	// network namespace, the interface index, the qdisc handles and the peer
	// filters: they are fixed at apply, and each read checks them.
	lease    *NetworkProfileLease
	order    uint64
	gone     bool
	applied  bool
	counters netem.Counters
}

// Counters reads the counters of the profile's netem qdisc. With peers they
// are those of the selected child, not of the root that all traffic crosses.
//
// An interface that is gone or a hierarchy that is no longer the lease's own
// gives a sample without counters and no error: Status says which, and
// CheckComparable refuses it. A failed read returns an incomplete sample with
// the error. Like Status, Counters is refused with ceph.ErrInvalidRequest on a
// restored lease and on an Inbound lease, whose PeerLeases are read instead. A
// counter that tc omits or that is unreadable is unavailable, not an error.
// The read is bounded to one minute.
//
//purpose:observation
func (l *NetworkProfileLease) Counters(ctx context.Context) (NetworkCounterSample, error) {
	if l == nil {
		return NetworkCounterSample{}, unavailable("network profile")
	}
	ctx, cancel := context.WithTimeout(ctx, networkCountersTimeout)
	defer cancel()
	if err := lockMutex(ctx, &l.mu); err != nil {
		return NetworkCounterSample{}, err
	}
	defer l.mu.Unlock()
	status, err := l.observe(ctx)
	if err != nil {
		return NetworkCounterSample{}, err
	}
	l.samples++
	return NetworkCounterSample{Status: status, lease: l, order: l.samples, gone: status.Gone, applied: status.Applied, counters: status.state.Counters}, nil
}

// Value returns the counter and whether the kernel's report had it. A missing
// counter is never an observed zero.
//
//purpose:observation
func (s NetworkCounterSample) Value(counter NetworkCounter) (uint64, bool) {
	value, _ := s.counter(counter)
	return value.Value, value.Available
}

// counter selects a counter and reports whether it is cumulative.
func (s NetworkCounterSample) counter(name NetworkCounter) (value netem.Counter, cumulative bool) {
	switch name {
	case NetworkCounterPackets:
		return s.counters.Packets, true
	case NetworkCounterBytes:
		return s.counters.Bytes, true
	case NetworkCounterDrops:
		return s.counters.Drops, true
	case NetworkCounterOverlimits:
		return s.counters.Overlimits, true
	case NetworkCounterRequeues:
		return s.counters.Requeues, true
	case NetworkCounterBacklog:
		return s.counters.Backlog, false
	case NetworkCounterQueueLength:
		return s.counters.Qlen, false
	}
	return netem.Counter{}, false
}

// NetworkCounterMismatchReason says why two samples cannot be subtracted.
type NetworkCounterMismatchReason string

const (
	// NetworkCounterIncompleteSample is a sample whose read failed, or the
	// zero sample.
	NetworkCounterIncompleteSample NetworkCounterMismatchReason = "incomplete-sample"
	// NetworkCounterDifferentLease is a pair read from two leases, also when
	// both shaped the same interface.
	NetworkCounterDifferentLease NetworkCounterMismatchReason = "different-lease"
	// NetworkCounterReversedOrder is an earlier sample that was not read
	// before the later one.
	NetworkCounterReversedOrder NetworkCounterMismatchReason = "reversed-order"
	// NetworkCounterLostInterface is a sample read after the shaped interface
	// was gone.
	NetworkCounterLostInterface NetworkCounterMismatchReason = "lost-interface"
	// NetworkCounterChangedHierarchy is a sample whose qdiscs and filters were
	// not exactly the lease's own.
	NetworkCounterChangedHierarchy NetworkCounterMismatchReason = "changed-hierarchy"
	// NetworkCounterMissing is a sample whose report lacks the counter.
	NetworkCounterMissing NetworkCounterMismatchReason = "missing-counter"
	// NetworkCounterDecreased is a counter that went down: it was reset.
	NetworkCounterDecreased NetworkCounterMismatchReason = "decreased"
)

// NetworkCounterMismatchError explains why CheckComparable refused a pair.
type NetworkCounterMismatchError struct {
	Counter NetworkCounter
	Reason  NetworkCounterMismatchReason
	detail  string
}

// Error implements error.
func (e *NetworkCounterMismatchError) Error() string {
	return fmt.Sprintf("netem counter %s is not comparable (%s): %s", e.Counter, e.Reason, e.detail)
}

// CheckComparable returns nil when the counter of earlier can be subtracted
// from the counter of s: both were read, in that order, from the same lease
// while its own hierarchy was on the interface, and the counter is present in
// both and did not decrease. Equal values are comparable. Other counters may
// be missing. A replaced helper does not matter, because the qdisc and its
// counters survive it.
//
// Otherwise the error is a *NetworkCounterMismatchError. A counter that is
// not cumulative, or unknown, is refused with ceph.ErrInvalidRequest.
//
// Two reads cannot show every reset between them. If someone removed and
// recreated the same hierarchy, and the new counter has already passed the
// earlier value, the pair looks comparable. Keep other tc users off the
// interface during the interval.
//
// The test subtracts the values, chooses the interval and the threshold, and
// checks independent client or receiver evidence. A difference covers all
// selected peers and does not name a request. A difference in Drops does not
// tell configured Loss from a full queue.
//
//purpose:observation
func (s NetworkCounterSample) CheckComparable(earlier NetworkCounterSample, counter NetworkCounter) error {
	after, cumulative := s.counter(counter)
	if !cumulative {
		return nshelper.InvalidRequest("netem counter %q is not cumulative", string(counter))
	}
	before, _ := earlier.counter(counter)
	mismatch := func(reason NetworkCounterMismatchReason, format string, args ...any) error {
		return &NetworkCounterMismatchError{Counter: counter, Reason: reason, detail: fmt.Sprintf(format, args...)}
	}
	switch {
	case earlier.lease == nil || s.lease == nil:
		return mismatch(NetworkCounterIncompleteSample, "a sample has no completed read")
	case earlier.lease != s.lease:
		return mismatch(NetworkCounterDifferentLease, "the samples were read from different leases")
	case earlier.order >= s.order:
		return mismatch(NetworkCounterReversedOrder, "the earlier sample is read %d of the lease and the later one read %d", earlier.order, s.order)
	case earlier.gone || s.gone:
		return mismatch(NetworkCounterLostInterface, "the shaped interface was gone at a read")
	case !earlier.applied || !s.applied:
		return mismatch(NetworkCounterChangedHierarchy, "the lease's qdiscs and filters were not intact at a read")
	case !before.Available || !after.Available:
		return mismatch(NetworkCounterMissing, "present in the earlier sample: %t, in the later one: %t", before.Available, after.Available)
	case after.Value < before.Value:
		return mismatch(NetworkCounterDecreased, "it went from %d to %d", before.Value, after.Value)
	}
	return nil
}
