package rgw

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mutation"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
)

// BucketQuotaOverrideHandle holds a single bucket quota change, including a
// possible partial application. Copies share restoration state. A refused
// change returns an inert handle. The bucket always remains caller-owned.
type BucketQuotaOverrideHandle struct {
	user  *User
	state *bucketQuotaState
}

type bucketQuotaState struct {
	id                BucketIdentity
	prior             Quota
	current, possible Quota
	command           mutation.Fence
	restored          atomic.Bool
	// displaced is the refusal of a confirmed outside edit, set once when
	// Restore released the override for it.
	displaced atomic.Pointer[error]
}

type bucketOverrides map[string]*bucketQuotaState

func (b bucketReader) overrides() bucketOverrides {
	return servicehook.Extension(b.g.Cluster(), "rgw.bucketquotas", func() any { return make(bucketOverrides) }).(bucketOverrides)
}

func (id BucketIdentity) quotaKey() string { return id.Tenant + "\x00" + id.Name + "\x00" + id.ID }

// OverrideBucketQuota replaces the individual policy of the instance
// identified by User.BucketStats. It leaves owner defaults and siblings
// alone. A disabled quota retains its limits and can expose owner defaults.
// Both the requested and prior positive byte limits must be KiB-aligned
// so the CLI can restore the original value exactly. An incompatible prior
// policy is refused before writing. Allow time for native cache propagation.
// Concurrent overrides of this instance are refused until restoration.
//
// Keep the returned handle even on error and call Restore with a fresh
// context. Readback checks each write, including apparently successful
// commands. Native writes select by name. Serialize external edits and
// deletion with the call and Restore, since a replacement or edit between
// verification and dispatch can still receive a write.
//
//purpose:condition
func (u *User) OverrideBucketQuota(ctx context.Context, id BucketIdentity, q Quota) (*BucketQuotaOverrideHandle, error) {
	h := &BucketQuotaOverrideHandle{user: u}
	if err := gwbase.CheckQuotaLimits(gwbase.Quota(q), "RGW bucket"); err != nil {
		return h, err
	}
	err := u.withBucket(ctx, id.Name, func(b bucketReader) error {
		stats, err := b.check(id)
		if err != nil {
			return err
		}
		if stats.Quota == nil {
			return errors.New("RGW bucket quota unavailable")
		}
		prior := *stats.Quota
		if err := gwbase.CheckQuotaLimits(gwbase.Quota(prior), "existing RGW bucket"); err != nil {
			return err
		}
		changes := b.overrides()
		if changes[id.quotaKey()] != nil {
			return servicehook.Invalid(errors.New("restore the existing RGW bucket quota override first"))
		}
		h.state = &bucketQuotaState{id: id, prior: prior, current: prior, possible: prior}
		changes[id.quotaKey()] = h.state
		return h.state.transition(b, stats, q)
	})
	return h, err
}

// Restore returns the same instance to its prior quota, including disabled
// limits. It refuses a changed owner, replacement or conflicting policy.
// A conflicting policy is an outside edit: the refusal, with
// ceph.ErrInvalidRequest, releases the override, so a new override of the
// instance is accepted, and every copy returns the same refusal.
// An outside write identical to a possible result is indistinguishable.
// Retry failures with a fresh context. A canceled write must finish first.
// A write that exited with an error has finished. If a transport failure, a
// signal or a timeout lost the terminal reply, ownership remains until
// cluster disposal.
// After success or a refusal before mutation Restore is a no-op.
//
//purpose:condition,lifetime
func (h *BucketQuotaOverrideHandle) Restore(ctx context.Context) error {
	if h == nil || h.state == nil || h.state.restored.Load() {
		return nil
	}
	s := h.state
	if refusal := s.displaced.Load(); refusal != nil {
		return *refusal
	}
	return h.user.withBucket(ctx, s.id.Name, func(b bucketReader) error {
		if s.restored.Load() {
			return nil
		}
		if refusal := s.displaced.Load(); refusal != nil {
			return *refusal
		}
		if err := s.command.Wait(b.ctx); err != nil {
			return err
		}
		changes := b.overrides()
		if changes[s.id.quotaKey()] != s {
			return servicehook.Invalid(errors.New("untracked RGW bucket quota override"))
		}
		stats, err := b.check(s.id)
		if err != nil {
			return err
		}
		if stats.Quota == nil {
			return errors.New("RGW bucket quota unavailable")
		}
		now := *stats.Quota
		if now != s.prior {
			if now != s.current && now != s.possible {
				refusal := servicehook.Invalid(errors.New("RGW bucket quota changed outside the override"))
				s.displaced.Store(&refusal)
				delete(changes, s.id.quotaKey())
				return refusal
			}
			if err := s.transition(b, stats, s.prior); err != nil {
				return err
			}
		}
		delete(changes, s.id.quotaKey())
		s.restored.Store(true)
		return nil
	})
}

func (s *bucketQuotaState) transition(b bucketReader, before BucketStats, to Quota) error {
	return gwbase.TransitionQuota(bucketQuotaSnapshot(before), gwbase.Quota(to), "bucket", b.selector(), func(old, next gwbase.Quota, args ...string) error {
		s.current, s.possible = Quota(old), Quota(next)
		if err := s.command.Record(b.g.MutateUser(b.ctx, b.user, args...)); err != nil {
			return fmt.Errorf("RGW bucket quota write failed, retain the restoration handle: %w", err)
		}
		return nil
	}, func() (gwbase.QuotaSnapshot, error) {
		stats, err := b.check(s.id)
		if err != nil {
			return gwbase.QuotaSnapshot{}, err
		}
		if stats.Quota == nil {
			return gwbase.QuotaSnapshot{}, errors.New("RGW bucket quota unavailable")
		}
		if *stats.Quota == s.possible {
			s.current = s.possible
		}
		return bucketQuotaSnapshot(stats), nil
	})
}

// Counters and shard counts may change independently during a quota write.
// The bucket identity is checked separately by bucketReader.check.
func bucketQuotaSnapshot(stats BucketStats) gwbase.QuotaSnapshot {
	return gwbase.QuotaSnapshot{Limits: gwbase.Quota(*stats.Quota), Policy: map[string]any{"placement_rule": stats.PlacementRule}}
}
