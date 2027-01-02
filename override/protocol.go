package override

import (
	"context"
	"errors"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mutation"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/overridehook"
)

// protocol names one override kind and how the shared steps admit it.
type protocol struct {
	kind overridehook.Kind
	// subject names the override in the errors of a handle.
	subject string
	// ownSession leaves admission to a native session that the kind opens
	// itself. Application then skips the readiness check, Restore returns a
	// canceled context before anything else, and restoration checks tracking
	// only after the last recorded step settles.
	ownSession bool
}

func (p protocol) unavailable() error { return errors.New(p.subject + " override is unavailable") }

func (p protocol) untracked() error {
	return errors.New(p.subject + " override is not tracked by this cluster")
}

// application is one requested override of a kind.
type application[H any] struct {
	protocol
	// key is what the kind reserves in the cluster's registry.
	key string
	// refuse returns the handle of a call that changed nothing.
	refuse func(error) (*H, error)
	// capture reads and validates the baseline and returns the handle that
	// holds the given lifecycle. Its write callback compares, records every
	// native step on the handle's fence and verifies readback.
	capture func(context.Context, lifecycle) (*H, func() error, error)
}

// apply runs applyLocked with the cluster mutex held.
func (a application[H]) apply(ctx context.Context, c *ceph.Container) (*H, error) {
	var handle *H
	var err error
	if lockErr := overridehook.WithTopology(ctx, c, func() error { handle, err = a.applyLocked(ctx, c); return nil }); lockErr != nil {
		return a.refuse(lockErr)
	}
	return handle, err
}

// applyLocked reserves the key and applies one override. Even a no-op holds
// the reservation until Restore confirms the baseline.
func (a application[H]) applyLocked(ctx context.Context, c *ceph.Container) (*H, error) {
	if !a.ownSession {
		if err := overridehook.Ready(c); err != nil {
			return a.refuse(err)
		}
	}
	token, err := overridehook.Reserve(ctx, c, a.kind, a.key)
	if err != nil {
		return a.refuse(err)
	}
	ctx, cancel := operationDeadline(ctx, c)
	defer cancel()
	h, write, err := a.capture(ctx, lifecycle{protocol: a.protocol, token: token})
	if err != nil {
		overridehook.Settle(c, token, nil)
		return a.refuse(err)
	}
	overridehook.Settle(c, token, h)
	return h, write()
}

// lifecycle belongs to one shared handle state. Only protocol and refused are
// read outside the topology lock, and they are immutable after construction.
type lifecycle struct {
	protocol
	token    overridehook.Token
	refused  error
	restored bool
	command  mutation.Fence
}

// readback keeps a failed write visible even when a fresh observation succeeds.
func (l *lifecycle) readback(ctx context.Context, bound time.Duration, writeErr error, read func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bound)
	defer cancel()
	if err := l.command.Wait(ctx); err != nil {
		return errors.Join(writeErr, err)
	}
	return errors.Join(writeErr, read(ctx))
}

// bound returns l, which keeps the protocol that it was made with. A nil l, or
// one that no call of this package made, has none and owns nothing. It gets a
// lifecycle of kind p, so that its refusal names the kind.
func (p protocol) bound(l *lifecycle) *lifecycle {
	if l == nil {
		return &lifecycle{protocol: p}
	}
	if l.protocol == (protocol{}) {
		return &lifecycle{protocol: p, token: l.token}
	}
	return l
}

// restore runs restoreLocked with the cluster mutex held. The handle of a
// refused call owns nothing and returns nil without the lock.
func (l *lifecycle) restore(ctx context.Context, c *ceph.Container, reconcile func(context.Context, *ceph.Container) error) error {
	if l.refused != nil {
		return nil
	}
	if l.ownSession && ctx.Err() != nil {
		return ctx.Err()
	}
	if c == nil {
		return l.unavailable()
	}
	return overridehook.WithTopology(ctx, c, func() error { return l.restoreLocked(ctx, c, reconcile) })
}

// restoreLocked keeps ownership until reconcile confirms the prior state.
// A kind with its own session settles its last step before checking tracking
// and session identity.
func (l *lifecycle) restoreLocked(ctx context.Context, c *ceph.Container, reconcile func(context.Context, *ceph.Container) error) error {
	if l.restored {
		return nil
	}
	if !l.ownSession {
		if err := overridehook.Ready(c); err != nil {
			return err
		}
		if !overridehook.Tracks(c, l.token) {
			return l.untracked()
		}
	}
	ctx, cancel := operationDeadline(ctx, c)
	defer cancel()
	if err := l.command.Wait(ctx); err != nil {
		return err
	}
	if l.ownSession && !overridehook.Tracks(c, l.token) {
		return l.untracked()
	}
	if err := reconcile(ctx, c); err != nil {
		return err
	}
	l.restored = true
	overridehook.Release(c, l.token)
	return nil
}
