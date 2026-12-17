package override

import (
	"context"
	"errors"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mutation"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/overridehook"
)

type refusal[H any] func(error) (*H, error)

func applyOverride[H any](ctx context.Context, c *ceph.Container, refuse refusal[H], locked func() (*H, error)) (*H, error) {
	var handle *H
	var err error
	if lockErr := overridehook.WithTopology(ctx, c, func() error { handle, err = locked(); return nil }); lockErr != nil {
		return refuse(lockErr)
	}
	return handle, err
}

// capture reads and validates the baseline. Its write callback compares,
// records every native step on the handle's fence and verifies readback.
// Even a no-op holds the reservation until Restore confirms the baseline.
func applyLocked[H any](ctx context.Context, c *ceph.Container, kind overridehook.Kind, key string, refuse refusal[H], capture func(context.Context, overridehook.Token) (*H, func() error, error)) (*H, error) {
	if kind != overridehook.FullRatios { // OpenFullRatios admits its own session.
		if err := overridehook.Ready(c); err != nil {
			return refuse(err)
		}
	}
	token, err := overridehook.Reserve(ctx, c, kind, key)
	if err != nil {
		return refuse(err)
	}
	ctx, cancel := operationDeadline(ctx, c)
	defer cancel()
	h, write, err := capture(ctx, token)
	if err != nil {
		_, _ = overridehook.Settle(c, token, nil)
		return refuse(err)
	}
	_, _ = overridehook.Settle(c, token, h)
	return h, write()
}

// lifecycle belongs to one shared handle state. Only refused is read
// outside the topology lock, and it is immutable after construction.
type lifecycle struct {
	token    overridehook.Token
	refused  error
	restored bool
	command  mutation.Fence
}

func (l *lifecycle) restore(ctx context.Context, c *ceph.Container, kind overridehook.Kind, subject string, locked func(context.Context, *ceph.Container) error) error {
	if l != nil && l.refused != nil {
		return nil
	}
	if kind == overridehook.FullRatios && ctx.Err() != nil {
		return ctx.Err()
	}
	if l == nil || c == nil {
		return errors.New(subject + " override is unavailable")
	}
	return overridehook.WithTopology(ctx, c, func() error { return locked(ctx, c) })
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

// restoreLocked keeps ownership until reconciliation confirms the prior state.
// Full ratios settle their last step before checking tracking and session identity.
func (l *lifecycle) restoreLocked(ctx context.Context, c *ceph.Container, subject string, kind overridehook.Kind, reconcile func(context.Context) error) error {
	session := kind == overridehook.FullRatios
	if l.restored {
		return nil
	}
	untracked := func() error { return errors.New(subject + " override is not tracked by this cluster") }
	if !session {
		if err := overridehook.Ready(c); err != nil {
			return err
		}
		if !overridehook.Tracks(c, l.token) {
			return untracked()
		}
	}
	ctx, cancel := operationDeadline(ctx, c)
	defer cancel()
	if err := l.command.Wait(ctx); err != nil {
		return err
	}
	if session && !overridehook.Tracks(c, l.token) {
		return untracked()
	}
	if err := reconcile(ctx); err != nil {
		return err
	}
	l.restored = true
	overridehook.Release(c, l.token)
	return nil
}
