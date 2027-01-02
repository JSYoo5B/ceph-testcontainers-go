package ceph

import (
	"context"
	"errors"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/testcontainers/testcontainers-go"
)

// lockTopologyStep admits one topology step in the order of composition rule
// 6: the context, then the topology lock, then a terminated cluster. On
// success the caller owns c.mu.Unlock; on error nothing is held.
func (c *Container) lockTopologyStep(ctx context.Context) error {
	if err := c.lockTopology(ctx); err != nil {
		return err
	}
	if c.closed {
		c.mu.Unlock()
		return errClusterTerminated
	}
	return nil
}

// Unlike Mutex.Lock, waiting for serialized topology work must respect the
// caller's deadline. The caller owns Unlock after this helper succeeds.
func (c *Container) lockTopology(ctx context.Context) error {
	return clusterutil.LockMutex(ctx, &c.mu)
}

// pollCluster admits each observation under the topology lock but leaves
// the lock free during the query, including while Terminate stops daemons.
// Poll retries all errors, so signal termination separately from query errors.
func (c *Container) pollCluster(ctx context.Context, observe func() (bool, error)) error {
	var stopped error
	err := clusterutil.Poll(ctx, func() (bool, error) {
		if stopped = c.lockTopologyStep(ctx); stopped != nil {
			return true, nil
		}
		c.mu.Unlock()
		done, err := observe()
		// Terminate closes native admission before taking the topology
		// lock. A late ready reply must not outlive that decision.
		if c.native.calls.isClosed() {
			stopped = errClusterTerminated
			return true, nil
		}
		return done, err
	})
	if err != nil {
		return err
	}
	return stopped
}

func (c *Container) poolPolicyReady() error {
	return c.policyReady(func() (testcontainers.Container, error) { return c.conn().cliContainer(), nil })
}

// waitPolicyReady is poolPolicyReady for a wait: selecting the control
// container honours ctx. The caller holds c.mu.
func (c *Container) waitPolicyReady(ctx context.Context) error {
	return c.policyReady(func() (testcontainers.Container, error) { return c.conn().controlContainer(ctx) })
}

// policyReady is the one readiness rule of pool and policy operations: the
// cluster is not terminated and control selects a control container.
func (c *Container) policyReady(control func() (testcontainers.Container, error)) error {
	if c.closed {
		return errClusterTerminated
	}
	ctr, err := control()
	if err != nil {
		return err
	}
	if ctr == nil {
		return errControlUnavailable
	}
	return nil
}

// lockedRead runs read under the topology lock once the pool policy is
// ready, bounded by the startup timeout, when the cluster has one, as well as
// ctx.
func lockedRead[T any](ctx context.Context, c *Container, read func(context.Context) (T, error)) (T, error) {
	var zero T
	if err := c.lockTopology(ctx); err != nil {
		return zero, err
	}
	defer c.mu.Unlock()
	if err := c.poolPolicyReady(); err != nil {
		return zero, err
	}
	if c.settings.startupTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, c.settings.startupTimeout)
		defer cancel()
	}
	return read(ctx)
}

// waitEnded reports whether ctx has ended or its deadline has passed. An attempt
// that applies the deadline itself, such as a socket read, can fail before the
// timer of ctx runs, when ctx.Err is still nil.
func waitEnded(ctx context.Context) bool {
	deadline, bounded := ctx.Deadline()
	return ctx.Err() != nil || bounded && !time.Now().Before(deadline)
}

// lockedPoll calls attempt every half second, bounded by the startup timeout
// as well as ctx, each time under the topology lock once waitPolicyReady
// admits it; the lock is released before the wait. attempt reports done, a
// retry error that the next attempt may clear, or a fatal error that ends
// the poll. A policy refusal ends it too unless ctx has ended; the retry
// errors of the last attempts join the context's error.
func (c *Container) lockedPoll(ctx context.Context, attempt func(context.Context) (done bool, retry, fatal error)) error {
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	var last error
	for {
		if err := c.lockTopology(ctx); err != nil {
			return errors.Join(err, last)
		}
		if err := c.waitPolicyReady(ctx); err != nil {
			c.mu.Unlock()
			if ctx.Err() != nil {
				return errors.Join(ctx.Err(), last, err)
			}
			return err
		}
		if err := ctx.Err(); err != nil {
			c.mu.Unlock()
			return errors.Join(err, last)
		}
		done, retry, fatal := attempt(ctx)
		c.mu.Unlock()
		if fatal != nil {
			return fatal
		}
		// An attempt that ended with ctx reports no success, also with a
		// valid late reply. Its error joins the one of the attempt before,
		// because a command that the ending context canceled can hide why
		// the poll failed, and the native cause it kept can explain it.
		if err := ctx.Err(); err != nil {
			return errors.Join(err, last, retry)
		}
		if done && retry == nil {
			return nil
		}
		if retry != nil {
			last = retry
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), last)
		case <-ticker.C:
		}
	}
}
