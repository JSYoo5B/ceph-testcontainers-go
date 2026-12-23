package ceph

import (
	"context"
	"errors"
	"time"
)

// Called before native allocation, without the topology owner held. A non-nil
// partial allocator remains owned even when reservation or its context fails.
func (c *Container) reserveTrackedHostPorts(ctx context.Context, count int) (*hostPortLease, error) {
	return c.reserveTrackedHostPortsWith(ctx, count, func(ctx context.Context, image, address string, count int, timeout time.Duration) (*hostPortLease, error) {
		return reserveHostPorts(ctx, image, address, count, timeout, c.startup.ownedLabel())
	})
}

// The callback seam is private; production always uses reserveHostPorts. The
// owner is obtained before the callback so termination cannot miss publication.
func (c *Container) reserveTrackedHostPortsWith(ctx context.Context, count int, reserve func(context.Context, string, string, int, time.Duration) (*hostPortLease, error)) (*hostPortLease, error) {
	if c == nil {
		return nil, invalid(errors.New("ceph cluster is unavailable"))
	}
	if err := c.lockTopology(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if c.closed {
		return nil, errClusterTerminated
	}
	// Do not gate the publication on ctx: the native allocator now exists.
	lease, err := reserveAndTrack(func(lease *hostPortLease) { c.portLeases.track(lease) }, func() (*hostPortLease, error) {
		return reserve(ctx, c.settings.essentialImage, c.staticFacts().PublicAddress, count, c.settings.startupTimeout)
	})
	return lease, errors.Join(err, ctx.Err())
}

// reserveAndTrack is the one reserve-and-track rule: it publishes through
// track whatever lease reserve returns, also with an error, because the
// allocator may exist then and Terminate must find it, and it refuses a
// reservation that returns neither a lease nor an error.
func reserveAndTrack(track func(*hostPortLease), reserve func() (*hostPortLease, error)) (*hostPortLease, error) {
	lease, err := reserve()
	track(lease)
	if lease == nil && err == nil {
		err = errors.New("host port reservation returned no lease")
	}
	return lease, err
}
