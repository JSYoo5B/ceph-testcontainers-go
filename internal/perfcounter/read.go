// Package perfcounter samples mirror daemons through their owned sockets.
package perfcounter

import (
	"context"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/testcontainers/testcontainers-go"
)

// Read uses the same supervisor and command ownership as mirror status.
func Read(ctx context.Context, ctr testcontainers.Container, daemon, socket, group string) (ceph.CounterSnapshot, error) {
	return servicehook.Counters(ctx, ctr, daemon, group, func(ctx context.Context, args ...string) ([]byte, error) {
		return multicluster.Exec(ctx, ctr, append([]string{"ceph", "--admin-daemon", socket}, args...)...)
	})
}

// ReadCollection reads one exact named perf collection on the receiver.
func ReadCollection(ctx context.Context, ctr testcontainers.Container, daemon, socket, group string) (ceph.CounterSnapshot, error) {
	return servicehook.PerfCollection(ctx, ctr, daemon, group, func(ctx context.Context, args ...string) ([]byte, error) {
		return multicluster.Exec(ctx, ctr, append([]string{"ceph", "--admin-daemon", socket}, args...)...)
	})
}
