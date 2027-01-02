package integration_test

import (
	"context"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// A 32 MiB RADOS read is held behind a frozen consumer: the OSD's send queue
// on that one connection stays full while the fixture's MON commands and the
// OSD's other sessions keep answering. Thawing the consumer delivers the exact
// bytes, and a fresh client reads them back.
func TestHeldNativeReply(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	h := holdReply(t, ctx, "drain")
	h.drain(t, ctx)
	h.verifyFresh(t, ctx)
}

// The same held reply is abandoned by killing the frozen consumer: the OSD
// drops the connection without delivering it, and a fresh client reads the
// unchanged bytes back.
func TestAbandonedHeldNativeReply(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	h := holdReply(t, ctx, "abandon")
	h.abandon(t, ctx)
	h.verifyFresh(t, ctx)
}
