package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// The telegraf module sends line protocol to a receiver the test owns over
// UDP and TCP: every line carries the cluster's fsid, a new pool's writes
// appear under its native pool ID, an outage is only logged and loses its
// passes, a failover moves the sender, and disabling stops it.
func TestManagerTelegrafDelivery(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testManagerTelegrafDelivery(t)
}
