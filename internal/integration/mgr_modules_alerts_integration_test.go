package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// The alerts module mails health changes to an SMTP receiver the test owns:
// a baseline on every start, a transport control, a change and its
// clearance, a change lost while the receiver is down, an authentication
// refusal and its restoration, and the promoted manager after a failover.
func TestManagerAlertsSMTPDelivery(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testManagerAlertsDelivery(t)
}
