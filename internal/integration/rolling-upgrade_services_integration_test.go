package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestRollingUpgradeWithServices keeps a filesystem, a gateway and an RBD image
// in use while TestRollingUpgradeSquidToTentacle's upgrade runs under them. The
// MDS and the gateway stay on the older release until the OSDs have moved, and
// move last. After every step a client of each release writes and reads back
// files, RBD ranges and RADOS objects, so the newer client also works on the
// older cluster. Every client connection is new: a session kept open over the
// MDS change is not covered.
//
// No operation moves a gateway outside multisite. The test removes the old one
// and starts the new one, so S3 is down in between.
func TestRollingUpgradeWithServices(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20")
	upgradeWithServices(t, older, newer)
}
