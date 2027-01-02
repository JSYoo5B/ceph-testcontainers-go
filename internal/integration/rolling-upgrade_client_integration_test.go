package integration_test

import (
	"context"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestRollingUpgradeSquidToTentacle upgrades a running Squid cluster to
// Tentacle one daemon at a time, in the upstream order: MONs, then MGRs, then
// OSDs, then require-osd-release. Every MON keeps its store in a cluster-owned
// volume and is replaced in place: MonitorContainer.Replace starts a Tentacle
// container on the same store and address, so the quorum goes through
// mixed-version states with an unchanged monmap. On the host network that
// address includes the MON's ports, which the replacement holds from the
// removal of the old container until the start of the new one. The MGR holds
// no store and is replaced by membership: a Tentacle manager is added before
// the Squid one is removed. OSDs are upgraded in place: each one is detached
// and its retained store reopened from the Tentacle image, so the
// Squid-written store is opened by the new release. After every step all
// acknowledged writes read back and a new batch is acknowledged, and
// `ceph versions` must show exactly the expected per-role layout.
//
// The fixture's Ceph CLI and client toolkit stay on the Squid images
// throughout; command forms are those of the source release. Health is
// recorded, not required.
//
// It runs in one network mode, host unless CEPH_TEST_NETWORK names bridge.
func TestRollingUpgradeSquidToTentacle(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20")
	mode := harness.NetworkModes(t, "host", "bridge")[0]
	t.Run(mode.Name, func(t *testing.T) { rollingUpgrade(t, older, newer, mode.Host) })
}

func rollingUpgrade(t *testing.T, from, to harness.PairRelease, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	retained := &upgradeClient{}
	upgradeDaemons(t, ctx, from, to, host, retained)
	if retained.seq != 10 {
		t.Fatalf("retained client completed %d of 10 checkpoints", retained.seq)
	}
}
