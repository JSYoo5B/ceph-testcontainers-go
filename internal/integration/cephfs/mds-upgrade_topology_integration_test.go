package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// A filesystem with two active ranks moves to the newer release in the order
// that Ceph documents: down to one rank, replace its MDS, back to two ranks.
// The files written under both ranks before the change read back.
func TestCephFSTwoRankMDSUpgrade(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20", "20+21")
	testCephFSTwoRankMDSUpgrade(t, older, newer)
}

// A filesystem with a standby-replay MDS moves to the newer release with
// standby-replay off, and then gets a standby-replay MDS of that release.
func TestCephFSStandbyReplayMDSUpgrade(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20", "20+21")
	testCephFSStandbyReplayMDSUpgrade(t, older, newer)
}

// ScaleMDS starts an MDS from the cluster's CephFS image and leaves an MDS that
// AddMDS started from another image as it is.
func TestCephFSScaleBesideMDSOfAnotherImage(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20")
	testCephFSScaleBesideMDSOfAnotherImage(t, older, newer)
}
