package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// The active MDS runs Squid and AddMDS starts a standby of the cluster's release.
// The standby takes the rank of the stopped active MDS, reads back the files
// written before, and keeps its image across a restart.
func TestCephFSStandbyFromAnotherImage(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20", "19+21")
	testCephFSStandbyFromAnotherImage(t, older, newer)
}

// StartReplacement gives the rank of a stopped Squid MDS to one of the
// cluster's release.
func TestCephFSReplacementFromAnotherImage(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20", "19+21")
	testCephFSReplacementFromAnotherImage(t, older, newer)
}
