package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// The active MDS runs the older release and AddMDS starts a standby of the cluster's release.
// The standby takes the rank of the stopped active MDS, reads back the files
// written before, and keeps its image across a restart.
func TestCephFSStandbyFromAnotherImage(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20", "20+21", "19+21")
	testCephFSStandbyFromAnotherImage(t, older, newer)
}

// StartReplacement gives the rank of a stopped MDS of the older release to one
// of the cluster's release.
func TestCephFSReplacementFromAnotherImage(t *testing.T) {
	testgate.Docker(t)
	older, newer := harness.ReleasePair(t, "19+20", "20+21", "19+21")
	testCephFSReplacementFromAnotherImage(t, older, newer)
}

// StartReplacement moves the rank from one patch to another of the same release
// line.
func TestCephFSPatchReplacementFromAnotherImage(t *testing.T) {
	testgate.Docker(t)
	// 20.2.3 is the last Tentacle patch without the aes256k key type.
	older, newer := harness.ReleasePair(t, "20.2.3+20")
	testCephFSPatchReplacementFromAnotherImage(t, older, newer)
}
