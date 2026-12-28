package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// A single libcephfs mount retains a file descriptor while an independent
// administrator limits its directory to its current recursive entry count, then relaxes
// the limit. Read-only observation gates each single create attempt: EDQUOT
// at the observed entry limit, successful creation with one more slot. Independent reads
// verify both files, and quota restoration precedes client/cluster teardown.
func TestCephFSLiveQuota(t *testing.T) {
	testgate.Docker(t)
	testCephFSLiveQuota(t)
}

// A single libcephfs mount retains a file descriptor while an independent
// administrator sets max_bytes on its directory. Once the client reads the
// limit, its chunked writes end in EDQUOT within a bounded overshoot, and the
// administrator reads back exactly the acknowledged bytes. After the quota is
// removed, the same fd writes again and the administrator reads that back
// too. The quota is removed before client/cluster teardown.
func TestCephFSLiveByteQuota(t *testing.T) {
	testgate.Docker(t)
	testCephFSLiveByteQuota(t)
}
