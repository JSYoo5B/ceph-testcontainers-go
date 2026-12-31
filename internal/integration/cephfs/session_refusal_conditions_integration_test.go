package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// A real libcephfs client plays the SUT against both filesystem refusal
// conditions on one filesystem. With max_file_size lowered, a write or
// truncate past the limit fails with EFBIG while smaller operations succeed;
// with new sessions refused, a new mount fails with EPERM while a session
// opened before keeps writing, but one that must reconnect to a failed-over
// MDS is dropped and blocklisted. The FSMap ID stays the original one, an
// outside edit is refused, and after Restore a new session mounts. A second
// holder keeps its session address and can write across failover without the
// refusal setting. Quincy has no new-session refusal: there the override must
// return ErrUnsupported and change nothing.
func TestCephFSRefusalConditions(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testCephFSRefusalConditions(t)
}
