package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// A zone watch and a bucket watch report the destination falling behind
// while its gateway is stopped and catching up after it starts, without
// holding the topology lock between reads; the destination then serves the
// exact bytes, and recreating the watched bucket ends the bucket watch.
func TestMultiClusterRGWSyncWatch(t *testing.T) {
	testgate.Docker(t)
	testRGWSyncWatch(t)
}
