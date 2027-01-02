package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestRGWVersionReceipt ties S3 versions to their RADOS objects and checks which
// of them a deletion leaves for the garbage collector. Unlike
// TestRGWRadosReceipt, it lets the background worker collect. The fixture sets
// rgw_gc_obj_min_wait to 45 seconds, so that the first sample after the DELETE
// still finds the deferred stripes in the queue, and rgw_gc_processor_period to
// 10 seconds. It sets both before the gateway starts, restores them in the
// cleanup and polls for up to three minutes. The samples of the queue and the
// pool are not atomic and do not measure freed space. The checks expect the
// default placement with empty locators and a stable, sharded index.
func TestRGWVersionReceipt(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testRGWVersionReceipt(t)
}
