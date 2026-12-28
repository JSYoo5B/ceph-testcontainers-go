package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// An RGW cluster without Messenger v1: the gateway's container listens on
// its HTTP port only, and every msgr2 session that a MON, MGR or OSD logged
// as READY at debug_ms 1 with one of radosgw's messengers, the ones the MONs
// hold client sessions with from that container, is msgr2.1. radosgw-admin's
// sessions from the same container are left out. Where the release has
// messenger dump, radosgw's own messengers are exactly those, listen on no
// socket and their READY connections to MONs and OSDs are msgr2.1.
func TestRGWMessengerV2Sessions(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	testRGWMessengerV2Sessions(t)
}
