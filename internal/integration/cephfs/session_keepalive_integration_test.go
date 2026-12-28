package cephfs_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// A libcephfs client mounted at debug_ms 20 writes, fsyncs and idles in
// cycles. Its log shows it sending KEEPALIVE2 frames, receiving
// KEEPALIVE2_ACK and exchanging ACK frames with the MDS, and the MDS's log
// shows it acknowledging the client's messages. The MON log records receipt
// of the client's keepalives.
func TestCephFSMessengerKeepalive(t *testing.T) {
	testgate.Docker(t)
	testCephFSMessengerKeepalive(t)
}
