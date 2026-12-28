package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestRGWPublicSDKConsumer(t *testing.T) {
	testgate.Docker(t)
	testRGWPublicSDKConsumer(t)
}
