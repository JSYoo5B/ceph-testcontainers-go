package integration_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestPostTestDeepScrub(t *testing.T) {
	testgate.Docker(t)
	testPostTestDeepScrub(t)
}
