package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestMultiClusterRGWRealmDocument(t *testing.T) {
	testgate.Docker(t)
	testRealmDocument(t)
}
