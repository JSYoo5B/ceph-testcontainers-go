package rgw_test

import (
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

func TestMultiClusterRGWSyncTranslationFiltering(t *testing.T) {
	testgate.Docker(t)
	testRGWSyncTranslationFiltering(t)
}

func TestHostNetworkMultiClusterRGWSyncTranslationFiltering(t *testing.T) {
	testgate.Docker(t)
	testRGWSyncTranslationFiltering(t, ceph.WithHostNetwork())
}
