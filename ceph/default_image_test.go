package ceph_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// Keep the published constant and its value available during deprecation.
func TestDefaultImageCompatibility(t *testing.T) {
	const image string = ceph.DefaultImage //nolint:staticcheck // Compatibility coverage of the deprecated API.
	if image != "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.4-all" {
		t.Fatalf("deprecated DefaultImage changed: %q", image)
	}
}
