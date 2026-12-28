package rgw_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestRGWExternalKMS runs the external-KMS recipe in docs/guides/rgw.md: SSE-KMS
// and SSE-S3 configured against a caller-owned Vault over verified HTTPS on
// both legs, with a per-gateway trust file.
func TestRGWExternalKMS(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	for _, mode := range harness.NetworkModes(t, "bridge") {
		t.Run(mode.Name, rgwExternalKMS)
	}
}
