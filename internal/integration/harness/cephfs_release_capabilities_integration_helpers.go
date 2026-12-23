//go:build all || integration

package harness

import (
	"context"
	"slices"
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
)

// CephFSMirrorDirectoryListRefused reports whether the source cluster runs a
// release without the fixture's directory policy command
// (CapabilityCephFSMirrorDirectoryList, Squid 19.2.0 to 19.2.3). On such a
// release it proves that
// operation, which reads the policy, is refused before any change, with the
// fixture's registered directories unchanged, and the caller returns. detail
// is a part of the refusal's text, such as its operation.
func CephFSMirrorDirectoryListRefused(t *testing.T, ctx context.Context, source *ceph.Container, mirror *cephfsmirror.Container, detail string, operation func(context.Context) error) bool {
	t.Helper()
	if CapabilitySupported(t, ctx, source, CapabilityCephFSMirrorDirectoryList) {
		return false
	}
	before := mirror.RegisteredDirectories()
	err := operation(ctx)
	if refusal := RequireCapabilityRefused(t, err, source, CapabilityCephFSMirrorDirectoryList, detail); refusal.Target != "source cluster" {
		t.Fatalf("directory list refusal target = %q, want source cluster", refusal.Target)
	}
	if after := mirror.RegisteredDirectories(); !slices.Equal(before, after) {
		t.Fatalf("a refused %s changed the registered directories from %q to %q", detail, before, after)
	}
	return true
}
