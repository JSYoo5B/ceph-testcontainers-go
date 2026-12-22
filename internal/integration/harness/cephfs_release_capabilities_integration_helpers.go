//go:build all || integration

package harness

import (
	"context"
	"slices"
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
)

// CephFSSnapshotPathRefused reports whether cluster runs a release without
// the fixture's snapshot path command (CapabilityCephFSSnapshotPath, Squid 19.2.0 to
// 19.2.3). On such a release
// it proves that volume.CreateSnapshot is refused before any change, with no
// descriptor and no snapshot of volume, and the caller returns: that refusal
// is the whole contract of the case on such a cluster.
func CephFSSnapshotPathRefused(t *testing.T, ctx context.Context, cluster *ceph.Container, volume *subvolume.Subvolume) bool {
	t.Helper()
	if CapabilitySupported(t, ctx, cluster, CapabilityCephFSSnapshotPath) {
		return false
	}
	snapshot, err := volume.CreateSnapshot(ctx, "refused")
	if refusal := RequireCapabilityRefused(t, err, cluster, CapabilityCephFSSnapshotPath, "fs subvolume snapshot getpath"); refusal.Target != "cluster" {
		t.Fatalf("snapshot path refusal target = %q, want cluster", refusal.Target)
	}
	if snapshot != nil {
		t.Fatalf("a refused snapshot create returned %+v", snapshot)
	}
	if names, err := volume.Snapshots(ctx); err != nil || len(names) != 0 {
		t.Fatalf("snapshots of %s after a refused create: %v, %v", volume.Name, names, err)
	}
	return true
}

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
