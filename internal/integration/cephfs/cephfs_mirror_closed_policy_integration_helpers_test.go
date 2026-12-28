//go:build all || (integration && multicluster)

package cephfs_test

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"reflect"
	"slices"
	"strings"
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

// Only the first termination is refused; every other operation reaches the
// real native container. This models cleanup transport loss without deleting
// caller-owned clusters or their policy.
type cephFSMirrorCleanupFailure struct {
	testcontainers.Container
	fail bool
}

func (c *cephFSMirrorCleanupFailure) Terminate(ctx context.Context, opts ...testcontainers.TerminateOption) error {
	if c.fail {
		return errors.New("injected mirror cleanup transport failure")
	}
	return c.Container.Terminate(ctx, opts...)
}

func cephFSCheckClosedPolicyAdmission(t *testing.T, ctx context.Context, mirror *cephfsmirror.Container, source, destination *ceph.Container, sourceFS *cephfs.Filesystem, peerID string) {
	t.Helper()
	const unregistered = "/closed-must-not-register"
	// Releases without fs snapshot mirror ls keep the directory policy in the
	// metadata pool, which can differ from what the MGR tracks in memory.
	// dirmap, which every release has, checks the latter.
	readPolicy := func() [2]any {
		t.Helper()
		var result [2]any
		directories, err := harness.CephFSDirectoryList(ctx, source, sourceFS)
		if err != nil {
			t.Fatal(err)
		}
		peers, err := source.Ceph(ctx, "fs", "snapshot", "mirror", "peer_list", mirror.SourceFilesystem)
		if err != nil {
			t.Fatal(err)
		}
		for i, out := range [][]byte{directories, peers} {
			if err := json.Unmarshal(out, &result[i]); err != nil {
				t.Fatal(err)
			}
		}
		for directory, tracked := range map[string]bool{"/federation": true, unregistered: false} {
			_, err := source.Ceph(ctx, "fs", "snapshot", "mirror", "dirmap", mirror.SourceFilesystem, directory)
			if tracked && err != nil || !tracked && !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("MGR mapping of %s: %v; want tracked=%t", directory, err, tracked)
			}
		}
		return result
	}
	expected := readPolicy()
	if peers, ok := expected[1].(map[string]any); !reflect.DeepEqual(expected[0], []any{"/federation"}) || !ok || len(peers) != 1 || peers[peerID] == nil {
		t.Fatalf("native policy before the cleanup failure: %v; want /federation and peer %s", expected, peerID)
	}
	owned := slices.Clone(mirror.RegisteredDirectories())
	daemon := mirror.Daemons()[0]
	wrapped := &cephFSMirrorCleanupFailure{Container: daemon.Container, fail: true}
	daemon.Container = wrapped
	// The registered fixture cleanup will retry even if an assertion fails.
	t.Cleanup(func() { wrapped.fail = false })
	if err := mirror.Terminate(ctx); err == nil {
		t.Fatal("cleanup failure control was not exercised")
	}
	for _, phase := range []string{"cleanup-error", "cleaned"} {
		if phase == "cleaned" {
			wrapped.fail = false
			if err := mirror.Terminate(ctx); err != nil {
				t.Fatal(err)
			}
		}
		mutations := map[string]func() error{
			"add":            func() error { return mirror.AddDirectory(ctx, unregistered) },
			"remove":         func() error { return mirror.RemoveDirectory(ctx, "/federation") },
			"peer":           func() error { return mirror.RemovePeer(ctx, peerID) },
			"tracked-add":    func() error { _, err := mirror.BeginDirectoryAddition(ctx, unregistered); return err },
			"tracked-remove": func() error { _, err := mirror.BeginDirectoryRemoval(ctx, "/federation"); return err },
			"tracked-peer":   func() error { _, err := mirror.BeginPeerRemoval(ctx, peerID); return err },
		}
		for name, mutation := range mutations {
			if err := mutation(); err == nil || (!strings.HasPrefix(name, "tracked-") && !errors.Is(err, ceph.ErrInvalidRequest)) {
				t.Fatalf("%s %s refusal: %v", phase, name, err)
			}
		}
		if actual := readPolicy(); !reflect.DeepEqual(actual, expected) || !slices.Equal(owned, mirror.RegisteredDirectories()) {
			t.Fatalf("%s changed native policy or fixture ownership", phase)
		}
		for _, cluster := range []*ceph.Container{source, destination} {
			if _, err := cluster.Ceph(ctx, "status", "--format", "json"); err != nil {
				t.Fatalf("%s caller-owned cluster unavailable: %v", phase, err)
			}
		}
		t.Logf("CEPHFS_MIRROR_CLOSED_POLICY phase=%s all six mutations refused; native directory and peer policy and local ownership unchanged; caller-owned clusters answer", phase)
	}
}
