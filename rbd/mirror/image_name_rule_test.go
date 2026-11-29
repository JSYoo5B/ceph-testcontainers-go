package mirror_test

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
)

// TestImageNameRuleOfEachEntryPoint runs the image names on which the
// published rules differ through every entry point that takes one. Each
// entry point keeps the verdict it had in v1.0.2: the mirror operations and
// expect.MirrorImage take a bare name, ExportBackup an image spec and
// ImageClients a portable name.
func TestImageNameRuleOfEachEntryPoint(t *testing.T) {
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	cluster := testhelper.TestCluster(nil, testhelper.TestConfig{})
	// The rbd functions check the name before they read ctx, so with a
	// canceled ctx an admitted name ends in context.Canceled and a refused
	// one in an invalid request.
	admitted := func(t *testing.T, err error) bool {
		t.Helper()
		switch {
		case errors.Is(err, context.Canceled):
			return true
		case errors.Is(err, ceph.ErrInvalidRequest):
			return false
		}
		t.Fatalf("neither admitted nor refused: %v", err)
		return false
	}
	entryPoints := []struct {
		name  string
		admit func(t *testing.T, image string) bool
		form  string // "bare", "spec" or "portable"
	}{
		{"mirror.Container.EnableImage", mirror.EnableImageReachesNative, "bare"},
		{"mirror.Container.ImageStatus", mirror.ImageStatusReachesNative, "bare"},
		{"expect.MirrorImage", func(_ *testing.T, image string) bool {
			_, err := expect.MirrorImage{Select: mirror.ImageStatus{Name: image}}.Evaluate(mirror.ImageStatus{Name: "observed"})
			return !errors.Is(err, ceph.ErrInvalidRequest)
		}, "bare"},
		{"rbd.ExportBackup", func(t *testing.T, image string) bool {
			return admitted(t, rbd.ExportBackup(canceled, &clustertest.NativeCallCounter{}, image, io.Discard))
		}, "spec"},
		{"rbd.ImageClients", func(t *testing.T, image string) bool {
			_, err := rbd.ImageClients(canceled, cluster, "images", "", image)
			return admitted(t, err)
		}, "portable"},
	}
	for _, c := range []struct {
		image                string
		bare, spec, portable bool
	}{
		{"disk", true, true, true},
		{"disk+1", true, true, false},
		{"my image", true, true, false},
		{"café", true, true, false},
		{strings.Repeat("a", 129), true, true, false},
		{".hidden", true, true, false},
		{"pool/disk", false, true, false},
		{"disk@snap", false, true, false},
		{"tab\tdisk", false, true, false},
		{" disk", false, true, false},
		{"", false, false, false},
		{"--force", false, false, false},
		{"disk\x00", false, false, false},
		{"disk\n", false, false, false},
	} {
		want := map[string]bool{"bare": c.bare, "spec": c.spec, "portable": c.portable}
		for _, entry := range entryPoints {
			t.Run(entry.name+"/"+c.image, func(t *testing.T) {
				if got := entry.admit(t, c.image); got != want[entry.form] {
					t.Fatalf("admits %q: %v, want %v", c.image, got, want[entry.form])
				}
			})
		}
	}
}
