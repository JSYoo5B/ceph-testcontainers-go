//go:build all || (integration && (!ci || (ci_short && (!ci_batch || ci_batch_daemon_basics))))

//ci: timeout=45m job-timeout=55 image-roles=essential,client,rbd-aux

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/testcontainers/testcontainers-go"
)

// TestPreflightRoleImages removes one requirement at a time from published
// role images. The cache and supervisor cases also invoke the actual operation
// against the same derivative image, before a cluster or cache lease exists.
func TestPreflightRoleImages(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	essential := harness.EssentialImage(t)
	client := harness.NativeClientImage(t, essential)
	cache := harness.NativeMirrorImage(t, "rbd", essential)
	docker := mgrImageDocker(t, ctx)
	requests := []preflight.ImageRequest{
		{Image: client, Contract: preflight.ImageContractNativeCommand},
		{Image: essential, Contract: preflight.ImageContractBootstrap},
		{Image: cache, Contract: preflight.ImageContractImmutableObjectCache},
	}
	for _, request := range requests {
		assertRoleImageVerdict(t, ctx, request, "", preflight.StateObserved)
	}
	t.Run("offline", func(t *testing.T) {
		// A toolkit can lack one command while still supporting another.
		partial := buildMGRTestImage(t, ctx, docker, essential, `RUN rm -f "$(command -v ceph-objectstore-tool)" "$(command -v ceph-monstore-tool)"`+"\n", map[string]string{})
		assertRoleImageVerdict(t, ctx, preflight.ImageRequest{Image: partial, Contract: preflight.ImageContractObjectstoreTool}, preflight.CheckKeyImageObjectstoreTool, preflight.StateUnavailable)
		assertRoleImageVerdict(t, ctx, preflight.ImageRequest{Image: partial, Contract: preflight.ImageContractKVStoreTool}, "", preflight.StateObserved)
		assertRoleImageVerdict(t, ctx, preflight.ImageRequest{Image: partial, Contract: preflight.ImageContractMonitorValidation}, preflight.CheckKeyImageMonstoreTool, preflight.StateUnavailable)
	})
	for _, tc := range []struct {
		name, base, mutation string
		contract             preflight.ImageContract
		key                  preflight.CheckKey
	}{
		{"python", client, `RUN rm -f "$(command -v python3)"`, preflight.ImageContractNativeCommand, preflight.CheckKeyImagePython},
		{"ceph-authtool", essential, `RUN rm -f "$(command -v ceph-authtool)"`, preflight.ImageContractBootstrap, preflight.CheckKeyImageBootstrapTools},
		{"monmaptool", essential, `RUN rm -f "$(command -v monmaptool)"`, preflight.ImageContractBootstrap, preflight.CheckKeyImageBootstrapTools},
		// Keep ctypes/renameat2 and every cache tool available while removing
		// one process primitive required by the actual command supervisor.
		// sitecustomize goes next to an existing one, or else into a
		// site-packages directory already on sys.path: the purelib path of
		// sysconfig may be absent from the image and from sys.path. The second
		// command fails the build when the mutation did not take effect.
		{"cache-supervisor", cache, `RUN python3 -c 'import importlib.util,pathlib,site,sys; s=importlib.util.find_spec("sitecustomize"); p=pathlib.Path(s.origin) if s else next(pathlib.Path(d) for d in site.getsitepackages() if d in sys.path and pathlib.Path(d).is_dir())/"sitecustomize.py"; p.write_text((p.read_text() if p.exists() else "")+"\nimport os\nif hasattr(os,\"killpg\"): del os.killpg\n")' && python3 -c 'import os,sys; sys.exit(hasattr(os,"killpg"))'`, preflight.ImageContractImmutableObjectCache, preflight.CheckKeyImagePython},
		{"renameat2", cache, `RUN python3 -c 'import ctypes,pathlib,shutil; shutil.rmtree(pathlib.Path(ctypes.__file__).parent)'`, preflight.ImageContractImmutableObjectCache, preflight.CheckKeyImageCacheRename},
		{"flock", cache, `RUN rm -f "$(command -v flock)"`, preflight.ImageContractImmutableObjectCache, preflight.CheckKeyImageCacheFlock},
		{"cache-binary", cache, `RUN rm -f "$(command -v ceph-immutable-object-cache)"`, preflight.ImageContractImmutableObjectCache, preflight.CheckKeyImageCacheBinary},
		{"parent-cache", cache, `RUN dir=$(ceph-conf --show-config-value plugin_dir) && rm "$dir/librbd/libceph_librbd_parent_cache.so"`, preflight.ImageContractImmutableObjectCache, preflight.CheckKeyImageCachePlugin},
	} {
		t.Run(tc.name, func(t *testing.T) {
			image := buildMGRTestImage(t, ctx, docker, tc.base, tc.mutation+"\n", map[string]string{})
			assertRoleImageVerdict(t, ctx, preflight.ImageRequest{Image: image, Contract: tc.contract}, tc.key, preflight.StateUnavailable)
			if tc.contract == preflight.ImageContractBootstrap {
				cluster, err := ceph.Run(ctx, image, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)), ceph.WithAuthConfig(ceph.AuthConfig{KeyType: ceph.CipherAES}))
				if cluster != nil {
					cleanup, done := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
					defer done()
					if cleanupErr := cluster.Terminate(cleanup); cleanupErr != nil {
						t.Errorf("remove refused bootstrap: %v", cleanupErr)
					}
				}
				if !errors.Is(err, ceph.ErrImageCapability) {
					t.Fatalf("bootstrap accepted missing tool or misclassified it: %v", err)
				}
				return
			}
			ctr, err := testcontainers.Run(ctx, image, ceph.WithIdleEntrypoint())
			testcontainers.CleanupContainer(t, ctr)
			if err != nil {
				t.Fatal(err)
			}
			switch tc.contract {
			case preflight.ImageContractImmutableObjectCache:
				lease, err := rbd.StartImmutableObjectCache(ctx, ctr, rbd.ImmutableObjectCache{})
				if lease != nil || !errors.Is(err, ceph.ErrImageCapability) {
					t.Fatalf("cache accepted missing requirement or misclassified it: lease=%v err=%v", lease != nil, err)
				}
			case preflight.ImageContractNativeCommand:
				_, err := multicluster.Exec(ctx, ctr, "true")
				if !errors.Is(err, ceph.ErrImageCapability) {
					t.Fatalf("supervisor did not refuse missing Python: %v", err)
				}
			}
		})
	}
}
