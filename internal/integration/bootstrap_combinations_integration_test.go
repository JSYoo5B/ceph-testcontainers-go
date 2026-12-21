//go:build all || (integration && (!ci || (ci_topology && (!ci_batch || ci_batch_bootstrap_combinations))))

//ci: timeout=30m job-timeout=40 image-roles=essential,client,cephfs,rgw

package integration_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

// Option combinations that Run admits but no other test starts. Each case
// boots its cluster and round-trips an object through a client. The two
// host storage cases exercise startup and I/O only. Cases with a check
// also verify a specific option effect.
func TestBootstrapOptionCombinations(t *testing.T) {
	essential := harness.EssentialImage(t)
	configFile := filepath.Join(t.TempDir(), "ceph.conf")
	if err := os.WriteFile(configFile, []byte("[osd]\nosd_max_pg_per_osd_hard_ratio = 7\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		run  harness.ClusterRun
		opts []testcontainers.ContainerCustomizer
		pool string
		// small follows the small OSD recipe: no initial OSDs, skip mClock
		// capacity calibration, then add two OSDs.
		small bool
		check func(t *testing.T, ctx context.Context, cluster *ceph.Container)
	}{
		{
			name:  "host-memory-storage",
			run:   ceph.Run,
			opts:  []testcontainers.ContainerCustomizer{ceph.WithHostNetwork(), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs()), ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip).WithBlockSize(capacityBlockSize(essential, 256<<20)).WithInMemory(1 << 30))},
			pool:  "tc-combo",
			small: true,
		},
		{
			name:  "host-small-blocks",
			run:   ceph.Run,
			opts:  []testcontainers.ContainerCustomizer{ceph.WithHostNetwork(), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs()), ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip).WithBlockSize(capacityBlockSize(essential, 128<<20)))},
			pool:  "tc-combo",
			small: true,
		},
		{
			name: "secure-messenger-config-file",
			run:  ceph.Run,
			opts: []testcontainers.ContainerCustomizer{ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithMessengerMode(ceph.MessengerV2Secure)), ceph.WithConfigFile(configFile)},
			pool: "tc-combo",
			check: func(t *testing.T, ctx context.Context, cluster *ceph.Container) {
				if mode := harness.StaticFacts(cluster).MessengerMode; mode != ceph.MessengerV2Secure {
					t.Fatalf("messenger mode = %v", mode)
				}
				if value := strings.TrimSpace(string(harness.MustCeph(t, ctx, cluster, "config", "show", "osd.0", "osd_max_pg_per_osd_hard_ratio"))); value != "7.000000" && value != "7" {
					t.Fatalf("config file value on osd.0 = %q", value)
				}
			},
		},
		{
			// rbd.Run adds an RBD pool, which Run admits without a manager.
			name: "rbd-without-managers",
			run:  harness.RBDRun,
			opts: []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialManagers())},
			pool: "rbd",
			check: func(t *testing.T, ctx context.Context, cluster *ceph.Container) {
				if managers := clusteraccess.Managers(t, cluster); len(managers) != 0 {
					t.Fatalf("managers = %d, want none", len(managers))
				}
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
			defer cancel()
			image, opts := harness.IntegrationImages(t)
			if !test.small {
				opts = append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(2)))
			}
			opts = append(opts, test.opts...)
			cluster, client := harness.NewServiceClusterRun(t, test.run, image, opts...)
			if test.small {
				for range 2 {
					if _, err := cluster.AddOSD(ctx); err != nil {
						t.Fatal(err)
					}
				}
			}
			if test.pool != "rbd" {
				if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: test.pool, Application: "rados", Replicas: 2, MinSize: 1}); err != nil {
					t.Fatal(err)
				}
			}
			// Clean PG statistics come from a manager; without one the
			// object round trip below is the readiness check.
			if len(clusteraccess.Managers(t, cluster)) != 0 {
				if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if test.check != nil {
				test.check(t, ctx, cluster)
			}
			harness.ExecOutput(t, ctx, client, "sh", "-c", `printf combination > /tmp/in && rados --pool "$1" put probe /tmp/in && rados --pool "$1" get probe /tmp/out`, "sh", test.pool)
			assertContainerFilesEqual(t, ctx, client, "/tmp/in", "/tmp/out")
			if test.pool == "rbd" {
				harness.ExecOutput(t, ctx, client, "rbd", "create", "rbd/disk", "--size", "16M")
				if info := harness.ExecOutput(t, ctx, client, "rbd", "info", "rbd/disk"); !strings.Contains(info, "size 16 MiB") {
					t.Fatalf("rbd info = %s", info)
				}
			}
		})
	}
}
