//go:build all || (integration && multicluster && (!ci || (ci_multicluster && (!ci_batch || ci_batch_multicluster_topology_cephfs))))

//ci: timeout=60m job-timeout=70 image-roles=essential,client,cephfs

package cephfs_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	mirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/config"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

func TestCephFSMirrorDocument(t *testing.T) {
	for _, setup := range []string{"Go", "Document", "Partial"} {
		t.Run(setup, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
			defer cancel()
			source, destination, sourceClient, destinationClient := harness.NewMultiClusterPair(t)
			imageRef := harness.NativeMirrorImage(t, "cephfs", harness.StaticFacts(source).Images.CephFS)
			data, err := os.ReadFile("../../../config/examples/cephfs-mirror.json")
			if err != nil {
				t.Fatal(err)
			}
			factory := func(ctx context.Context) (*mobycl.Client, error) {
				client, err := testcontainers.NewDockerClientWithOpts(ctx)
				if err != nil {
					return nil, err
				}
				return client.Client, nil
			}
			opt, err := config.DecodeCephFSMirror(data, config.MirrorBindings{
				Clusters:                       map[string]*ceph.Container{"east": source, "west": destination},
				OriginalProcessClientFactories: map[string]func(context.Context) (*mobycl.Client, error){"observer": factory},
			})
			if err != nil {
				t.Fatal(err)
			}
			_, err = cephfs.Start(ctx, source, cephfs.Config{})
			if err != nil {
				t.Fatal(err)
			}

			if setup == "Document" {
				mirroringEnabled := func(cluster *ceph.Container) bool {
					t.Helper()
					data, err := cluster.Ceph(ctx, "mgr", "module", "ls", "--format", "json")
					if err != nil {
						t.Fatal(err)
					}
					var report struct {
						Enabled []string `json:"enabled_modules"`
					}
					if err := json.Unmarshal(data, &report); err != nil || report.Enabled == nil {
						t.Fatalf("read enabled modules: %v", err)
					}
					return slices.Contains(report.Enabled, "mirroring")
				}
				src, dst := mirroringEnabled(source), mirroringEnabled(destination)
				partial, err := mirror.Run(ctx, imageRef, opt)
				if partial != nil {
					if cleanupErr := partial.Terminate(ctx); cleanupErr != nil {
						t.Error(cleanupErr)
					}
				}
				if partial != nil || err == nil {
					t.Fatalf("missing destination prerequisite: partial=%t err=%v", partial != nil, err)
				}
				if src != mirroringEnabled(source) || dst != mirroringEnabled(destination) {
					t.Fatal("missing prerequisite changed mirror configuration")
				}
			}
			_, err = cephfs.Start(ctx, destination, cephfs.Config{})
			if err != nil {
				t.Fatal(err)
			}
			if setup == "Go" {
				opt = mirror.WithConfig(mirror.Config{Source: source, Destination: destination, SourceFilesystem: "tc-cephfs", DestinationFilesystem: "tc-cephfs", Directories: []string{"/federation"}, OriginalProcessClientFactory: factory})
			}

			injected := errors.New("refuse daemon creation")
			raw := testcontainers.CustomizeRequestOption(func(*testcontainers.GenericContainerRequest) error {
				if setup == "Partial" {
					return injected
				}
				return nil
			})
			link, err := mirror.Run(ctx, imageRef, opt, raw)
			if link != nil {
				t.Cleanup(func() {
					cleanup, stop := context.WithTimeout(context.Background(), 2*time.Minute)
					defer stop()
					if err := link.Terminate(cleanup); err != nil {
						t.Error(err)
					}
					for _, cluster := range []*ceph.Container{source, destination} {
						harness.CephCommand(t, cleanup, cluster, "status")
					}
				})
			}
			if setup == "Partial" {
				if link == nil || !errors.Is(err, injected) {
					t.Fatalf("daemon failure: partial=%t err=%v", link != nil, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if ds := link.Daemons(); len(ds) != 1 || ds[0].DaemonName != "a" || ds[0].GetContainerID() == "" {
				t.Fatal("expected one owned daemon a")
			}
			daemon := link.Daemons()[0]
			if binding := daemon.ProcessObserverBindingStatus(); !binding.Available || binding.ContainerID != daemon.GetContainerID() {
				t.Fatalf("unexpected daemon observer binding: %s", binding.State)
			}
			peers, err := link.PeerIDs(ctx)
			if err != nil || len(peers) != 1 || peers[0] == "" {
				t.Fatalf("peer identity: %v %v", peers, err)
			}
			for _, client := range []testcontainers.Container{sourceClient, destinationClient} {
				if err := client.CopyToContainer(ctx, []byte(harness.CephFSInterClusterScript), "/tmp/cephfs-intercluster.py", 0o600); err != nil {
					t.Fatal(err)
				}
			}
			fsCommand := func(client testcontainers.Container, filesystem string, args ...string) {
				t.Helper()
				command := append([]string{"python3", "/tmp/cephfs-intercluster.py", filesystem}, args...)
				output := harness.MultiClusterExecOutput(t, ctx, client, command...)
				if summary := strings.TrimSpace(string(output)); summary != "" {
					t.Logf("CephFS %s: %s", args[0], summary)
				}
			}
			fsCommand(sourceClient, "tc-cephfs", "seed")
			fsCommand(sourceClient, "tc-cephfs", "archive", "/federation/.snap/backup-1", "/tmp/cephfs-backup-1.json")
			archive := harness.MultiClusterReadFile(t, ctx, sourceClient, "/tmp/cephfs-backup-1.json")
			if err := destinationClient.CopyToContainer(ctx, archive, "/tmp/cephfs-backup-1.json", 0o600); err != nil {
				t.Fatal(err)
			}
			status, err := link.WaitDirectoryReady(ctx, "/federation")
			if err != nil || status.PeerID != peers[0] {
				t.Fatalf("directory peer: %+v %v", status, err)
			}
			cephFSWaitForRemoteSnapshot(t, ctx, destinationClient, "tc-cephfs", "backup-1", true)
			fsCommand(destinationClient, "tc-cephfs", harness.CephFSVerifyMirror(t, ctx, source, "backup-1", "/tmp/cephfs-backup-1.json")...)
		})
	}
}
