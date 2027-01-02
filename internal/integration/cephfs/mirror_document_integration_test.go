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
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/config"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// TestMultiClusterCephFSMirrorDocument starts a mirror from the example file. On the same
// pair it first checks that Run refuses a missing destination filesystem
// without a change, and that a failed daemon creation returns an owned partial
// result.
func TestMultiClusterCephFSMirrorDocument(t *testing.T) {
	testgate.Docker(t)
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
	// Every result is released with the test, whatever ends it. An explicit
	// Terminate before that leaves nothing for the cleanup to do.
	runMirror := func(customizers ...testcontainers.ContainerCustomizer) (*mirror.Container, error) {
		result, err := mirror.Run(ctx, imageRef, append(customizers, opt)...)
		if result != nil {
			t.Cleanup(func() {
				cleanup, stop := context.WithTimeout(context.Background(), 2*time.Minute)
				defer stop()
				if err := result.Terminate(cleanup); err != nil {
					t.Error(err)
				}
				for _, cluster := range []*ceph.Container{source, destination} {
					harness.CephCommand(t, cleanup, cluster, "status")
				}
			})
		}
		return result, err
	}
	src, dst := mirroringEnabled(source), mirroringEnabled(destination)
	refused, err := runMirror()
	if refused != nil || err == nil {
		t.Fatalf("missing destination prerequisite: partial=%t err=%v", refused != nil, err)
	}
	if src != mirroringEnabled(source) || dst != mirroringEnabled(destination) {
		t.Fatal("missing prerequisite changed mirror configuration")
	}
	_, err = cephfs.Start(ctx, destination, cephfs.Config{})
	if err != nil {
		t.Fatal(err)
	}

	injected := errors.New("refuse daemon creation")
	partial, err := runMirror(testcontainers.CustomizeRequestOption(func(*testcontainers.GenericContainerRequest) error {
		return injected
	}))
	if partial == nil || !errors.Is(err, injected) {
		t.Fatalf("daemon failure: partial=%t err=%v", partial != nil, err)
	}
	// Terminate leaves the peer in the clusters, and a second mirror of the
	// same filesystem is refused while it exists.
	stale, err := partial.PeerIDs(ctx)
	if err != nil || len(stale) != 1 {
		t.Fatalf("peers of the partial mirror: %v %v", stale, err)
	}
	if err := partial.RemovePeer(ctx, stale[0]); err != nil {
		t.Fatalf("remove the peer of the partial mirror: %v", err)
	}
	if err := partial.Terminate(ctx); err != nil {
		t.Fatalf("terminate the partial mirror: %v", err)
	}
	for _, cluster := range []*ceph.Container{source, destination} {
		harness.CephCommand(t, ctx, cluster, "status")
	}

	link, err := runMirror()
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
}
