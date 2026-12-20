//go:build all || (integration && multicluster && (!ci || (ci_multicluster && (!ci_batch || ci_batch_multicluster_topology_rbd))))

//ci: timeout=60m job-timeout=70 image-roles=essential,client,rbd-aux

package rbd_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	mirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/topology"
	"github.com/testcontainers/testcontainers-go"
)

func TestRBDMirrorDocument(t *testing.T) {
	for _, setup := range []string{"Go", "Document", "Partial"} {
		t.Run(setup, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
			defer cancel()
			source, destination, sourceClient, destinationClient := harness.NewMultiClusterPair(t)
			imageRef := harness.NativeMirrorImage(t, "rbd-aux", harness.StaticFacts(source).Images.RBDAux)
			data, err := os.ReadFile("../../../topology/examples/rbd-mirror.json")
			if err != nil {
				t.Fatal(err)
			}
			opt, err := topology.DecodeRBDMirror(data, topology.MirrorBindings{Clusters: map[string]*ceph.Container{"east": source, "west": destination}})
			if err != nil {
				t.Fatal(err)
			}
			const pool = "tc-rbd-mirror"
			harness.RBDMultiClusterPool(t, ctx, source, sourceClient, pool)

			if setup == "Document" {
				readPolicy := func() []byte {
					return harness.RBDOutput(t, ctx, sourceClient, "mirror", "pool", "info", pool, "--format", "json")
				}
				before := readPolicy()
				partial, err := mirror.Run(ctx, imageRef, opt)
				if partial != nil {
					if cleanupErr := partial.Terminate(ctx); cleanupErr != nil {
						t.Error(cleanupErr)
					}
				}
				if partial != nil || err == nil {
					t.Fatalf("missing destination prerequisite: partial=%t err=%v", partial != nil, err)
				}
				if !bytes.Equal(before, readPolicy()) {
					t.Fatal("missing prerequisite changed mirror configuration")
				}
			}
			harness.RBDMultiClusterPool(t, ctx, destination, destinationClient, pool)
			if setup == "Go" {
				opt = mirror.WithConfig(mirror.Config{Source: source, Destination: destination, Pool: pool})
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
			status, err := link.WaitReceiverReady(ctx, "a")
			if err != nil || status.PeerID == "" || status.Daemons["a"].ContainerID != link.Daemons()[0].GetContainerID() {
				t.Fatalf("receiver identity: %+v %v", status, err)
			}
			const image = pool + "/replicated"
			const imageSize = 8 << 20
			before := harness.RBDMultiClusterPayload(imageSize, 23)
			if err := sourceClient.CopyToContainer(ctx, before, "/tmp/rbd-mirror-original", 0o600); err != nil {
				t.Fatal(err)
			}
			harness.ExecCommand(t, ctx, sourceClient, "rbd", "import", "/tmp/rbd-mirror-original", image,
				"--object-size", "1M", "--image-feature", "layering,exclusive-lock", "--no-progress")
			harness.ExecCommand(t, ctx, sourceClient, "rbd", "mirror", "image", "enable", image, "snapshot")
			harness.RBDMirrorReplayReady(t, ctx, link, "replicated", mirror.ModeSnapshot, "", "")
			harness.RBDMultiClusterWaitMirror(t, ctx, destinationClient, image, before)
			harness.RBDMultiClusterAssertPrimary(t, ctx, sourceClient, image, true)
			harness.RBDMultiClusterAssertPrimary(t, ctx, destinationClient, image, false)
		})
	}
}
