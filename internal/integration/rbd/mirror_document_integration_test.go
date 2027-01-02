package rbd_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/config"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
	"github.com/testcontainers/testcontainers-go"
)

// TestMultiClusterRBDMirrorDocument starts a mirror from the example file. On the same
// pair it first checks that Run refuses a missing destination pool without a
// change, and that a failed daemon creation returns an owned partial result.
func TestMultiClusterRBDMirrorDocument(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	source, destination, sourceClient, destinationClient := harness.NewMultiClusterPair(t)
	imageRef := harness.NativeMirrorImage(t, "rbd-aux", harness.StaticFacts(source).Images.RBDAux)
	data, err := os.ReadFile("../../../config/examples/rbd-mirror.json")
	if err != nil {
		t.Fatal(err)
	}
	opt, err := config.DecodeRBDMirror(data, config.MirrorBindings{Clusters: map[string]*ceph.Container{"east": source, "west": destination}})
	if err != nil {
		t.Fatal(err)
	}
	const pool = "tc-rbd-mirror"
	harness.RBDMultiClusterPool(t, ctx, source, sourceClient, pool)

	readPolicy := func() []byte {
		return harness.RBDOutput(t, ctx, sourceClient, "mirror", "pool", "info", pool, "--format", "json")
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
	policy := readPolicy()
	refused, err := runMirror()
	if refused != nil || err == nil {
		t.Fatalf("missing destination prerequisite: partial=%t err=%v", refused != nil, err)
	}
	if !bytes.Equal(policy, readPolicy()) {
		t.Fatal("missing prerequisite changed mirror configuration")
	}
	harness.RBDMultiClusterPool(t, ctx, destination, destinationClient, pool)

	injected := errors.New("refuse daemon creation")
	partial, err := runMirror(testcontainers.CustomizeRequestOption(func(*testcontainers.GenericContainerRequest) error {
		return injected
	}))
	if partial == nil || !errors.Is(err, injected) {
		t.Fatalf("daemon failure: partial=%t err=%v", partial != nil, err)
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
}
