package mirror

import (
	"context"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
)

// SourceRBD runs rbd in the source setup client supervised: a canceled call
// stops the command before it returns, or returns a
// NativeCommandUnstoppedError whose Stop stops it.
func TestRBDMirrorSourceRBDStopsItsCommandWhenTheCallerCancels(t *testing.T) {
	hang := clustertest.NewHangingCommand(newRBDNamespacePolicyFixture(), func(argv []string) bool {
		return slices.Equal(argv, []string{"rbd", "info", "images/disk"})
	})
	link := newTestLink(t, hang, newRBDNamespacePolicyFixture(), Config{Pool: "images"})
	clustertest.AssertSupervisedStop[*ceph.NativeCommandUnstoppedError](t, hang, func(ctx context.Context) error {
		_, err := link.SourceRBD(ctx, "info", "images/disk")
		return err
	})
}

// A mirror policy step runs rbd mirror pool enable supervised, so a canceled
// setup cannot leave it running for the next mutation to race.
func TestRBDMirrorPolicyStepStopsItsCommandWhenTheCallerCancels(t *testing.T) {
	source, destination := newRBDNamespacePolicyFixture(), newRBDNamespacePolicyFixture()
	hang := clustertest.NewHangingCommand(source, func(argv []string) bool {
		return len(argv) > 4 && slices.Equal(argv[:4], []string{"rbd", "mirror", "pool", "enable"})
	})
	link := newTestLink(t, hang, destination, Config{Pool: "images", SourceNamespace: "ns-a", DestinationNamespace: "ns-b"})
	clustertest.AssertSupervisedStop[*ceph.NativeCommandUnstoppedError](t, hang, func(ctx context.Context) error {
		return link.pair.provisionPolicies(ctx)
	})
}
