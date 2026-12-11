package finalize_test

import (
	"context"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/finalize"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
	"github.com/testcontainers/testcontainers-go"
)

// A test hands a kernel RBD mapping to its SUT. When the test fails, the
// failure archive keeps the mapping's evidence (kernel-clients.json) before
// the cleanups remove the SUT and then the mapping, and before the cluster is
// terminated. The collection does not change the test's verdict. This example
// is compiled, not run.
func ExampleFinalization_CollectKernelClient() {
	kernelClientTest := func(t *testing.T, identity *ceph.ClientConfig) {
		ctx := t.Context()
		cluster, err := ceph.Run(ctx, "quay.io/ceph/ceph:v20.2.5")
		finalization, ferr := finalize.TerminateOnCleanup(t, cluster, finalize.Config{Archive: true})
		if err != nil {
			t.Fatal(err)
		}
		if ferr != nil {
			t.Fatal(ferr)
		}
		facts, err := ceph.FactsOf(cluster)
		if err != nil {
			t.Fatal(err)
		}
		mapping, err := krbd.Run(ctx, facts.Images.Client, krbd.WithConfig(krbd.Config{
			Cluster: cluster, Client: identity, Pool: "krbd", Image: "volume",
		}))
		if mapping != nil {
			// The cleanups run in reverse order: the SUT goes first.
			finalization.Cleanup("terminate the mapping", func(ctx context.Context) error { return mapping.Terminate(ctx) })
			finalization.CollectKernelClient(diagnostics.KernelClientTarget{Name: "volume", Mapping: mapping})
		}
		if err != nil {
			t.Fatal(err)
		}
		sut, err := testcontainers.Run(ctx, "busybox:1.37.0", testcontainers.WithEntrypoint("sleep", "infinity"), mapping.WithDevice("/dev/xvdb"))
		if sut != nil {
			finalization.Cleanup("terminate the SUT", func(ctx context.Context) error { return sut.Terminate(ctx) })
		}
		if err != nil {
			t.Fatal(err)
		}
		// Run the SUT and assert.
	}
	_ = kernelClientTest
}
