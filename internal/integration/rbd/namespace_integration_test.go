package rbd_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/expect"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func TestRBDNamespaces(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		host, name := mode.Host, mode.Name
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
			defer cancel()
			var opts []testcontainers.ContainerCustomizer
			if host {
				opts = append(opts, ceph.WithHostNetwork())
			}
			cluster, admin := harness.NewServiceCluster(t, opts...)
			const pool = "tc-rbd-namespaces"
			if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: pool}); err != nil {
				t.Fatal(err)
			}
			if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if err := rbd.InitPool(ctx, cluster, pool); err != nil {
					t.Fatal(err)
				}
			}
			blue, err := rbd.CreateNamespace(ctx, cluster, pool, "blue")
			if err != nil {
				t.Fatal(err)
			}
			red, err := rbd.CreateNamespace(ctx, cluster, pool, "red")
			if err != nil {
				t.Fatal(err)
			}
			if blue.Name() != "blue" || blue.PoolName() != pool {
				t.Fatal("namespace descriptor lost its native names")
			}
			if _, err := rbd.CreateNamespace(ctx, cluster, pool, "blue"); err == nil {
				t.Fatal("duplicate namespace creation was accepted")
			}
			harness.ExecCommand(t, ctx, admin, "rbd", "namespace", "create", "--pool", pool, "--namespace", "foreign")
			if _, err := rbd.CreateNamespace(ctx, cluster, pool, "foreign"); err == nil {
				t.Fatal("existing foreign namespace creation was accepted")
			}
			assertNamespaces := func(expected ...string) {
				t.Helper()
				names, err := rbd.ListNamespaces(ctx, cluster, pool)
				if err != nil || !slices.Equal(names, expected) {
					t.Fatalf("native namespaces=%v expected=%v error=%v", names, expected, err)
				}
			}
			assertNamespaces("blue", "foreign", "red")
			harness.ExecCommand(t, ctx, admin, "python3", "-c", rbdNamespaceAdminProbe, pool, "seed")
			if err := blue.Remove(ctx); err == nil {
				t.Fatal("nonempty namespace removal was accepted")
			}
			assertNamespaces("blue", "foreign", "red")
			identity, err := cluster.CreateClient(ctx, "rbd-blue", ceph.ClientCaps{
				Mon: "allow r",
				MGR: "profile rbd pool=" + pool + " namespace=blue",
				OSD: "profile rbd pool=" + pool + " namespace=blue",
			})
			if err != nil {
				t.Fatal(err)
			}
			ownedIdentities := []*ceph.ClientConfig{identity}
			t.Cleanup(func() {
				cleanup, stop := context.WithTimeout(context.Background(), 30*time.Second)
				defer stop()
				for _, identity := range ownedIdentities {
					if err := identity.Remove(cleanup); err != nil {
						t.Errorf("remove owned RBD client: %v", err)
					}
				}
			})
			readOnlyCaps := ceph.ClientCaps{
				Mon: "profile rbd",
				MGR: "profile rbd-read-only pool=" + pool + " namespace=blue",
				OSD: "profile rbd-read-only pool=" + pool + " namespace=blue",
			}
			if !harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityRBDReadOnlyPoolMetadata) {
				// The one grant that the profile lacks here: librbd lists the
				// pool metadata, kept in the default namespace, on every open.
				readOnlyCaps.OSD += ", allow class rbd metadata_list pool=" + pool + ` namespace="" object_prefix rbd_info`
			}
			reader, err := cluster.CreateClient(ctx, "rbd-blue-reader", readOnlyCaps)
			if err != nil {
				t.Fatal(err)
			}
			ownedIdentities = append(ownedIdentities, reader)
			caps, err := reader.Capabilities(ctx)
			if err != nil || caps != readOnlyCaps {
				t.Fatalf("native RBD read-only capabilities differ: %+v error=%v", caps, err)
			}
			image, _ := harness.IntegrationImages(t)
			client, err := testcontainers.Run(ctx, harness.NativeClientImage(t, image), identity.WithIdentity(),
				ceph.WithIdleEntrypoint(),
				testcontainers.WithWaitStrategy(wait.ForExec([]string{"python3", "-c", "import rados, rbd"})))
			if client != nil {
				testcontainers.CleanupContainer(t, client)
			}
			if err != nil {
				t.Fatal(err)
			}
			// A subprocess deadline also bounds native calls that are blocked below
			// the Go context. Each invocation creates a new authenticated session.
			for range 2 {
				harness.ExecCommand(t, ctx, client, "python3", "-c", `import subprocess, sys
subprocess.run([sys.executable, "-c", sys.argv[1], *sys.argv[2:]], timeout=40, check=True)`,
					rbdNamespaceScopedProbe, pool, identity.Name(), identity.KeyringPath())
			}
			readerClient, err := testcontainers.Run(ctx, harness.NativeClientImage(t, image), reader.WithIdentity(),
				ceph.WithIdleEntrypoint(),
				testcontainers.WithWaitStrategy(wait.ForExec([]string{"python3", "-c", "import rados, rbd"})))
			if readerClient != nil {
				testcontainers.CleanupContainer(t, readerClient)
			}
			if err != nil {
				t.Fatal(err)
			}
			status, err := harness.ObserveCluster(cluster).Status(ctx)
			if err != nil {
				t.Fatal(err)
			}
			poolState, err := harness.PoolHandle(t, ctx, cluster, pool).Status(ctx)
			if err != nil || poolState.ID <= 0 {
				t.Fatalf("native RBD namespace pool identity unavailable: %+v error=%v", poolState, err)
			}
			var nativeImage struct {
				ID string `json:"id"`
			}
			if err := json.Unmarshal(harness.RBDOutput(t, ctx, admin, "info", "--pool", pool, "--namespace", "blue", "shared", "--format", "json"), &nativeImage); err != nil || nativeImage.ID == "" {
				t.Fatal("native namespace image identity unavailable", err)
			}
			harness.ExecCommand(t, ctx, readerClient, "python3", "-c", `import subprocess, sys
subprocess.run([sys.executable, "-c", sys.argv[1], *sys.argv[2:]], timeout=40, check=True)`,
				rbdNamespaceReadOnlyProbe, pool, reader.Name(), reader.KeyringPath(), status.FSID, fmt.Sprint(poolState.ID), nativeImage.ID)
			// A fresh writer still reads and updates the same image after the
			// reader's denied writes, creation and foreign-namespace access.
			harness.ExecCommand(t, ctx, client, "python3", "-c", `import subprocess, sys
subprocess.run([sys.executable, "-c", sys.argv[1], *sys.argv[2:]], timeout=40, check=True)`,
				rbdNamespaceScopedProbe, pool, identity.Name(), identity.KeyringPath())
			// A crashed client is owned by this test, not a release/recycle
			// framework. Its image is removed explicitly after native watches
			// settle, before the namespace-removal assertions below.
			holder, err := testcontainers.Run(ctx, harness.NativeClientImage(t, image), identity.WithIdentity(),
				testcontainers.WithEntrypoint("python3", "-c", rbdNamespaceKilledHolder, pool, identity.User()),
				testcontainers.WithWaitStrategy(wait.ForLog("RBD_NAMESPACE_HELD").WithStartupTimeout(time.Minute)))
			if holder != nil {
				testcontainers.CleanupContainer(t, holder)
			}
			if err != nil {
				t.Fatal(err)
			}
			held, err := rbd.ImageClients(ctx, cluster, pool, "blue", "held")
			if err != nil {
				t.Fatal(err)
			}
			acquired, err := expect.ImageClients{Lock: expect.ExclusiveLockHeld, OwnerWatches: true}.Evaluate(*held)
			if err != nil || !acquired.Matched {
				t.Fatalf("owned RBD holder did not acquire a watch and exclusive lock: %v error=%v", acquired, err)
			}
			if err := holder.Terminate(ctx, testcontainers.StopTimeout(0)); err != nil {
				t.Fatal(err)
			}
			settle, stop := context.WithTimeout(ctx, time.Minute)
			defer stop()
			// The crashed holder's lock record outlives its watch, so only
			// the watchers are compared.
			unwatched := expect.ImageClients{Unwatched: true}
			for {
				held, err = rbd.ImageClients(settle, cluster, pool, "blue", "held")
				if err != nil {
					t.Fatal(err)
				}
				settled, err := unwatched.Evaluate(*held)
				if err != nil {
					t.Fatal(err)
				}
				if settled.Matched {
					break
				}
				select {
				case <-settle.Done():
					t.Fatalf("crashed owned RBD client's watch did not settle: %v: %v", settled, settle.Err())
				case <-time.After(time.Second):
				}
			}
			harness.ExecCommand(t, ctx, admin, "rbd", "rm", "--no-progress", pool+"/blue/held")
			// A namespace remains nonempty when its image is moved to trash.
			// Fixture removal must retain that recoverable data too.
			harness.ExecCommand(t, ctx, admin, "rbd", "trash", "move", "--pool", pool, "--namespace", "blue", "shared")
			if err := blue.Remove(ctx); err == nil {
				t.Fatal("namespace containing an image in trash was removed")
			}
			var trash []struct {
				ID   string `json:"id"`
				Name string `json:"name"`
			}
			if err := json.Unmarshal(harness.RBDOutput(t, ctx, admin, "trash", "list", "--pool", pool, "--namespace", "blue", "--format", "json"), &trash); err != nil || len(trash) != 1 || trash[0].Name != "shared" || trash[0].ID == "" {
				t.Fatalf("namespace removal damaged image trash: entries=%+v error=%v", trash, err)
			}
			harness.ExecCommand(t, ctx, admin, "rbd", "trash", "restore", "--pool", pool, "--namespace", "blue", trash[0].ID)
			harness.ExecCommand(t, ctx, admin, "python3", "-c", rbdNamespaceAdminProbe, pool, "verify-and-remove")
			for _, ns := range []*rbd.Namespace{blue, red} {
				if err := ns.Remove(ctx); err != nil {
					t.Fatal(err)
				}
				if err := ns.Remove(ctx); err != nil {
					t.Fatalf("namespace removal retry failed: %v", err)
				}
			}
			assertNamespaces("foreign")
			harness.ExecCommand(t, ctx, admin, "rbd", "namespace", "remove", "--pool", pool, "--namespace", "foreign")
			assertNamespaces()
			for _, identity := range ownedIdentities {
				if err := identity.Remove(ctx); err != nil {
					t.Fatal(err)
				}
			}
			t.Log("native librbd namespaces: independent bytes; RW principal remains healthy after profile rbd-read-only reads and writable-open/create/RADOS-write/foreign-namespace denials; nonempty removal preserves images; owned identities and namespaces removed")
		})
	}
}
