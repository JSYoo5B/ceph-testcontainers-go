//go:build all || (integration && features && (!ci || (ci_short && (!ci_batch || ci_batch_cluster_fixtures))))

//ci: timeout=40m job-timeout=50 image-roles=essential,client,cephfs,rgw

package integration_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
)

// observeOSDIdentity reads the OSD map and the CRUSH tree.
func observeOSDIdentity(t *testing.T, ctx context.Context, cluster *ceph.Container) osdIdentityView {
	t.Helper()
	dump, err := cluster.Ceph(ctx, "osd", "dump", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	tree, err := cluster.Ceph(ctx, "osd", "tree", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	v, err := parseOSDIdentityView(dump, tree)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// Execute the real purge before losing its reply, then create a foreign native
// registration with another owned ID. These exercise cleanup retry and UUID
// rejection independently while preserving the same client data.
func TestOSDRemovalLifecycle(t *testing.T) {
	harness.ParallelWhenEnabled(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		host, name := mode.Host, mode.Name
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
			defer cancel()
			opts := []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(3))}
			if host {
				opts = append(opts, ceph.WithHostNetwork())
			}
			cluster, client := harness.NewServiceCluster(t, opts...)
			const pool = "tc-osd-removal"
			if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: pool, Application: "rados", Replicas: 2, MinSize: 1, PGNum: 8}); err != nil {
				t.Fatal(err)
			}
			if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
				t.Fatal(err)
			}
			for i := range 8 {
				payload := bytes.Repeat([]byte{byte(i + 1)}, 32<<10)
				if err := client.CopyToContainer(ctx, payload, "/tmp/osd-removal-payload", 0o600); err != nil {
					t.Fatal(err)
				}
				harness.ExecCommand(t, ctx, client, "rados", "-p", pool, "put", fmt.Sprintf("object-%d", i), "/tmp/osd-removal-payload")
			}
			verify := func() {
				t.Helper()
				for i := range 8 {
					harness.ExecCommand(t, ctx, client, "rados", "-p", pool, "get", fmt.Sprintf("object-%d", i), "/tmp/osd-removal-result")
					reader, err := client.CopyFileFromContainer(ctx, "/tmp/osd-removal-result")
					if err != nil {
						t.Fatal(err)
					}
					data, readErr := io.ReadAll(reader)
					_ = reader.Close()
					if readErr != nil || !bytes.Equal(data, bytes.Repeat([]byte{byte(i + 1)}, 32<<10)) {
						t.Fatalf("retained object-%d changed: bytes=%d error=%v", i, len(data), readErr)
					}
				}
			}
			verify()
			initial, err := harness.ObserveCluster(cluster).OSDStates(ctx)
			if err != nil {
				t.Fatal(err)
			}
			original := clusteraccess.OSDs(t, cluster)[0]
			originalCalls := &osdRemovalContainerCalls{Container: original.Container}
			original.Container = originalCalls
			// Single-MON fixtures use the embedded handle for their CLI, allowing
			// a response fault without replacing any Docker/native resource.
			if clusteraccess.ControlContainer(t, cluster) != cluster.Container {
				t.Fatal("expected the initial MON to provide the control CLI")
			}
			fault := &osdRemovalPurgeReplyFault{Container: cluster.Container, id: original.ID}
			cluster.Container = fault
			if err := original.Remove(ctx); !errors.Is(err, errOSDPurgeReplyLost) {
				t.Fatalf("real purge did not retain its lost reply error: %v", err)
			}
			if fault.purges.Load() != 1 || len(clusteraccess.OSDs(t, cluster)) != 3 {
				t.Fatal("uncertain purge lost cleanup ownership or repeated the purge")
			}
			actions, stops, terminations := fault.mutations.Load(), originalCalls.stops.Load(), originalCalls.terminations.Load()
			if _, err := cluster.AddOSD(ctx); err == nil || !strings.Contains(err.Error(), "before adding another OSD") {
				t.Fatalf("expected refusal containing %q, got %v", "before adding another OSD", err)
			}
			if err := original.Remove(ctx); err != nil {
				t.Fatal("retry uncertain purge", err)
			}
			if fault.purges.Load() != 1 || len(clusteraccess.OSDs(t, cluster)) != 2 {
				t.Fatal("purge retry repeated native purge or retained completed cleanup")
			}
			if fault.mutations.Load() != actions || originalCalls.stops.Load() != stops || originalCalls.terminations.Load() != terminations+1 {
				t.Fatal("pending Add or purge retry issued another native mutation/Stop or did not exclusively finish owned Docker cleanup")
			}
			if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
				t.Fatal(err)
			}
			verify()
			added, err := cluster.AddOSD(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
				t.Fatal(err)
			}
			states, err := harness.ObserveCluster(cluster).OSDStates(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if added.ID != original.ID || states[0].UUID == initial[0].UUID {
				t.Fatal("expected a newly owned registration to reuse the purged numeric ID with a different UUID")
			}
			verify()

			// This test actor explicitly removes a different OSD outside the API
			// and creates an unowned, down registration with its old number.
			foreignTarget := clusteraccess.OSDs(t, cluster)[1]
			harness.CephCommand(t, ctx, cluster, "osd", "crush", "reweight", fmt.Sprintf("osd.%d", foreignTarget.ID), "0")
			harness.CephCommand(t, ctx, cluster, "osd", "out", strconv.Itoa(foreignTarget.ID))
			if err := harness.ObserveCluster(cluster).WaitForPGClean(ctx); err != nil {
				t.Fatal(err)
			}
			safetyCtx, safetyCancel := context.WithTimeout(ctx, 30*time.Second)
			for {
				_, err := cluster.Ceph(safetyCtx, "osd", "safe-to-destroy", strconv.Itoa(foreignTarget.ID))
				if err == nil {
					break
				}
				select {
				case <-safetyCtx.Done():
					safetyCancel()
					t.Fatal("test actor did not observe safe-to-destroy", errors.Join(safetyCtx.Err(), err))
				case <-time.After(500 * time.Millisecond):
				}
			}
			safetyCancel()
			grace := 5 * time.Second
			if err := foreignTarget.Stop(ctx, &grace); err != nil {
				t.Fatal(err)
			}
			waitOSDPolicyState(t, ctx, cluster, expect.OSDs{Select: []ceph.OSDState{{ID: foreignTarget.ID}}, Up: false, In: false})
			harness.CephCommand(t, ctx, cluster, "osd", "purge", strconv.Itoa(foreignTarget.ID), "--yes-i-really-mean-it")
			foreignUUID := uuid.NewString()
			harness.CephCommand(t, ctx, cluster, "osd", "create", foreignUUID, strconv.Itoa(foreignTarget.ID))
			before := observeOSDIdentity(t, ctx, cluster)
			if before.OSDs[foreignTarget.ID].UUID != foreignUUID {
				t.Fatalf("foreign OSD registration was not independently observed: osd.%d %+v", foreignTarget.ID, before.OSDs[foreignTarget.ID])
			}
			mutations := fault.mutations.Load()
			foreignCalls := &osdRemovalContainerCalls{Container: foreignTarget.Container}
			foreignTarget.Container = foreignCalls
			if err := foreignTarget.Remove(ctx); err == nil || !strings.Contains(err.Error(), "UUID") {
				t.Fatalf("foreign same-ID OSD was not rejected by UUID: %v", err)
			}
			// Each side effect a rejected removal must not have is checked
			// and reported on its own. The map epoch may move for unrelated
			// reasons and is recorded, not compared.
			after := observeOSDIdentity(t, ctx, cluster)
			effects := osdRejectionSideEffects{MapChanges: osdIdentityChanges(before, after), Mutations: fault.mutations.Load() - mutations,
				Stops: foreignCalls.stops.Load(), Terminations: foreignCalls.terminations.Load(), EpochBefore: before.Epoch, EpochAfter: after.Epoch}
			t.Logf("OSD_FOREIGN_REJECTION osd.%d uuid=%s %+v", foreignTarget.ID, foreignUUID, effects)
			for _, problem := range effects.problems() {
				t.Errorf("foreign OSD rejection of osd.%d (uuid %s): %s", foreignTarget.ID, foreignUUID, problem)
			}
			if t.Failed() {
				t.FailNow()
			}
			if len(clusteraccess.OSDs(t, cluster)) != 3 {
				t.Fatal("foreign OSD rejection lost the old owned container cleanup handle")
			}
			verify()
			t.Log("real purge reply loss reconciled without another purge; pending ID reuse refused; fresh owned UUID and foreign same-ID rejection verified with eight retained 32KiB objects")
		})
	}
}
