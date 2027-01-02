package rbd_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	rbdexpect "github.com/JSYoo5B/ceph-testcontainers-go/rbd/expect"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
)

type rbdNamespaceBindingNativeImage struct {
	sourceID, destinationID, globalID string
}

func rbdNamespaceBindingNativeIdentity(t *testing.T, ctx context.Context, source, destination testcontainers.Container, pool string, mapping [2]string, mode string) rbdNamespaceBindingNativeImage {
	t.Helper()
	harness.RBDScopeAssertReplicaIdentity(t, ctx, source, destination, pool, mapping[0], mapping[1], "volume", mode)
	var result rbdNamespaceBindingNativeImage
	for index, site := range []struct {
		client testcontainers.Container
		ns     string
	}{{source, mapping[0]}, {destination, mapping[1]}} {
		var info struct {
			ID        *string `json:"id"`
			Mirroring *struct {
				GlobalID *string `json:"global_id"`
			} `json:"mirroring"`
		}
		if err := json.Unmarshal(harness.RBDOutput(t, ctx, site.client, "info", harness.RBDScopeImage(pool, site.ns, "volume"), "--format", "json"), &info); err != nil || info.ID == nil || *info.ID == "" || info.Mirroring == nil || info.Mirroring.GlobalID == nil || *info.Mirroring.GlobalID == "" {
			t.Fatal("independent native original image IDs missing", err)
		}
		global, err := uuid.Parse(*info.Mirroring.GlobalID)
		if err != nil || global == uuid.Nil || global.String() != *info.Mirroring.GlobalID {
			t.Fatal("independent mirrored global image identity is not a positive canonical UUID")
		}
		if index == 0 {
			result.sourceID, result.globalID = *info.ID, *info.Mirroring.GlobalID
		} else {
			result.destinationID = *info.ID
			if *info.Mirroring.GlobalID != result.globalID {
				t.Fatal("namespace binding delivered another image's replica")
			}
		}
	}
	return result
}

func testRBDNamespaceBinding(t *testing.T, host bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Minute)
	defer cancel()
	source, destination, sourceClient, destinationClient := harness.MirrorInitialPair(t, host)
	const pool = "tc-shared-binding"
	fixture := prepareNamespaces(t, ctx, source, destination, sourceClient, destinationClient, pool, 1, nil, func(index int) []byte { return harness.RBDMultiClusterPayload(2<<20, 23+31*index) })
	sourcePool := fixture.sourcePool
	destinationPool := fixture.destinationPool
	sourceStatus := fixture.sourceStatus
	destinationStatus := fixture.destinationStatus
	mappings := fixture.mappings
	controlPayloads := fixture.controlPayloads
	payloads := fixture.payloads
	owner := fixture.owner
	customizers := fixture.customizers
	base := fixture.base
	identity := fixture.identity
	views := fixture.views
	checkPolicies := fixture.checkPolicies
	check := func(phase string) []rbdmirror.ReceiverStatus {
		t.Helper()
		checkPolicies()
		statuses := make([]rbdmirror.ReceiverStatus, len(views))
		for index, view := range views {
			status, err := view.WaitReceiverReady(ctx)
			if err != nil || !status.Ready || status.SourceNamespace != mappings[index][0] || status.DestinationNamespace != mappings[index][1] || status.PeerID != identity.PeerUUID || status.SourceFSID != sourceStatus.FSID || status.DestinationFSID != destinationStatus.FSID || status.SourcePoolID != sourcePool.ID || status.DestinationPoolID != destinationPool.ID {
				t.Fatalf("%s bound scope readiness: %+v %v", phase, status, err)
			}
			harness.RBDReceiverNativeElection(t, ctx, owner, status, identity, mappings[index])
			if index > 0 {
				previous := statuses[0]
				if status.LeaderInstanceID != previous.LeaderInstanceID || status.LeaderDaemonName != previous.LeaderDaemonName || !slices.Equal(status.Instances, previous.Instances) || !slices.Equal(status.ExpectedDaemons, previous.ExpectedDaemons) {
					t.Fatalf("%s: the view of %q has the leader and instances %+v, the view of %q %+v", phase, mappings[index], status, mappings[0], previous)
				}
				for name, daemon := range status.Daemons {
					if daemon.ContainerID != previous.Daemons[name].ContainerID || daemon.ClientName != previous.Daemons[name].ClientName || daemon.InstanceID != previous.Daemons[name].InstanceID {
						t.Fatalf("%s: the daemon %s is %+v in the view of %q and %+v in the view of %q", phase, name, daemon, mappings[index], previous.Daemons[name], mappings[0])
					}
				}
			}
			statuses[index] = status
			encoded, _ := json.Marshal(map[string]any{"phase": phase, "mapping": mappings[index], "status": status})
			t.Logf("RBD_NAMESPACE_BINDING_READY %s", encoded)
		}
		checkPolicies()
		return statuses
	}
	receiver, err := owner.AddDaemon(ctx, "receiver")
	if err != nil || receiver == nil || owner.Container != receiver || customizers.Load() != 1 {
		t.Fatal("one explicit shared cohort failed", err)
	}
	initial := check("one-receiver")
	harness.RBDScenarioWaitTransmitPeer(t, ctx, owner.SourceRBD, pool, "destination")
	checkpoints := make([]uint64, len(mappings))
	for index, mapping := range mappings {
		if index == 2 {
			continue
		}
		if _, err := owner.SourceRBD(ctx, "mirror", "image", "enable", harness.RBDScopeImage(pool, mapping[0], "volume"), "snapshot"); err != nil {
			t.Fatal(err)
		}
		payloads[index] = harness.RBDMultiClusterPayload(2<<20, 41+43*index)
		harness.RBDScopeIO(t, ctx, sourceClient, "write", sourceStatus.FSID, pool, mapping[0], "volume", 0, payloads[index])
		checkpoints[index] = harness.RBDReceiverNativeSnapshot(t, ctx, sourceClient, pool, mapping[0], "volume")
	}
	images := make([]rbdNamespaceBindingNativeImage, len(mappings))
	verify := func(phase string) {
		t.Helper()
		seen := make(map[string]bool)
		for index, mapping := range mappings {
			mode := "snapshot"
			if index == 2 {
				mode = "journal"
			}
			harness.RBDScopeWaitBytes(t, ctx, destinationClient, destinationStatus.FSID, pool, mapping[1], "volume", payloads[index])
			harness.RBDScopeIO(t, ctx, sourceClient, "read", sourceStatus.FSID, pool, mapping[0], "volume", 0, payloads[index])
			image := rbdNamespaceBindingNativeIdentity(t, ctx, sourceClient, destinationClient, pool, mapping, mode)
			if seen[image.globalID] {
				t.Fatalf("%s: the image of %q has the global ID %s of an earlier image", phase, mapping, image.globalID)
			}
			seen[image.globalID] = true
			if images[index].globalID != "" && images[index] != image {
				t.Fatalf("%s: the images of %q are %+v, want the earlier %+v", phase, mapping, image, images[index])
			}
			images[index] = image
			t.Logf("RBD_NAMESPACE_BINDING_BYTES phase=%s mapping=%q mode=%s bytes=%d sha256=%x checkpoint_id=%d source_id=%s destination_id=%s global_id=%s", phase, mapping, mode, len(payloads[index]), sha256.Sum256(payloads[index]), checkpoints[index], image.sourceID, image.destinationID, image.globalID)
		}
		for role, site := range []struct {
			client testcontainers.Container
			fsid   string
		}{{sourceClient, sourceStatus.FSID}, {destinationClient, destinationStatus.FSID}} {
			for _, ns := range []string{"", "isolated"} {
				harness.RBDScopeIO(t, ctx, site.client, "read", site.fsid, pool, ns, "volume", 0, controlPayloads[role])
				harness.RBDScopeAssertUnmirrored(t, ctx, site.client, harness.RBDScopeImage(pool, ns, "volume"))
			}
		}
		checkPolicies()
	}
	verify("initial-distinct-payloads")
	grace := 2 * time.Second
	if err := receiver.Stop(ctx, &grace); err != nil {
		t.Fatal(err)
	}
	for _, view := range views {
		status, err := view.ReceiverStatus(ctx)
		if err != nil || status.Ready {
			t.Fatal("shared stopped receiver remained ready", err)
		}
	}
	cid := receiver.GetContainerID()
	if err := receiver.Start(ctx); err != nil {
		t.Fatal(err)
	}
	restarted := check("same-cid-restart")
	restart := rbdexpect.Receivers{Select: []rbdexpect.ReceiverDaemon{{Name: "receiver", Baseline: initial[0].Daemons["receiver"], Running: true, NewInstance: true}}}
	if result, err := restart.Evaluate(restarted[0]); receiver.GetContainerID() != cid || err != nil || !result.Matched {
		t.Fatalf("shared same-CID restart did not create fresh native instance: %v %v", result, err)
	}
	if err := receiver.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	for _, view := range views {
		zero, err := view.ReceiverStatus(ctx)
		if err != nil || zero.Ready || len(zero.Daemons) != 0 {
			t.Fatal("shared zero cohort adopted stale native member", err)
		}
	}
	if owner.Container != nil {
		t.Fatal("shared removal retained compatibility handle")
	}
	for index, mapping := range mappings {
		payloads[index] = harness.RBDMultiClusterPayload(2<<20, 101+19*index)
		harness.RBDScopeIO(t, ctx, sourceClient, "write", sourceStatus.FSID, pool, mapping[0], "volume", 0, payloads[index])
		if index != 2 {
			checkpoints[index] = harness.RBDReceiverNativeSnapshot(t, ctx, sourceClient, pool, mapping[0], "volume")
		}
	}
	replacement, err := owner.AddDaemon(ctx, "replacement")
	if err != nil || replacement == nil || replacement.GetContainerID() == cid || owner.Container != nil || customizers.Load() != 2 {
		t.Fatal("explicit shared replacement changed ownership/customizer semantics", err)
	}
	check("explicit-replacement")
	verify("zero-backlog-replaced-receiver")
	if _, err := owner.BindNamespace(ctx, "", " "); err == nil {
		t.Fatal("invalid sibling input reached binding authority")
	}
	if base[0].Mode == "init-only" {
		if view, err := owner.BindNamespace(ctx, "", ""); err == nil || view != nil {
			t.Fatalf("binding the init-only default namespace returned a view: %t, %v; want only an error", view != nil, err)
		}
	}
	if current := [2]harness.RBDReceiverIndependentPolicy{harness.RBDReceiverNativePolicy(t, ctx, sourceClient, pool, ""), harness.RBDReceiverNativePolicy(t, ctx, destinationClient, pool, "")}; current != base {
		t.Fatalf("the rejected binding changed the default policies: before=%+v after=%+v", base, current)
	}
	t.Logf("RBD_NAMESPACE_BINDING_COMPLETE customizers=%d owned_daemons=%d views=%d mappings=%q same_pool=%s", customizers.Load(), len(owner.Daemons()), len(views), mappings, pool)
}

type namespaceFixture struct {
	sourcePool, destinationPool     ceph.PoolState
	sourceStatus, destinationStatus ceph.Status
	mappings                        [][2]string
	controlPayloads                 [2][]byte
	payloads                        [][]byte
	oracle                          harness.MirrorInitialDockerOracle
	owner                           *rbdmirror.Container
	customizers                     *atomic.Int32
	base                            [2]harness.RBDReceiverIndependentPolicy
	identity                        harness.RBDReceiverIndependentIdentity
	views                           []*rbdmirror.Namespace
	checkPolicies                   func()
}

// prepareNamespaces binds three namespace pairs of one pool to one owner
// without daemons. A release that can map namespaces pairs different names;
// an older one mirrors a namespace only to the same name.
func prepareNamespaces(t *testing.T, ctx context.Context, source, destination *ceph.Container, sourceClient, destinationClient testcontainers.Container, pool string, replicas int, afterPools func(), payload func(int) []byte) *namespaceFixture {
	t.Helper()
	mappings := [][2]string{{"ns-a", "ns-b"}, {"ns-c", "ns-d"}, {"ns-e", "ns-f"}}
	if harness.RBDNamespaceMappingUnsupported(t, ctx, source) || harness.RBDNamespaceMappingUnsupported(t, ctx, destination) {
		for index := range mappings {
			mappings[index][1] = mappings[index][0]
		}
	}
	for _, cluster := range []*ceph.Container{source, destination} {
		if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: pool, PGNum: 8, Replicas: replicas, MinSize: 1}); err != nil {
			t.Fatal(err)
		}
		if err := rbd.InitPool(ctx, cluster, pool); err != nil {
			t.Fatal(err)
		}
		for _, ns := range []string{"ns-a", "ns-b", "ns-c", "ns-d", "ns-e", "ns-f", "isolated"} {
			if _, err := rbd.CreateNamespace(ctx, cluster, pool, ns); err != nil {
				t.Fatal(err)
			}
		}
		if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if afterPools != nil {
		afterPools()
	}
	sourcePool, err := harness.PoolHandle(t, ctx, source, pool).Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	destinationPool, err := harness.PoolHandle(t, ctx, destination, pool).Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sourceStatus, err := harness.ObserveCluster(source).Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	destinationStatus, err := harness.ObserveCluster(destination).Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	controlPayloads := [2][]byte{harness.RBDMultiClusterPayload(2<<20, 119), harness.RBDMultiClusterPayload(2<<20, 137)}
	for role, site := range []struct {
		client testcontainers.Container
		fsid   string
	}{{sourceClient, sourceStatus.FSID}, {destinationClient, destinationStatus.FSID}} {
		for _, ns := range []string{"", "isolated"} {
			harness.RBDScopeCreate(t, ctx, site.client, pool, ns, "volume", true)
			harness.RBDScopeIO(t, ctx, site.client, "write", site.fsid, pool, ns, "volume", 0, controlPayloads[role])
			harness.RBDScopeAssertUnmirrored(t, ctx, site.client, harness.RBDScopeImage(pool, ns, "volume"))
		}
	}
	payloads := make([][]byte, len(mappings))
	for index, mapping := range mappings {
		payloads[index] = payload(index)
		harness.RBDScopeCreate(t, ctx, sourceClient, pool, mapping[0], "volume", index == 2)
		harness.RBDScopeIO(t, ctx, sourceClient, "write", sourceStatus.FSID, pool, mapping[0], "volume", 0, payloads[index])
		harness.RBDScopeAssertUnmirrored(t, ctx, sourceClient, harness.RBDScopeImage(pool, mapping[0], "volume"))
	}
	oracle := harness.MirrorInitialNewDockerOracle(t, ctx)
	var customizers atomic.Int32
	owner, err := rbdmirror.Run(ctx, harness.NativeMirrorImage(t, "rbd-aux", harness.StaticFacts(source).Images.RBDAux), rbdmirror.WithConfig(rbdmirror.Config{Source: source, Destination: destination, Pool: pool, SourceNamespace: mappings[0][0], DestinationNamespace: mappings[0][1], NoInitialDaemons: true}), testcontainers.CustomizeRequestOption(func(*testcontainers.GenericContainerRequest) error { customizers.Add(1); return nil }))
	if owner != nil {
		cleanupRBDMirror(t, owner, 2*time.Minute)
	}
	if err != nil {
		t.Fatal(err)
	}
	base := [2]harness.RBDReceiverIndependentPolicy{harness.RBDReceiverNativePolicy(t, ctx, sourceClient, pool, ""), harness.RBDReceiverNativePolicy(t, ctx, destinationClient, pool, "")}
	// Without init-only, the fixture prepares the default namespace in image
	// mode, which mirrors nothing until an image is enabled.
	wantBase := "init-only"
	if mappings[0][0] == mappings[0][1] {
		wantBase = "image"
	}
	if base[0].Mode != wantBase || base[1].Mode != wantBase {
		t.Fatalf("the default namespaces have the policies %+v, want mode %s", base, wantBase)
	}
	identity := harness.RBDReceiverNativeIdentity(t, ctx, destinationClient, pool)
	// The caller configures existing sibling namespace policies explicitly. Bind
	// performs only readback; no second Run or peer/daemon bootstrap is involved.
	for index, mapping := range mappings {
		if index == 0 {
			continue
		}
		scope := "image"
		if index == 2 {
			scope = "pool"
		}
		for _, site := range []struct {
			command          func(context.Context, ...string) ([]byte, error)
			ns, remote, site string
		}{{owner.SourceRBD, mapping[0], mapping[1], "source"}, {owner.DestinationRBD, mapping[1], mapping[0], "destination"}} {
			args := []string{"mirror", "pool", "enable", "--site-name", site.site, rbdReceiverNativeScope(pool, site.ns), scope}
			if site.ns != site.remote {
				args = append(args, "--remote-namespace", site.remote)
			}
			if _, err := site.command(ctx, args...); err != nil {
				t.Fatal(err)
			}
		}
	}
	views := make([]*rbdmirror.Namespace, len(mappings))
	policies := make([][2]harness.RBDReceiverIndependentPolicy, len(mappings))
	for index, mapping := range mappings {
		views[index], err = owner.BindNamespace(ctx, mapping[0], mapping[1])
		if err != nil || views[index] == nil {
			t.Fatalf("bind %q: view returned: %t, %v", mapping, views[index] != nil, err)
		}
		policies[index] = [2]harness.RBDReceiverIndependentPolicy{harness.RBDReceiverNativePolicy(t, ctx, sourceClient, pool, mapping[0]), harness.RBDReceiverNativePolicy(t, ctx, destinationClient, pool, mapping[1])}
		wantScope := "image"
		if index == 2 {
			wantScope = "pool"
		}
		if policies[index][0].Mode != wantScope || policies[index][1].Mode != wantScope || policies[index][0].Remote != mapping[1] || policies[index][1].Remote != mapping[0] {
			t.Fatalf("the policies of %q are %+v, want mode %s and each other as the remote namespace", mapping, policies[index], wantScope)
		}
		zero, err := views[index].ReceiverStatus(ctx)
		if err != nil || zero.Ready || len(zero.Daemons) != 0 || zero.PeerID != identity.PeerUUID {
			t.Fatalf("zero shared owner binding: %+v %v", zero, err)
		}
	}
	if len(owner.Daemons()) != 0 || owner.Container != nil || customizers.Load() != 0 {
		t.Fatalf("binding left %d daemons, a container: %t and %d customizer runs, want none", len(owner.Daemons()), owner.Container != nil, customizers.Load())
	}
	oracle.AssertPolicyOnly(t, ctx, 2, "rbd-shared-bindings")
	checkPolicies := func() {
		t.Helper()
		if current := [2]harness.RBDReceiverIndependentPolicy{harness.RBDReceiverNativePolicy(t, ctx, sourceClient, pool, ""), harness.RBDReceiverNativePolicy(t, ctx, destinationClient, pool, "")}; current != base {
			t.Fatalf("the default policies changed: before=%+v after=%+v", base, current)
		}
		for index, mapping := range mappings {
			current := [2]harness.RBDReceiverIndependentPolicy{harness.RBDReceiverNativePolicy(t, ctx, sourceClient, pool, mapping[0]), harness.RBDReceiverNativePolicy(t, ctx, destinationClient, pool, mapping[1])}
			if current != policies[index] {
				t.Fatalf("original sibling policy changed: mapping=%q before=%+v after=%+v", mapping, policies[index], current)
			}
		}
		harness.RBDReceiverNativeOriginalClusterPool(t, ctx, sourceClient, pool, sourceStatus.FSID, sourcePool.ID)
		harness.RBDReceiverNativeOriginalClusterPool(t, ctx, destinationClient, pool, destinationStatus.FSID, destinationPool.ID)
		harness.RBDReceiverNativePeerMatches(t, harness.RBDReceiverNativeIdentity(t, ctx, destinationClient, pool), identity, base[0].MirrorUUID)
	}
	return &namespaceFixture{sourcePool: sourcePool, destinationPool: destinationPool, sourceStatus: sourceStatus, destinationStatus: destinationStatus, mappings: mappings, controlPayloads: controlPayloads, payloads: payloads, oracle: oracle, owner: owner, customizers: &customizers, base: base, identity: identity, views: views, checkPolicies: checkPolicies}
}
