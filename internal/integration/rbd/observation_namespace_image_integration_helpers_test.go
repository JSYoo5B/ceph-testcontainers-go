package rbd_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/rbdobservation"
	rbdexpect "github.com/JSYoo5B/ceph-testcontainers-go/rbd/expect"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
	"github.com/containerd/errdefs"
	"github.com/google/uuid"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

func testRBDNamespaceImageObservation(t *testing.T, host bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Minute)
	defer cancel()
	s := newRBDScopedImages(t, ctx, host)
	receiver, initial := s.firstReadiness(t, ctx)
	restarted := s.restartWatched(t, ctx, receiver, initial)
	s.replaceReceiver(t, ctx, receiver, restarted)
}

// rbdScopedImages is an image of the same name in each of three namespace
// pairs, mirrored by one owner.
type rbdScopedImages struct {
	*namespaceFixture
	pool                            string
	source, destination             *ceph.Container
	sourceClient, destinationClient testcontainers.Container
	setupCIDs                       []string
	sources                         []rbdScopedImageInfo
	// checkpoints, images and the fixture's payloads change as the phases
	// write and check the images.
	checkpoints []uint64
	images      []rbdNamespaceBindingNativeImage
}

func rbdMirrorDaemonNames(daemons []*rbdmirror.Daemon) []string {
	var names []string
	for _, daemon := range daemons {
		names = append(names, daemon.DaemonName)
	}
	return names
}

func rbdScopedImageMode(index int) string {
	if index == 2 {
		return "journal"
	}
	return "snapshot"
}

// newRBDScopedImages prepares the images and checks that they are not ready
// while no receiver runs.
func newRBDScopedImages(t *testing.T, ctx context.Context, host bool) *rbdScopedImages {
	t.Helper()
	opts := []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(2))}
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	source, destination, sourceClient, destinationClient := harness.NewMultiClusterPairWithContext(t, ctx, opts...)
	const pool = "tc-scoped-image"
	fixture := prepareNamespaces(t, ctx, source, destination, sourceClient, destinationClient, pool, 2, func() {
		for role, site := range []struct {
			cluster *ceph.Container
			client  testcontainers.Container
		}{{source, sourceClient}, {destination, destinationClient}} {
			rbdScopedImageHealth(t, ctx, site.cluster, site.client, []string{"source", "destination"}[role], "after-initial-pools")
		}
	}, func(index int) []byte { return rbdScopedImagePayload(index, "prepared") })
	s := &rbdScopedImages{namespaceFixture: fixture, pool: pool, source: source, destination: destination, sourceClient: sourceClient, destinationClient: destinationClient}
	s.checkpoints = make([]uint64, len(s.mappings))
	s.images = make([]rbdNamespaceBindingNativeImage, len(s.mappings))
	s.checkPolicies()
	s.setupCIDs = s.oracle.PolicyOnlyCLIIDs(t, ctx)
	if len(s.setupCIDs) != 2 {
		t.Fatalf("the fixture's session has the setup containers %q, want 2", s.setupCIDs)
	}
	for index, mapping := range s.mappings {
		if index < 2 {
			if _, err := s.owner.SourceRBD(ctx, "mirror", "image", "enable", harness.RBDScopeImage(s.pool, mapping[0], "volume"), "snapshot"); err != nil {
				t.Fatal(err)
			}
		}
	}
	s.sources = make([]rbdScopedImageInfo, len(s.mappings))
	for index, mapping := range s.mappings {
		mode := rbdScopedImageMode(index)
		s.sources[index] = rbdScopedImageReadInfo(t, ctx, s.sourceClient, s.pool, mapping[0], mode)
		zero, queryErr := s.views[index].ImageStatus(ctx, "volume")
		// Destination info may still return ENOENT. A useful source observation
		// with a retryable query error is valid; it cannot claim replay readiness.
		if zero.ReplayReady || zero.SourceImageID != s.sources[index].id || zero.GlobalID != s.sources[index].globalID || string(zero.Mode) != mode || zero.SourceNamespace != mapping[0] || zero.DestinationNamespace != mapping[1] {
			t.Fatalf("zero scoped image observation lost original source: %+v %v", zero, queryErr)
		}
		encoded, _ := json.Marshal(map[string]any{"phase": "zero-original-cohort", "mapping": mapping, "report": zero, "query_error": queryErr != nil})
		t.Logf("RBD_NAMESPACE_IMAGE_PENDING %s", encoded)
	}
	// This wait completes before Add. It proves bounded non-readiness, not an
	// in-flight first-witness barrier or permission to adopt a later cohort.
	zeroCtx, stopZero := context.WithTimeout(ctx, 10*time.Second)
	zero, zeroErr := s.views[0].WaitReplayReady(zeroCtx, "volume")
	stopZero()
	if !errors.Is(zeroErr, context.DeadlineExceeded) || zero.ReplayReady || zero.SourceImageID != s.sources[0].id || zero.GlobalID != s.sources[0].globalID || string(zero.Mode) != "snapshot" {
		t.Fatalf("completed zero-cohort wait differs: %+v %v", zero, zeroErr)
	}
	s.oracle.AssertPolicyOnly(t, ctx, 2, "rbd-scoped-image-zero-observation")
	if len(s.owner.Daemons()) != 0 || s.customizers.Load() != 0 {
		t.Fatalf("reading the image status started %d receivers and ran %d customizers, want none", len(s.owner.Daemons()), s.customizers.Load())
	}
	return s
}

// firstReadiness adds a receiver and waits until it replays every image.
func (s *rbdScopedImages) firstReadiness(t *testing.T, ctx context.Context) (*rbdmirror.Daemon, []rbdmirror.ImageStatus) {
	t.Helper()
	receiver, err := s.owner.AddDaemon(ctx, "receiver")
	if err != nil {
		t.Fatalf("add the receiver: %v", err)
	}
	if receiver == nil || s.owner.Container != receiver || s.customizers.Load() != 1 {
		t.Fatalf("the added receiver is the owner's container: %t, after %d customizer runs; want true after 1", receiver != nil && s.owner.Container == receiver, s.customizers.Load())
	}
	harness.RBDScenarioWaitTransmitPeer(t, ctx, s.owner.SourceRBD, s.pool, "destination")
	s.write(t, ctx, "initial")
	initial := s.check(t, ctx, "initial", receiver)
	s.verify(t, ctx, "initial")
	return receiver, initial
}

func (s *rbdScopedImages) write(t *testing.T, ctx context.Context, phase string) {
	t.Helper()
	for index, mapping := range s.mappings {
		s.payloads[index] = rbdScopedImagePayload(index, phase)
		harness.RBDScopeIO(t, ctx, s.sourceClient, "write", s.sourceStatus.FSID, s.pool, mapping[0], "volume", 0, s.payloads[index])
		if index < 2 {
			s.checkpoints[index] = harness.RBDReceiverNativeSnapshot(t, ctx, s.sourceClient, s.pool, mapping[0], "volume")
			t.Logf("RBD_NAMESPACE_IMAGE_CHECKPOINT phase=%s mapping=%q source_snapshot_id=%d", phase, mapping, s.checkpoints[index])
		}
	}
}

func (s *rbdScopedImages) check(t *testing.T, ctx context.Context, phase string, worker *rbdmirror.Daemon) []rbdmirror.ImageStatus {
	t.Helper()
	s.checkPolicies()
	if members := s.owner.Daemons(); len(members) != 1 || members[0] != worker {
		t.Fatalf("%s: the owner has the daemons %q, want only %s", phase, rbdMirrorDaemonNames(members), worker.DaemonName)
	}
	seenSource, seenDestination, seenGlobal := map[string]bool{}, map[string]bool{}, map[string]bool{}
	reports := make([]rbdmirror.ImageStatus, len(s.views))
	for index, view := range s.views {
		mode := rbdScopedImageMode(index)
		scopedCtx := rbdNamespaceObservationContext(t, ctx, "scoped/"+phase+"/"+s.mappings[index][0])
		waited, err := view.WaitReplayReady(scopedCtx, "volume")
		if err != nil || !waited.ReplayReady {
			t.Fatalf("%s scoped wait: %+v %v", phase, waited, err)
		}
		report, err := view.ImageStatus(scopedCtx, "volume")
		if err != nil || !report.ReplayReady {
			t.Fatalf("%s scoped status: %+v %v", phase, report, err)
		}
		image := rbdNamespaceBindingNativeIdentity(t, ctx, s.sourceClient, s.destinationClient, s.pool, s.mappings[index], mode)
		if image.sourceID != s.sources[index].id || image.globalID != s.sources[index].globalID || s.images[index].globalID != "" && s.images[index] != image {
			t.Fatalf("%s: the images of %q are %+v, want source %+v and the earlier %+v", phase, s.mappings[index], image, s.sources[index], s.images[index])
		}
		if seenSource[image.sourceID] || seenDestination[image.destinationID] || seenGlobal[image.globalID] {
			t.Fatalf("%s: the image %+v of %q shares an ID with an earlier one: source %v, destination %v, global %v", phase, image, s.mappings[index], seenSource, seenDestination, seenGlobal)
		}
		seenSource[image.sourceID], seenDestination[image.destinationID], seenGlobal[image.globalID] = true, true, true
		s.images[index] = image
		native := rbdexpect.MirrorImage{Select: rbdmirror.ImageStatus{Pool: s.pool, Name: "volume", SourceNamespace: s.mappings[index][0], DestinationNamespace: s.mappings[index][1], Mode: rbdmirror.Mode(mode),
			SourceImageID: image.sourceID, DestinationImageID: image.destinationID, GlobalID: image.globalID}, Replaying: true, Daemon: worker.DaemonName}
		for _, observed := range []rbdmirror.ImageStatus{waited, report} {
			if result, err := native.Evaluate(observed); err != nil || !result.Matched {
				t.Fatalf("%s scoped report differs from native identities: %v %v", phase, result, err)
			}
		}
		if waited.InstanceID != report.InstanceID {
			t.Fatalf("%s: the wait for %q names the instance %s, the status %s", phase, s.mappings[index], waited.InstanceID, report.InstanceID)
		}
		process := rbdScopedImageAttribution(t, ctx, s.oracle, worker, s.destinationClient, s.pool, s.mappings[index], s.identity, report)
		if index > 0 && report.InstanceID != reports[0].InstanceID {
			t.Fatalf("%s: %q is replayed by the instance %s, %q by %s", phase, s.mappings[index], report.InstanceID, s.mappings[0], reports[0].InstanceID)
		}
		reports[index] = report
		encoded, _ := json.Marshal(map[string]any{"phase": phase, "mapping": s.mappings[index], "report": report, "worker_cid": worker.GetContainerID(), "worker_started_at": process.startedAt, "native_instance": report.InstanceID, "source_fsid": s.sourceStatus.FSID, "destination_fsid": s.destinationStatus.FSID, "source_pool_id": s.sourcePool.ID, "destination_pool_id": s.destinationPool.ID, "source_client_cid": s.sourceClient.GetContainerID(), "destination_client_cid": s.destinationClient.GetContainerID()})
		t.Logf("RBD_NAMESPACE_IMAGE_READY %s", encoded)
	}
	legacy, err := s.owner.ImageStatus(rbdNamespaceObservationContext(t, ctx, "owner/"+phase), "volume")
	if err != nil {
		t.Fatalf("%s legacy owner image observation failed: %v", phase, err)
	}
	result, err := rbdexpect.MirrorImage{Select: reports[0], Replaying: true}.Evaluate(legacy)
	if err != nil || !result.Matched {
		t.Fatalf("%s legacy owner escaped original mapping/mode: %v %v", phase, result, err)
	}
	s.checkPolicies()
	return reports
}

func (s *rbdScopedImages) verify(t *testing.T, ctx context.Context, phase string) {
	t.Helper()
	for index, mapping := range s.mappings {
		harness.RBDScopeWaitBytes(t, ctx, s.destinationClient, s.destinationStatus.FSID, s.pool, mapping[1], "volume", s.payloads[index])
		harness.RBDScopeIO(t, ctx, s.sourceClient, "read", s.sourceStatus.FSID, s.pool, mapping[0], "volume", 0, s.payloads[index])
		mode := rbdScopedImageMode(index)
		current := rbdNamespaceBindingNativeIdentity(t, ctx, s.sourceClient, s.destinationClient, s.pool, mapping, mode)
		if current != s.images[index] || index < 2 && s.checkpoints[index] == 0 || index == 2 && s.checkpoints[index] != 0 {
			t.Fatalf("%s: the images of %q are %+v with checkpoint %d, want %+v and a checkpoint only in snapshot mode (mode %s)", phase, mapping, current, s.checkpoints[index], s.images[index], mode)
		}
		// The source ID is positively retained by RBDReceiverNativeSnapshot;
		// exact fresh replica bytes prove its nonce checkpoint effect. Do not
		// invent a destination snapshot-ID equality schema.
		t.Logf("RBD_NAMESPACE_IMAGE_BYTES phase=%s mapping=%q mode=%s bytes=%d sha256=%x source_snapshot_id=%d source_id=%s destination_id=%s global_id=%s", phase, mapping, mode, len(s.payloads[index]), sha256.Sum256(s.payloads[index]), s.checkpoints[index], current.sourceID, current.destinationID, current.globalID)
	}
	for role, site := range []struct {
		client testcontainers.Container
		fsid   string
	}{{s.sourceClient, s.sourceStatus.FSID}, {s.destinationClient, s.destinationStatus.FSID}} {
		for _, ns := range []string{"", "isolated"} {
			harness.RBDScopeIO(t, ctx, site.client, "read", site.fsid, s.pool, ns, "volume", 0, s.controlPayloads[role])
			harness.RBDScopeAssertUnmirrored(t, ctx, site.client, harness.RBDScopeImage(s.pool, ns, "volume"))
		}
	}
	s.checkPolicies()
}

func (s *rbdScopedImages) nonReady(t *testing.T, ctx context.Context, phase string) {
	t.Helper()
	for index, view := range s.views {
		report, err := view.ImageStatus(ctx, "volume")
		expected := s.images[index]
		var result rbdexpect.MirrorImageEvaluation
		if err == nil {
			pinned := rbdmirror.ImageStatus{Pool: s.pool, Name: "volume", SourceNamespace: s.mappings[index][0], DestinationNamespace: s.mappings[index][1],
				SourceImageID: expected.sourceID, DestinationImageID: expected.destinationID, GlobalID: expected.globalID}
			result, err = rbdexpect.MirrorImage{Select: pinned}.Evaluate(report)
		}
		if err != nil || !result.Matched {
			t.Fatalf("%s stale native report became ready/adopted images: %v %v", phase, result, err)
		}
		encoded, _ := json.Marshal(map[string]any{"phase": phase, "mapping": s.mappings[index], "report": report})
		t.Logf("RBD_NAMESPACE_IMAGE_PENDING %s", encoded)
	}
	waitCtx, stop := context.WithTimeout(ctx, 10*time.Second)
	last, err := s.views[0].WaitReplayReady(waitCtx, "volume")
	stop()
	if !errors.Is(err, context.DeadlineExceeded) || last.ReplayReady || last.SourceImageID != s.images[0].sourceID || last.GlobalID != s.images[0].globalID {
		t.Fatalf("%s non-ready wait lost identity/deadline: %+v %v", phase, last, err)
	}
	s.checkPolicies()
}

// restartWatched stops and starts the receiver while watches follow two of
// the images and the receiver.
func (s *rbdScopedImages) restartWatched(t *testing.T, ctx context.Context, receiver *rbdmirror.Daemon, initial []rbdmirror.ImageStatus) []rbdmirror.ImageStatus {
	t.Helper()
	cid := receiver.GetContainerID()
	originalProcess := rbdScopedImageRawProcess(t, ctx, s.oracle, receiver, true)
	// Each read queues for the same owner gate and can then spend 30 seconds
	// querying Ceph. Open the receiver watch first, then both image watches.
	// Leave room for all three baselines and the stop before the next poll.
	cfg := ceph.WatchConfig{Interval: 2 * time.Minute, Buffer: 64}
	began := time.Now()
	rw, err := s.views[1].WatchReceivers(rbdNamespaceObservationContext(t, ctx, "receiver-watch/"+s.mappings[1][0]), cfg, receiver.DaemonName)
	t.Logf("receiver %s watch baseline: elapsed=%s deadline=%t err=%v", s.mappings[1][0], time.Since(began), errors.Is(err, context.DeadlineExceeded), err)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rw.Stop() })
	receivers := &rbdMirrorWatchStream[rbdmirror.ReceiverWatchEvent]{name: "bound receiver", events: rw.Events(), stop: rw.Stop, meta: func(e rbdmirror.ReceiverWatchEvent) (uint64, ceph.WatchEventKind) {
		// A gap carries no payload; record counts and logs it.
		if e.Kind == ceph.WatchGap {
			return e.Sequence, e.Kind
		}
		r := *e.Payload
		if r.Pool != s.pool || r.SourceFSID != s.sourceStatus.FSID || r.DestinationFSID != s.destinationStatus.FSID || r.SourceNamespace != s.mappings[1][0] || r.DestinationNamespace != s.mappings[1][1] || r.PeerID != s.identity.PeerUUID || len(r.ExpectedDaemons) != 1 || r.ExpectedDaemons[0] != receiver.DaemonName || r.Daemons[receiver.DaemonName].ContainerID != receiver.GetContainerID() {
			t.Fatalf("bound receiver lost its mapping, peer or cohort: %+v", r)
		}
		return e.Sequence, e.Kind
	}}
	receiverBaseline := receivers.await(t, time.Second, "baseline", func(e rbdmirror.ReceiverWatchEvent) bool { return e.Kind == ceph.WatchBaseline && e.Payload.Ready })
	// Both mappings have an image called volume. check independently pinned
	// their distinct local and global IDs using each site's native CLI.
	watches := make([]*rbdMirrorWatchStream[rbdmirror.ImageWatchEvent], 2)
	for i := range watches {
		began := time.Now()
		w, err := s.views[i].WatchImage(rbdNamespaceObservationContext(t, ctx, "image-watch/"+s.mappings[i][0]), cfg, "volume")
		t.Logf("image %s watch baseline: elapsed=%s deadline=%t err=%v", s.mappings[i][0], time.Since(began), errors.Is(err, context.DeadlineExceeded), err)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = w.Stop() })
		watches[i] = &rbdMirrorWatchStream[rbdmirror.ImageWatchEvent]{name: s.mappings[i][0], events: w.Events(), stop: w.Stop, meta: func(e rbdmirror.ImageWatchEvent) (uint64, ceph.WatchEventKind) {
			if e.Kind != ceph.WatchGap {
				if err := checkScopedWatchImage(initial[i], *e.Payload); err != nil {
					t.Fatalf("watch for %v: %v", s.mappings[i], err)
				}
			}
			return e.Sequence, e.Kind
		}}
		watches[i].await(t, time.Second, "baseline", func(e rbdmirror.ImageWatchEvent) bool {
			return e.Kind == ceph.WatchBaseline && e.Payload.ReplayReady && e.Payload.SourcePrimary
		})
	}
	// An unchanged stopped state emits nothing. Finish Stop before the
	// earliest possible poll so its changed sample cannot straddle Stop.
	firstPoll := receiverBaseline.Started.Add(cfg.Interval)
	stopCtx, cancelStop := context.WithDeadline(ctx, firstPoll)
	grace := 2 * time.Second
	err = receiver.Stop(stopCtx, &grace)
	stoppedAt := time.Now()
	cancelStop()
	if err != nil || !stoppedAt.Before(firstPoll) {
		t.Fatalf("receiver Stop missed the first poll boundary (time left %s): %v", firstPoll.Sub(stoppedAt), err)
	}
	t.Logf("receiver %s Stop returned at %s, %s before the earliest next poll", receiver.DaemonName, stoppedAt.UTC().Format(time.RFC3339Nano), firstPoll.Sub(stoppedAt))
	rbdScopedImageRawProcess(t, ctx, s.oracle, receiver, false)
	s.nonReady(t, ctx, "stopped-original")
	for _, stream := range watches {
		stream.await(t, 4*time.Minute, "same receiver stopped", func(e rbdmirror.ImageWatchEvent) bool { return scopedImageObservedStop(e, stoppedAt) })
	}
	receivers.await(t, 4*time.Minute, "same receiver stopped", func(e rbdmirror.ReceiverWatchEvent) bool {
		return !e.Started.Before(stoppedAt) && !e.Payload.Ready && !e.Payload.Daemons[receiver.DaemonName].Running
	})
	s.write(t, ctx, "same-cid-restart")
	if err := receiver.Start(ctx); err != nil {
		t.Fatal(err)
	}
	restarted := s.check(t, ctx, "same-cid-restart", receiver)
	currentProcess := rbdScopedImageRawProcess(t, ctx, s.oracle, receiver, true)
	fresh, freshErr := rbdexpect.MirrorImage{Select: initial[0], Replaying: true, NewInstance: true}.Evaluate(restarted[0])
	if receiver.GetContainerID() != cid || !currentProcess.startedAt.After(originalProcess.startedAt) {
		t.Fatalf("the restart left container %s started at %s, want %s started after %s", receiver.GetContainerID(), currentProcess.startedAt, cid, originalProcess.startedAt)
	}
	if freshErr != nil || !fresh.Matched {
		t.Fatalf("the restarted receiver is not a new instance: %v %v", fresh, freshErr)
	}
	s.verify(t, ctx, "same-cid-restart")
	// Write and checkpoint only ns-a/volume. Its sibling keeps its earlier
	// bytes and checkpoint. Watch reports replay state and identity; data
	// delivery is proved independently for each image after the restart.
	prior := s.checkpoints[0]
	s.payloads[0] = rbdScopedImagePayload(0, "selected-watch-checkpoint")
	harness.RBDScopeIO(t, ctx, s.sourceClient, "write", s.sourceStatus.FSID, s.pool, s.mappings[0][0], "volume", 0, s.payloads[0])
	s.checkpoints[0] = harness.RBDReceiverNativeSnapshot(t, ctx, s.sourceClient, s.pool, s.mappings[0][0], "volume")
	if s.checkpoints[0] <= prior {
		t.Fatalf("selected image checkpoint %d follows %d", s.checkpoints[0], prior)
	}
	s.verify(t, ctx, "selected-watch-checkpoint")
	for i, stream := range watches {
		stream.await(t, 4*time.Minute, "new receiving instance", func(e rbdmirror.ImageWatchEvent) bool {
			return e.Payload.ReplayReady && e.Payload.InstanceID == restarted[i].InstanceID
		})
		stream.finish(t)
	}
	receivers.await(t, 4*time.Minute, "new receiving instance", func(e rbdmirror.ReceiverWatchEvent) bool {
		return e.Payload.Ready && e.Payload.Daemons[receiver.DaemonName].InstanceID == restarted[1].InstanceID
	})
	receivers.finish(t)
	return restarted
}

// replaceReceiver removes the receiver, adds another one and ends the owner.
func (s *rbdScopedImages) replaceReceiver(t *testing.T, ctx context.Context, receiver *rbdmirror.Daemon, restarted []rbdmirror.ImageStatus) {
	t.Helper()
	cid := receiver.GetContainerID()
	if err := receiver.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	rbdScopedImageRemoved(t, ctx, s.oracle, cid)
	if s.owner.Container != nil || len(s.owner.Daemons()) != 0 {
		t.Fatalf("after the removal the owner still has a container (%t) and the daemons %q", s.owner.Container != nil, rbdMirrorDaemonNames(s.owner.Daemons()))
	}
	s.nonReady(t, ctx, "removed-original")
	s.write(t, ctx, "explicit-replacement")
	replacement, err := s.owner.AddDaemon(ctx, "replacement")
	if err != nil {
		t.Fatalf("add the replacement: %v", err)
	}
	if replacement.GetContainerID() == cid || s.owner.Container != nil || s.customizers.Load() != 2 {
		t.Fatalf("the replacement is %s (removed: %s), the owner has a container: %t, after %d customizer runs; want a new container, false and 2", replacement.GetContainerID(), cid, s.owner.Container != nil, s.customizers.Load())
	}
	replaced := s.check(t, ctx, "explicit-replacement", replacement)
	if result, err := (rbdexpect.MirrorImage{Select: restarted[0], Replaying: true, NewInstance: true}).Evaluate(replaced[0]); err != nil || !result.Matched {
		t.Fatalf("new container adopted the retired original native instance: %v %v", result, err)
	}
	s.verify(t, ctx, "explicit-replacement")
	for role, site := range []struct {
		cluster *ceph.Container
		client  testcontainers.Container
	}{{s.source, s.sourceClient}, {s.destination, s.destinationClient}} {
		rbdScopedImageHealth(t, ctx, site.cluster, site.client, []string{"source", "destination"}[role], "after-final-data")
	}
	s.cleanup(t, cid, replacement.GetContainerID())
}

// cleanup ends the owner and checks that its setup containers and receivers
// are gone.
func (s *rbdScopedImages) cleanup(t *testing.T, receivers ...string) {
	t.Helper()
	cleanup, finish := context.WithTimeout(context.Background(), 2*time.Minute)
	defer finish()
	if err := s.owner.Terminate(cleanup); err != nil {
		t.Fatal(err)
	}
	for _, original := range append(s.setupCIDs, receivers...) {
		rbdScopedImageRemoved(t, cleanup, s.oracle, original)
	}
	s.oracle.AssertPolicyOnly(t, cleanup, 0, "rbd-scoped-image-owner-cleanup")
	t.Logf("RBD_NAMESPACE_IMAGE_CLEANUP engine=%s owner_containers=%d remaining=0", s.oracle.Engine, len(s.setupCIDs)+len(receivers))
	t.Logf("RBD_NAMESPACE_IMAGE_COMPLETE views=%d customizers=%d mappings=%q pool=%s", len(s.views), s.customizers.Load(), s.mappings, s.pool)
}

func rbdScopedImagePayload(index int, phase string) []byte {
	payload := harness.RBDMultiClusterPayload(2<<20, 31+47*index)
	nonce := []byte("rbd-scoped-image/" + phase + "/" + uuid.NewString())
	copy(payload, nonce)
	copy(payload[len(payload)-len(nonce):], nonce)
	return payload
}

type rbdScopedImageInfo struct{ id, globalID string }

func rbdScopedImageReadInfo(t *testing.T, parent context.Context, client testcontainers.Container, pool, namespace, mode string) rbdScopedImageInfo {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	var info struct {
		ID        *string `json:"id"`
		Name      *string `json:"name"`
		Mirroring *struct {
			GlobalID *string `json:"global_id"`
			Mode     *string `json:"mode"`
			State    *string `json:"state"`
			Primary  *bool   `json:"primary"`
		} `json:"mirroring"`
	}
	data := harness.RBDOutput(t, ctx, client, "info", harness.RBDScopeImage(pool, namespace, "volume"), "--format", "json")
	if err := json.Unmarshal(data, &info); err != nil || info.ID == nil || *info.ID == "" || info.Name == nil || *info.Name != "volume" || info.Mirroring == nil || info.Mirroring.GlobalID == nil || *info.Mirroring.GlobalID == "" || info.Mirroring.Mode == nil || *info.Mirroring.Mode != mode || info.Mirroring.State == nil || *info.Mirroring.State != "enabled" || info.Mirroring.Primary == nil || !*info.Mirroring.Primary {
		t.Fatalf("rbd info of %s/%s: %v, want an enabled primary image named volume in %s mode: %s", pool, namespace, err, mode, data)
	}
	id, err := uuid.Parse(*info.Mirroring.GlobalID)
	if err != nil || id == uuid.Nil || id.String() != *info.Mirroring.GlobalID {
		t.Fatalf("the source global ID %q is not a canonical UUID: %v", *info.Mirroring.GlobalID, err)
	}
	return rbdScopedImageInfo{*info.ID, *info.Mirroring.GlobalID}
}

type rbdScopedImageProcess struct {
	startedAt time.Time
	pid       int
}

func rbdScopedImageRawProcess(t *testing.T, parent context.Context, oracle harness.MirrorInitialDockerOracle, worker *rbdmirror.Daemon, running bool) rbdScopedImageProcess {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	requireRBDScopedEngine(t, ctx, oracle)
	cid := worker.GetContainerID()
	if !rbdScopedImageFullCID(cid) {
		t.Fatalf("the worker's container ID %q is not a full ID", cid)
	}
	inspected, err := oracle.Client.ContainerInspect(ctx, cid, mobycl.ContainerInspectOptions{})
	if err != nil || inspected.Container.ID != cid || inspected.Container.State == nil || inspected.Container.Config == nil {
		t.Fatalf("inspect the worker container %s: %+v, %v", cid, inspected.Container.State, err)
	}
	state := inspected.Container.State
	start, err := time.Parse(time.RFC3339Nano, state.StartedAt)
	if err != nil || start.IsZero() || state.Paused || state.Restarting || state.Dead || state.Error != "" || state.Running != running || running && (state.Status != "running" || state.Pid <= 0) || !running && state.Status != "exited" {
		t.Fatalf("the worker container %s has the state %+v (start time error %v), want running=%t", cid, *state, err, running)
	}
	actual, err := worker.State(ctx)
	if err != nil || actual == nil || actual.StartedAt != state.StartedAt || actual.Pid != state.Pid || actual.Running != state.Running {
		t.Fatalf("the worker handle reports the state %+v, %v; the engine reports %+v", actual, err, *state)
	}
	requireRBDScopedEngine(t, ctx, oracle)
	return rbdScopedImageProcess{start, state.Pid}
}

func rbdScopedImageAttribution(t *testing.T, parent context.Context, oracle harness.MirrorInitialDockerOracle, worker *rbdmirror.Daemon, destination testcontainers.Container, pool string, mapping [2]string, identity harness.RBDReceiverIndependentIdentity, report rbdmirror.ImageStatus) rbdScopedImageProcess {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	before := rbdScopedImageRawProcess(t, ctx, oracle, worker, true)
	var status struct {
		Name     *string `json:"name"`
		GlobalID *string `json:"global_id"`
		State    *string `json:"state"`
		Service  *struct {
			ServiceID  *string `json:"service_id"`
			DaemonID   *string `json:"daemon_id"`
			InstanceID *string `json:"instance_id"`
		} `json:"daemon_service"`
	}
	data := harness.RBDOutput(t, ctx, destination, "mirror", "image", "status", harness.RBDScopeImage(pool, mapping[1], "volume"), "--format", "json")
	daemonID, valid := strings.CutPrefix(worker.ClientName, "client.rbd-mirror.")
	if err := json.Unmarshal(data, &status); err != nil || status.Name == nil || *status.Name != "volume" || status.GlobalID == nil || *status.GlobalID != report.GlobalID || status.State == nil || *status.State != "up+replaying" || status.Service == nil || status.Service.ServiceID == nil || *status.Service.ServiceID == "" || status.Service.DaemonID == nil || *status.Service.DaemonID != daemonID || !valid || daemonID == "" || status.Service.InstanceID == nil || *status.Service.InstanceID != report.InstanceID {
		t.Fatalf("rbd mirror image status: %v, want the image %s replayed by %s instance %s: %s", err, report.GlobalID, worker.ClientName, report.InstanceID, data)
	}
	var socket struct {
		Pools []struct {
			Pool     *string `json:"pool"`
			Peer     *string `json:"peer"`
			State    *string `json:"state"`
			Instance *string `json:"instance_id"`
			harness.RBDMirrorSocketNamespaces
		} `json:"pool_replayers"`
	}
	code, data, err := harness.RBDMultiClusterExec(ctx, worker.Container, "ceph", "--admin-daemon", "/tmp/rbd-mirror.asok", "rbd", "mirror", "status")
	if err != nil || code != 0 {
		t.Fatalf("read the receiver's admin socket: exit=%d %v: %s", code, err, data)
	}
	if err := json.Unmarshal(data, &socket); err != nil || socket.Pools == nil {
		t.Fatalf("the admin socket reply has no pool replayers: %v: %s", err, data)
	}
	selected := 0
	for _, row := range socket.Pools {
		namespaces := row.Replayers()
		if row.Pool == nil || row.Peer == nil || row.State == nil || namespaces == nil {
			t.Fatalf("the admin socket reply lacks a pool, peer, state or namespace field: %s", data)
		}
		if *row.Pool != pool || *row.Peer != "uuid: "+identity.PeerUUID+" cluster: "+identity.Site+" client: "+identity.Client {
			continue
		}
		selected++
		if *row.State != "running" || row.Instance == nil || *row.Instance != report.InstanceID {
			t.Fatalf("the admin socket does not report the running instance %s: %s", report.InstanceID, data)
		}
		id, err := strconv.ParseUint(*row.Instance, 10, 64)
		if err != nil || id == 0 || strconv.FormatUint(id, 10) != *row.Instance {
			t.Fatalf("the receiver instance %q is not a positive number: %v", *row.Instance, err)
		}
		found := 0
		for _, ns := range namespaces {
			if ns.Local == nil || ns.Remote == nil || ns.Images == nil {
				t.Fatalf("the admin socket reply lacks a local, remote or images field: %s", data)
			}
			if *ns.Local == mapping[1] && *ns.Remote == mapping[0] {
				found++
			}
		}
		if found != 1 {
			t.Fatalf("the receiver lists the namespace pair %q %d times, want once: %s", mapping, found, data)
		}
	}
	if selected != 1 {
		t.Fatalf("the admin socket lists pool %s with peer %s %d times, want once: %s", pool, identity.PeerUUID, selected, data)
	}
	after := rbdScopedImageRawProcess(t, ctx, oracle, worker, true)
	if before != after {
		t.Fatalf("the receiver process changed during the check: %+v, then %+v", before, after)
	}
	return after
}

// requireRBDScopedEngine fails unless the oracle still talks to its engine.
func requireRBDScopedEngine(t *testing.T, ctx context.Context, oracle harness.MirrorInitialDockerOracle) {
	t.Helper()
	info, err := oracle.Client.Info(ctx, mobycl.InfoOptions{})
	if err != nil {
		t.Fatalf("read the Docker engine: %v", err)
	}
	if info.Info.ID != oracle.Engine {
		t.Fatalf("the Docker engine is %s, want %s", info.Info.ID, oracle.Engine)
	}
}

func rbdScopedImageRemoved(t *testing.T, parent context.Context, oracle harness.MirrorInitialDockerOracle, cid string) {
	t.Helper()
	if !rbdScopedImageFullCID(cid) {
		t.Fatalf("the removed container ID %q is not a full ID", cid)
	}
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	requireRBDScopedEngine(t, ctx, oracle)
	if _, err := oracle.Client.ContainerInspect(ctx, cid, mobycl.ContainerInspectOptions{}); err == nil {
		t.Fatalf("the container %s still exists", cid)
	} else if !errdefs.IsNotFound(err) {
		t.Fatalf("look for the removed container %s: %v", cid, err)
	}
	requireRBDScopedEngine(t, ctx, oracle)
}

// One shared 90-second context covers clean readiness, raw health polling and
// required module readback. This pinned-default profile does not waive unused
// control payloads or certify every image component with a new image checker.
func rbdScopedImageHealth(t *testing.T, parent context.Context, cluster *ceph.Container, client testcontainers.Container, role, phase string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 90*time.Second)
	defer cancel()
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatalf("%s %s clean before raw health: %v", role, phase, err)
	}
	for {
		code, data, err := harness.RBDMultiClusterExec(ctx, client, "ceph", "--connect-timeout", "5", "health", "detail", "--format", "json")
		if err != nil || code != 0 {
			t.Fatalf("%s %s raw health query failed: exit=%d error=%v detail=%s", role, phase, code, err, data)
		}
		t.Logf("RBD_NAMESPACE_IMAGE_HEALTH role=%s phase=%s detail=%s", role, phase, data)
		var health struct {
			Status *string                     `json:"status"`
			Checks *map[string]json.RawMessage `json:"checks"`
		}
		if err := json.Unmarshal(data, &health); err != nil || health.Status == nil || health.Checks == nil || !slices.Contains([]string{"HEALTH_OK", "HEALTH_WARN", "HEALTH_ERR"}, *health.Status) {
			t.Fatalf("%s %s: the health reply lacks a known status or checks: %v: %s", role, phase, err, data)
		}
		for check := range *health.Checks {
			if strings.HasPrefix(check, "MGR_MODULE") {
				t.Fatalf("observed native manager module/dependency failure; stop for fixed image-policy classification: %s detail=%s", check, data)
			}
		}
		if *health.Status == "HEALTH_OK" {
			if len(*health.Checks) != 0 {
				t.Fatalf("%s %s: HEALTH_OK with checks: %s", role, phase, data)
			}
			break
		}
		// No warning is declared successful or suppressed; all must disappear.
		select {
		case <-ctx.Done():
			t.Fatalf("%s %s did not reach HEALTH_OK: %v detail=%s", role, phase, ctx.Err(), data)
		case <-time.After(time.Second):
		}
	}
	code, data, err := harness.RBDMultiClusterExec(ctx, client, "ceph", "--connect-timeout", "5", "mgr", "dump", "--format", "json")
	if err != nil || code != 0 {
		t.Fatalf("native required manager module read failed: exit=%d error=%v detail=%s", code, err, data)
	}
	modules, err := harness.CheckBaselineMGRModules(data)
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(modules.Runnable)
	t.Logf("RBD_NAMESPACE_IMAGE_MODULES role=%s phase=%s active_gid=%d can_run=%s absent_enabled=%v", role, phase, modules.ActiveGID, encoded, modules.AbsentEnabled)
}

func rbdScopedImageFullCID(cid string) bool {
	if len(cid) != 64 {
		return false
	}
	for _, value := range cid {
		if value < '0' || value > '9' && value < 'a' || value > 'f' {
			return false
		}
	}
	return true
}

// One record contains absolute endpoints so overlapping reads can be reconstructed
// even if an attempt only completes while the test is unwinding.
func rbdNamespaceObservationContext(t *testing.T, ctx context.Context, label string) context.Context {
	return rbdobservation.WithRecorder(ctx, func(sample rbdobservation.Sample) {
		var wait, hold time.Duration
		if sample.Acquired.IsZero() {
			wait = sample.Finished.Sub(sample.Started)
		} else {
			wait = sample.Acquired.Sub(sample.Started)
			hold = sample.Released.Sub(sample.Acquired)
		}
		t.Logf("RBD_OBSERVATION_TIMING caller=%s operation=%s stage=%s started=%s wait=%s hold=%s outcome=%s caller_context=%s attempt_context=%s",
			label, sample.Operation, sample.Stage, sample.Started.UTC().Format(time.RFC3339Nano), wait, hold,
			sample.Outcome, sample.CallerContext, sample.AttemptContext)
	})
}
