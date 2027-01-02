package ceph

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	mobycl "github.com/moby/moby/client"
)

// TestRetainedOSDReopenCanceledAfterCreation cancels the caller's context of a
// real Reopen only after the ordinary runner returned a ready container.
func TestRetainedOSDReopenCanceledAfterCreation(t *testing.T) {
	testgate.Docker(t)
	ctx, cancelTest := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancelTest()
	r := newReopenCluster(t, ctx, "cancel-after-admission")
	reopenCtx, cancelReopen := context.WithCancel(ctx)
	defer cancelReopen()
	fault, restore := r.inject(t, func() error { cancelReopen(); return nil })
	candidate, reopenErr := r.detached.Reopen(reopenCtx)
	if reopenErr == nil || reopenCtx.Err() == nil || ctx.Err() != nil {
		t.Fatalf("reopen did not observe the post-creation cancellation: err=%v caller=%v test=%v", reopenErr, reopenCtx.Err(), ctx.Err())
	}
	if candidate == nil || candidate.Container == nil {
		t.Fatalf("canceled reopen lost its candidate: candidate=%v err=%v", candidate != nil, reopenErr)
	}
	r.requireConsumed(t, ctx, candidate, fault)
	if fault.observed != candidate.Container {
		t.Fatal("actual successful creation was not the owned candidate container")
	}
	firstID := candidate.GetContainerID()
	r.requireNoRetry(t, ctx)
	if fault.calls != 1 {
		t.Fatal("canceled creation was replayed")
	}
	// The cancellation ended the wait, not the daemon: the owned candidate is
	// settled through the ordinary lifecycle with a fresh context.
	raw, err := r.docker.ContainerInspect(ctx, firstID, mobycl.ContainerInspectOptions{})
	if err != nil || raw.Container.State == nil || !raw.Container.State.Running {
		t.Fatal("canceled candidate container is not running", err)
	}
	// The candidate must finish booting before it is detached: a daemon that is
	// still starting can ignore the stop signal, and only a booted one is
	// expected to leave the OSDMap as down at a graceful stop.
	if err := (osdMap{r.conn()}).waitUp(ctx, []int{r.osd}); err != nil {
		t.Fatal("canceled candidate never reached up/in", err)
	}
	second, err := candidate.Detach(ctx)
	if err != nil {
		t.Fatal("detach of the canceled candidate", err)
	}
	r.requireGone(t, ctx, firstID)
	if second.UUID() != r.detached.UUID() {
		t.Fatal("detach of the canceled candidate changed the OSD")
	}
	restore()
	replacement, err := second.Reopen(ctx)
	if err != nil || replacement == nil || replacement.Container == nil {
		t.Fatal("reopen after the canceled candidate", err)
	}
	finalID := replacement.GetContainerID()
	if finalID == r.oldID || finalID == firstID {
		t.Fatal("final instance reuses a removed container")
	}
	r.requireRecovered(t, ctx)
	r.terminate(t, ctx, firstID, finalID)
	if fault.calls != 1 {
		t.Fatal("cleanup replayed the canceled creation")
	}
	t.Logf("OSD_RETAINED_CANCEL_AFTER_CREATION osd=%d old=%s canceled=%s final=%s caller_error_is_canceled=%t",
		r.osd, r.oldID, firstID, finalID, errors.Is(reopenErr, context.Canceled))
}

// TestRetainedOSDUncertainReopenReply withholds the reply of a runner that has
// completed, rather than simulating a network loss or replacing Docker with a
// fake engine.
func TestRetainedOSDUncertainReopenReply(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	r := newReopenCluster(t, ctx, "uncertain-reopen")
	injected := errors.New("injected client-side completed-runner reply loss")
	fault, _ := r.inject(t, func() error { return injected })
	candidate, reopenErr := r.detached.Reopen(ctx)
	if !errors.Is(reopenErr, injected) || candidate == nil || candidate.Container != nil {
		t.Fatalf("uncertain result differs: candidate=%v err=%v", candidate != nil, reopenErr)
	}
	r.requireConsumed(t, ctx, candidate, fault)
	hiddenID := fault.observed.GetContainerID()
	raw, err := r.docker.ContainerInspect(ctx, hiddenID, mobycl.ContainerInspectOptions{})
	// Container.Image is the image ID; Config.Image is the reference the
	// runner was given.
	if err != nil || raw.Container.State == nil || !raw.Container.State.Running || raw.Container.Config == nil || raw.Container.Config.Labels[clusterOwnerLabel] != r.startup.ownerID() || raw.Container.Config.Image != r.image {
		t.Fatalf("withheld native instance identity/ownership differs: %v %+v %+v", err, raw.Container.State, raw.Container.Config)
	}
	mounted := false
	for _, m := range raw.Container.Mounts {
		if m.Name == r.volume && m.Destination == "/var/lib/ceph/osd" {
			mounted = true
		}
	}
	if !mounted {
		t.Fatal("withheld instance does not mount retained volume")
	}
	for range 2 {
		r.requireNoRetry(t, ctx)
		if again, err := candidate.Detach(ctx); err == nil || again != nil || !strings.Contains(err.Error(), "no container") {
			t.Fatal("nil-container candidate admitted detach", err)
		}
	}
	if fault.calls != 1 {
		t.Fatal("uncertain creation was replayed")
	}
	if err := candidate.Remove(ctx); !errors.Is(err, ErrInvalidRequest) || !strings.Contains(err.Error(), "last OSD") {
		t.Fatal("last uncertain OSD was purged", err)
	}
	// Observe native registration and data through healthy control/client paths.
	// Never invoke a method on candidate's nil embedded Container or claim the
	// unknown replacement CID is fenced against network-attached callers.
	r.requireRecovered(t, ctx)
	// The module knows no container handle for this candidate. Only its normal
	// cluster-owner label reconciliation can find the actual running instance.
	// Do not call fault.observed.Terminate on this success path.
	r.terminate(t, ctx, hiddenID)
	if fault.calls != 1 {
		t.Fatal("cleanup replayed uncertain creation")
	}
	t.Logf("OSD_RETAINED_UNCERTAIN_REPLY osd=%d old=%s observed=%s", r.osd, r.oldID, hiddenID)
}
