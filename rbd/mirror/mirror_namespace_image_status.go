package mirror

import (
	"context"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/rbdobservation"
	"github.com/testcontainers/testcontainers-go"
)

// ImageStatus observes an already mirrored image in this view's immutable
// namespace pair. Mode is derived from the source image and must match the
// destination; pool-scoped policies require journal mode. ReplayReady attributes
// an up+replaying report to one original owned live receiver, without requiring
// the whole cohort's election readiness or proving write/checkpoint delivery.
// It creates no resources or checkpoints. The wait for the owner's gate is
// bounded by ctx alone; once the gate is held, the native and process reads take
// at most 30 seconds or until ctx ends. A partial report can accompany an error.
//
//purpose:observation
func (v *Namespace) ImageStatus(ctx context.Context, imageName string) (ImageStatus, error) {
	status, _, err := v.imageStatus(ctx, imageName, nil)
	return status, err
}

// WaitReplayReady waits up to four minutes, bounded by ctx, for this image's
// owned live receiver. It pins the original cohort at first admission, including
// zero daemons or an absent destination, and pins mode/local/global image IDs
// when first observed. Add/Remove or replacement requires a new wait; an original
// same-container restart may change its native instance. Polls release the owner
// and member gates. It does not wait for bytes or snapshot completion, rebind a
// stale bootstrap generation, or expose native private data through error causes.
// The error of an ended wait names the operation and the site of the last
// failed read.
//
//purpose:observation
func (v *Namespace) WaitReplayReady(ctx context.Context, imageName string) (ImageStatus, error) {
	if err := validateRBDMirrorObservedImage(imageName); err != nil {
		return ImageStatus{}, scopedRBDImageError(ctx, err)
	}
	if v == nil || v.owner == nil || v.scope.binding == nil {
		return ImageStatus{}, rbdImageRefusal("RBD namespace binding is unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	return v.waitReplayReady(ctx, time.Second, imageName)
}

func (v *Namespace) waitReplayReady(ctx context.Context, interval time.Duration, imageName string) (ImageStatus, error) {
	status, err := waitRBDMirrorReplay(ctx, interval, v.imageReader(imageName, "while waiting for replay"))
	if err != nil {
		status.ReplayReady = false
		return status, scopedRBDImageError(ctx, err)
	}
	return status, nil
}

// imageReader returns the reads of one image that a wait or a watch makes in
// turn: the first admitted read pins the receiver cohort and every later one
// checks it, and the source image's mode is pinned once observed. during ends
// the refusal message of a mode change.
func (v *Namespace) imageReader(imageName, during string) func(context.Context) (ImageStatus, error) {
	var witness *rbdReceiverWitness
	var mode Mode
	return func(attempt context.Context) (ImageStatus, error) {
		current, captured, err := v.imageStatus(attempt, imageName, witness)
		if witness == nil && captured != nil {
			witness = captured
		}
		if current.SourceImageID != "" {
			if mode != "" && mode != current.Mode {
				current.ReplayReady = false
				return current, rbdImageGuardError("RBD source image mode changed " + during)
			}
			mode = current.Mode
		}
		return current, err
	}
}

func (v *Namespace) imageStatus(ctx context.Context, imageName string, previous *rbdReceiverWitness) (_ ImageStatus, _ *rbdReceiverWitness, observationErr error) {
	var result ImageStatus
	if err := validateRBDMirrorObservedImage(imageName); err != nil {
		return result, previous, scopedRBDImageError(ctx, err)
	}
	if v == nil || v.owner == nil || v.scope.binding == nil {
		return result, previous, rbdImageRefusal("RBD namespace binding is unavailable")
	}
	observation := rbdobservation.Begin(ctx, "namespace-image")
	var cancel context.CancelFunc = func() {}
	defer func() {
		observation.Finish(ctx, observationErr)
		cancel()
	}()
	m := v.owner
	if err := clusterutil.LockMutex(ctx, &m.mu); err != nil {
		return result, previous, scopedRBDImageError(ctx, err)
	}
	defer func() {
		observation.Releasing()
		m.mu.Unlock()
	}()
	observation.Acquired("validate-fixture")
	ctx, cancel = rbdGateContext(ctx)
	observation.Stage("capture-receiver-witness")
	witness, err := m.receiverWitness(&v.scope, nil, previous)
	if err != nil {
		return result, previous, scopedRBDImageError(ctx, err)
	}
	result, err = m.observeRBDMirrorImageLocked(ctx, imageName, &v.scope, witness, observation)
	if err != nil {
		result.ReplayReady = false
		return result, witness, scopedRBDImageError(ctx, err)
	}
	return result, witness, nil
}

// New scoped observations never retain arbitrary native stderr or a transport
// error in their cause chain. Preserve only canonical context causes while
// translating either observer family's permanent guards for the legacy loop.
// The text names the failed reads and their sites.
func scopedRBDImageError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	safe := rbdReceiverQuery(ctx, "observe RBD namespace image", err).(*rbdReceiverObservationError)
	permanent := scopedRBDImagePermanent(err)
	message, reads := "observe RBD namespace image failed", failedRBDReads(err)
	if reads != "" {
		message += ": " + reads
	}
	if permanent {
		message = "RBD namespace image original authority or native identity is invalid"
	}
	return &rbdImageObservationError{message: message, scoped: true, reads: reads, cause: safe.cause, permanent: permanent, pending: !permanent && rbdImagePending(err)}
}

func scopedRBDImagePermanent(err error) bool {
	return rbdReceiverPermanent(err) || multicluster.AnyNode(err, func(node error) bool {
		classified, ok := node.(*rbdImageObservationError)
		return ok && classified.permanent
	})
}

func readRBDMirrorImageInfoForScope(ctx context.Context, client testcontainers.Container, spec, name string, mode Mode, scoped bool) (rbdObservedInfo, error) {
	if !scoped {
		return readRBDMirrorObservedInfo(ctx, client, spec, name, mode)
	}
	data, err := rbdReceiverRead.exec(ctx, client, "read RBD namespace image info", "rbd", "info", spec, "--format", "json")
	if err != nil {
		return rbdObservedInfo{}, err
	}
	if err := rbdReceiverRead.json(data); err != nil {
		return rbdObservedInfo{}, err
	}
	return decodeRBDMirrorObservedInfo(data, name, mode)
}

func readRBDMirrorImageStatusForScope(ctx context.Context, client testcontainers.Container, spec, name, globalID string, scoped bool) (rbdObservedStatus, error) {
	if !scoped {
		return readRBDMirrorObservedStatus(ctx, client, spec, name, globalID)
	}
	data, err := rbdReceiverRead.exec(ctx, client, "read RBD namespace image status", "rbd", "mirror", "image", "status", spec, "--format", "json")
	if err != nil {
		return rbdObservedStatus{}, err
	}
	if err := rbdReceiverRead.json(data); err != nil {
		return rbdObservedStatus{}, err
	}
	return decodeRBDMirrorObservedStatus(data, name, globalID)
}
