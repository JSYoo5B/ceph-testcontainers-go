package mirror

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/rbdobservation"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/internal/resourcename"
	"github.com/testcontainers/testcontainers-go"
)

// ImageStatus is a read-only observation of the image in this link's
// selected source and destination namespaces. State, Description and LastUpdate
// are the destination's native local status, not its remote peer status.
// ReplayReady means an owned receiving process is currently replaying this
// source-primary/destination-secondary pair, with its selected peer and namespace
// discovered and the same process generation around the socket read. This is
// not an atomic snapshot or a whole-cohort election verdict. It proves neither
// completion of a particular write nor completion of a mirror snapshot. Verify application data
// or the application's explicit checkpoint separately.
//
// GlobalID is the native global mirror image ID, equal on both sides.
// SourceMirrorState and DestinationMirrorState are the native mirroring states
// (enabled, creating, disabling, ...). Squid's rbd before 19.2.3 prints
// creating as unknown. DaemonName and InstanceID name the owned
// receiver that reports the replay.
type ImageStatus struct {
	Pool, SourceNamespace, DestinationNamespace, Name string
	GlobalID, SourceImageID, DestinationImageID       string
	Mode                                              Mode
	SourcePrimary, DestinationPrimary                 bool
	SourceMirrorState, DestinationMirrorState         string
	State, Description, LastUpdate                    string
	DaemonName, InstanceID                            string
	ReplayReady                                       bool
}

// ImageStatus observes one image name without pool/namespace/snapshot syntax:
// a non-empty name without /, @, a tab, NUL, CR or LF, a leading - or leading
// or trailing white space.
// It never enables mirroring, creates checkpoints, resyncs, changes primary
// ownership or restarts a process. Original pool and namespace policy identities
// are checked before and after reading the image. Source/destination global IDs
// must agree. ReplayReady also requires the original admitted receiver and
// unchanged cluster and peer identities. A partial observation can accompany an error.
//
// The wait for the fixture's gate, behind another observation or a mutation, is
// bounded by ctx alone. Once the gate is held, the reads take at most 30 seconds
// or until ctx ends.
//
//purpose:observation
func (m *Container) ImageStatus(ctx context.Context, imageName string) (ImageStatus, error) {
	var result ImageStatus
	if err := validateRBDMirrorObservedImage(imageName); err != nil {
		return result, err
	}
	if m == nil {
		return result, rbdImageRefusal("RBD mirror fixture is unavailable")
	}
	observation := rbdobservation.Begin(ctx, "owner-image")
	var observationErr error
	var cancel context.CancelFunc = func() {}
	defer func() {
		observation.Finish(ctx, observationErr)
		cancel()
	}()
	// Hold the mutation lock for one bounded observation, never across a poll.
	if observationErr = clusterutil.LockMutex(ctx, &m.mu); observationErr != nil {
		return result, observationErr
	}
	defer func() {
		observation.Releasing()
		m.mu.Unlock()
	}()
	observation.Acquired("validate-fixture")
	ctx, cancel = rbdGateContext(ctx)
	if m.closed || m.pair.sourceClient == nil || m.pair.destinationClient == nil || m.pair.config.Source == nil || m.pair.config.Destination == nil {
		observationErr = rbdImageRefusal("RBD mirror fixture is unavailable or terminated")
		return result, observationErr
	}
	// Do not allow a hand-constructed or partially bootstrapped public handle
	// to claim readiness without a confirmed pool/policy identity.
	if m.pair.poolIdentities == nil || m.pair.policyIdentities == nil {
		observationErr = rbdImageRefusal("RBD mirror pool and policies are not confirmed")
		return result, observationErr
	}
	result, observationErr = m.observeRBDMirrorImageLocked(ctx, imageName, nil, nil, observation)
	return result, observationErr
}

// The original owner's gate is held throughout this bounded read. A non-nil
// scope belongs to a retained view; it never replaces the owner's config.
func (m *Container) observeRBDMirrorImageLocked(ctx context.Context, imageName string, scope *rbdReceiverScope, witness *rbdReceiverWitness, observation *rbdobservation.Attempt) (ImageStatus, error) {
	o := m.imageObservation(imageName, scope, witness)
	source, destination, ended, err := o.readSites(ctx, observation)
	if err != nil || ended {
		return o.result, err
	}
	observation.Stage("read-replay-status")
	if err := o.readReplay(ctx, source, destination, observation); err != nil {
		return o.result, err
	}
	observation.Stage("confirm-image-identities")
	if err := o.confirm(ctx, source, destination); err != nil {
		o.result.ReplayReady = false
		return o.result, err
	}
	return o.result, nil
}

// rbdImageObservation is one image status read: the pool and namespaces it
// reads, the mode it expects, the identity check that brackets it and the
// status it builds. A scoped observation reads a bound namespace's view with
// its receiver witness; an unscoped one reads the fixture's original pair.
type rbdImageObservation struct {
	policy                 imageReadPolicy
	read                   rbdNativeRead
	m                      *Container
	name                   string
	pool, sourceNS, destNS string
	mode                   Mode
	scope                  *rbdReceiverScope
	witness                *rbdReceiverWitness
	checkIdentities        func(context.Context) error
	result                 ImageStatus
}

func (m *Container) imageObservation(imageName string, scope *rbdReceiverScope, witness *rbdReceiverWitness) *rbdImageObservation {
	o := &rbdImageObservation{m: m, name: imageName, scope: scope, witness: witness,
		pool: m.pair.config.Pool, sourceNS: m.pair.config.SourceNamespace, destNS: m.pair.config.DestinationNamespace,
		mode: m.pair.config.Mode, checkIdentities: m.pair.checkObservedIdentities}
	o.policy, o.read = originalImagePolicy{}, rbdObservedRead
	if scope != nil {
		o.policy, o.read = namespaceImagePolicy{scope, witness}, rbdReceiverRead
		o.pool, o.sourceNS, o.destNS = scope.selection[0], scope.selection[1], scope.selection[2]
		o.mode = "" // The source image, not the owner's original mode, is authoritative.
		o.checkIdentities = func(ctx context.Context) error { return m.checkRBDReceiverScopeIdentities(ctx, scope) }
	}
	o.result.Pool, o.result.Name = o.pool, imageName
	o.result.SourceNamespace, o.result.DestinationNamespace = o.sourceNS, o.destNS
	return o
}

func (o *rbdImageObservation) sourceSpec() string {
	return rbdMirrorImageSpec(o.pool, o.sourceNS, o.name)
}

func (o *rbdImageObservation) destinationSpec() string {
	return rbdMirrorImageSpec(o.pool, o.destNS, o.name)
}

func (o *rbdImageObservation) readInfo(ctx context.Context, site string, client testcontainers.Container, spec string) (rbdObservedInfo, error) {
	info, err := o.read.imageInfo(ctx, client, spec, o.name, o.mode)
	return info, o.at(site, err)
}

// at names the site of a failed read for a namespace view, whose error keeps
// nothing else of it.
func (o *rbdImageObservation) at(site string, err error) error {
	if o.scope == nil {
		return err
	}
	return atRBDSite(site, err)
}

// readSites reads both images' mirroring info after the identity check.
// ended reports a final result without a replay status: an unscoped image
// whose mirroring is still being enabled or disabled is valid but never
// replay-ready, and its identities are kept so a wait can pin them.
func (o *rbdImageObservation) readSites(ctx context.Context, observation *rbdobservation.Attempt) (source, destination rbdObservedInfo, ended bool, err error) {
	observation.Stage("validate-original-identities")
	if err := o.checkIdentities(ctx); err != nil {
		return source, destination, false, err
	}
	o.result.Mode = o.mode
	observation.Stage("read-source-image-info")
	source, err = o.readInfo(ctx, "source", o.m.pair.sourceClient, o.sourceSpec())
	if err != nil {
		return source, destination, false, err
	}
	o.result.GlobalID, o.result.SourceImageID, o.result.SourcePrimary = source.GlobalID, source.ID, source.Primary
	o.result.SourceMirrorState = source.State
	if err := o.policy.admitSource(o, source); err != nil {
		return source, destination, false, err
	}
	observation.Stage("read-destination-image-info")
	destination, err = o.readInfo(ctx, "destination", o.m.pair.destinationClient, o.destinationSpec())
	if errors.Is(err, errRBDImageMirroringDisabled) {
		// rbd-mirror creates the destination image first and enables mirroring
		// on it right after. Its identity is kept, so that a wait pins it.
		o.result.DestinationImageID, o.result.DestinationMirrorState = destination.ID, destination.State
		return source, destination, false, rbdImagePendingError("RBD destination image is not enrolled for mirroring yet")
	}
	if err != nil {
		return source, destination, false, err
	}
	o.result.DestinationImageID, o.result.DestinationPrimary = destination.ID, destination.Primary
	o.result.DestinationMirrorState = destination.State
	if source.GlobalID != destination.GlobalID {
		return source, destination, false, rbdImageGuardError("RBD source and destination image global IDs differ")
	}
	// Creating/disabling are valid transitions, never replay-ready. Native status
	// refuses these states. Preserve identities and let Wait retry.
	if o.policy.inTransition(source, destination) {
		observation.Stage("confirm-transition-identities")
		if err := o.checkIdentities(ctx); err != nil {
			return source, destination, false, err
		}
		return source, destination, true, ctx.Err()
	}
	return source, destination, false, nil
}

// readReplay reads the destination's replay status and, for an up/replaying
// report, attributes it to a running owned process. A native "up" entry may
// outlive the process, so the report alone never makes the image ready.
func (o *rbdImageObservation) readReplay(ctx context.Context, source, destination rbdObservedInfo, observation *rbdobservation.Attempt) error {
	var status rbdObservedStatus
	if source.State == "enabled" && destination.State == "enabled" {
		var err error
		status, err = o.read.imageStatus(ctx, o.m.pair.destinationClient, o.destinationSpec(), o.name, source.GlobalID)
		if err != nil {
			return o.at("destination", err)
		}
	}
	o.result.State, o.result.Description, o.result.LastUpdate = status.State, status.Description, status.LastUpdate
	if !source.Primary || destination.Primary || status.State != "up+replaying" || status.Service == nil {
		return nil
	}
	observation.Stage("attribute-receiving-process")
	return o.policy.attribute(ctx, o, status.Service)
}

// attributeScoped matches the reporting service to a witnessed receiver
// member and requires that member's own report to show the same instance.
func (o *rbdImageObservation) attributeScoped(ctx context.Context, service *rbdObservedService) error {
	for _, name := range o.witness.names {
		member := o.witness.members[name]
		nativeID, ownedClient := strings.CutPrefix(member.client, "client.rbd-mirror.")
		if !ownedClient || nativeID == "" || nativeID != service.DaemonID {
			continue
		}
		return atRBDSite("daemon "+name, o.attributeMember(ctx, o.scope, member, name, service.InstanceID))
	}
	return nil
}

// attributeOwned matches the reporting service to the original identity of
// one fixture daemon. The image does not need a ready receiver election.
func (o *rbdImageObservation) attributeOwned(ctx context.Context, service *rbdObservedService) error {
	for _, daemon := range o.m.roster.daemons {
		if daemon == nil {
			continue
		}
		// AddDaemon creates client.rbd-mirror.<id>. Ceph registers its
		// service as <id>, stripping both the client entity type and the
		// rbd-mirror daemon prefix. Match this exact owned identity.
		nativeDaemonID, ownedClient := strings.CutPrefix(daemon.receiverClientName, "client.rbd-mirror.")
		if !ownedClient || nativeDaemonID == "" || nativeDaemonID != service.DaemonID {
			continue
		}
		scope := o.m.pair.originalReceiverScope()
		name := daemon.receiverDaemonName
		names := []string{name}
		witness, err := o.m.receiverWitness(scope, names, nil)
		if err != nil {
			return rbdImageGuardError(err.Error())
		}
		// Confirm the peer and cluster IDs before taking the selected witness's
		// socket evidence and again after the final image reads.
		confirm := func(ctx context.Context) error {
			if err := o.m.checkRBDReceiverScopeIdentities(ctx, scope); err != nil {
				if rbdReceiverPermanent(err) {
					return rbdImageGuardError(err.Error())
				}
				// Receiver queries already redact native output. Keep their site
				// and operation visible even when this is the last failed poll.
				return fmt.Errorf("check original RBD image receiver authority: %w", err)
			}
			if _, err := o.m.receiverWitness(scope, names, witness); err != nil {
				return rbdImageGuardError(err.Error())
			}
			return nil
		}
		if err := confirm(ctx); err != nil {
			return err
		}
		o.checkIdentities = confirm
		return o.attributeMember(ctx, scope, witness.members[name], name, service.InstanceID)
	}
	return nil
}

func (o *rbdImageObservation) attributeMember(ctx context.Context, scope *rbdReceiverScope, member rbdReceiverMemberWitness, name, instance string) error {
	o.result.DaemonName, o.result.InstanceID = name, instance
	observed, err := o.m.readRBDReceiver(ctx, scope, member, o.read)
	if err != nil {
		return err
	}
	o.result.ReplayReady = observed.problem == "" && observed.report.Running && observed.report.NamespaceDiscovered && observed.report.PoolState == "running" && observed.report.InstanceID == instance
	return nil
}

// confirm rereads both images and the identities after the status read. It
// detects a replacement between info and status instead of blessing a new
// image with the same name, and a source replacement while the receiver read
// was in progress. This does not impose atomicity on external native edits.
func (o *rbdImageObservation) confirm(ctx context.Context, source, destination rbdObservedInfo) error {
	for _, site := range []struct {
		name   string
		client testcontainers.Container
		spec   string
		before rbdObservedInfo
	}{
		{"source", o.m.pair.sourceClient, o.sourceSpec(), source},
		{"destination", o.m.pair.destinationClient, o.destinationSpec(), destination},
	} {
		after, err := o.readInfo(ctx, site.name, site.client, site.spec)
		if err != nil {
			return err
		}
		if after != site.before {
			o.result.ReplayReady = false
			if !o.policy.allowsTransition(site.before, after) {
				return rbdImageGuardError("RBD image identity or primary ownership changed during observation")
			}
			// A recognized state transition with stable scoped identity is non-ready.
			// Retain all final authority checks and let a later poll observe progress.
		}
	}
	if err := o.checkIdentities(ctx); err != nil {
		return err
	}
	if err := o.policy.confirm(o); err != nil {
		return err
	}
	return ctx.Err()
}

// WaitReplayReady waits for up to four minutes, bounded by the caller context,
// for this link to have a currently running owned receiver replaying the named
// image. It reevaluates the current daemon roster on each poll; unlike
// Namespace.WaitReplayReady it does not pin the starting cohort.
// It does not wait for particular data or snapshot completion. The first
// observed source identity is pinned even while the destination is not present
// or not enrolled yet, as while rbd-mirror creates it; once a destination
// appears its local image identity is pinned as well.
// Source and destination image replacements are rejected, never adopted.
// Deadline/cancellation returns the last observation and the last query error.
//
// Transient query failures are retried; a successful read that proves a changed
// pool, policy or image identity, or an invalid schema, fails immediately.
//
//purpose:observation
func (m *Container) WaitReplayReady(ctx context.Context, imageName string) (ImageStatus, error) {
	if err := validateRBDMirrorObservedImage(imageName); err != nil {
		return ImageStatus{}, err
	}
	if m == nil {
		return ImageStatus{}, rbdImageRefusal("RBD mirror fixture is unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	return waitRBDMirrorReplay(ctx, time.Second, func(attempt context.Context) (ImageStatus, error) {
		return m.ImageStatus(attempt, imageName)
	})
}

func waitRBDMirrorReplay(ctx context.Context, interval time.Duration, observe func(context.Context) (ImageStatus, error)) (ImageStatus, error) {
	var last ImageStatus
	var lastErr error
	var pins rbdImageContinuity
	for {
		if err := ctx.Err(); err != nil {
			last.ReplayReady = false
			return last, fmt.Errorf("wait RBD mirror replay readiness: %w", errors.Join(err, lastErr))
		}
		current, err := observe(ctx)
		if err != nil {
			current.ReplayReady = false
		}
		// Do not erase an earlier useful observation when a later operation fails
		// before it can retrieve any image information.
		if current.SourceImageID != "" {
			last = current
		}
		lastErr = multicluster.RetainWaitQueryCause(ctx, lastErr, err)
		if err := pins.admit(current, "while waiting for replay"); err != nil {
			last.ReplayReady = false
			return last, err
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			last.ReplayReady = false
			return last, fmt.Errorf("wait RBD mirror replay readiness: %w", errors.Join(ctxErr, lastErr))
		}
		if scopedRBDImagePermanent(err) {
			last.ReplayReady = false
			return last, err
		}
		if err == nil && current.ReplayReady {
			return current, nil
		}
		select {
		case <-ctx.Done():
			last.ReplayReady = false
			return last, fmt.Errorf("wait RBD mirror replay readiness: %w", errors.Join(ctx.Err(), lastErr))
		case <-time.After(interval):
		}
	}
}

// rbdImageContinuity is the image identity that a replay wait or an image
// watch keeps across its reads: the source image and global mirror ID first
// observed, the destination image once one appears, and whether that
// destination has been enrolled for mirroring. A replacement is refused, never
// adopted.
type rbdImageContinuity struct {
	sourceID, globalID, destinationID string
	enrolled                          bool
}

// admit pins the identities that current reports for the first time and
// refuses a source, global or destination ID that differs from a pinned one,
// and a destination whose mirroring is disabled after it was enrolled. during
// ends the refusal message, such as "while waiting for replay". current may be
// the partial report of a failed read.
func (c *rbdImageContinuity) admit(current ImageStatus, during string) error {
	if current.SourceImageID != "" {
		if c.sourceID != "" && (c.sourceID != current.SourceImageID || c.globalID != current.GlobalID) {
			return rbdImageGuardError("RBD source image changed " + during)
		}
		c.sourceID, c.globalID = current.SourceImageID, current.GlobalID
	}
	if current.DestinationImageID != "" {
		if c.destinationID != "" && c.destinationID != current.DestinationImageID {
			return rbdImageGuardError("RBD destination image changed " + during)
		}
		c.destinationID = current.DestinationImageID
	}
	// A destination is disabled only before rbd-mirror enrolls it.
	switch current.DestinationMirrorState {
	case "disabled":
		if c.enrolled {
			return rbdImageGuardError("RBD destination image mirroring was disabled " + during)
		}
	case "":
	default:
		c.enrolled = true
	}
	return nil
}

type rbdImageObservationError struct {
	message            string
	cause              error
	permanent, pending bool
	// scoped marks the error of a namespace view, whose message describes the
	// whole observation; reads names its failed reads.
	scoped bool
	reads  string
}

func (e *rbdImageObservationError) Error() string { return e.message }
func (e *rbdImageObservationError) Unwrap() error { return e.cause }

func (e *rbdImageObservationError) Is(target error) bool {
	return e.permanent && target == multicluster.ErrMirrorGuard
}

func rbdImageGuardError(message string) error {
	return &rbdImageObservationError{message: message, permanent: true}
}

func rbdImageRefusal(message string) error {
	return &rbdImageObservationError{message: message, cause: servicehook.Invalid(errors.New(message)), permanent: true}
}

// rbdImagePendingError reports a native state that a wait passes through.
func rbdImagePendingError(message string) error {
	return &rbdImageObservationError{message: message, pending: true}
}

// rbdImagePending reports the error of a read that found the destination
// image created but not yet enrolled for mirroring, a state that a wait
// passes through and a watch reports.
func rbdImagePending(err error) bool {
	var observation *rbdImageObservationError
	return errors.As(err, &observation) && observation.pending
}

// errRBDImageMirroringDisabled is the info of an image whose mirroring is
// disabled. The result still holds the image ID.
var errRBDImageMirroringDisabled = rbdImageGuardError("decode RBD mirror image info: mirroring is disabled")

// Keep arbitrary native stderr out of error text while preserving errors.Is
// classification for a transport/cancellation error through Unwrap.
func rbdImageQueryError(operation string, cause error) error {
	return &rbdImageObservationError{message: operation + " failed", cause: cause}
}

// validateRBDMirrorObservedImage is the image name rule of the observations:
// resourcename.Name, the rule of EnableImage and expect.MirrorImage too.
func validateRBDMirrorObservedImage(name string) error {
	if !resourcename.Valid(name, resourcename.Name) {
		return rbdImageRefusal("RBD image must be a name without pool, namespace, snapshot or option syntax")
	}
	return nil
}

type rbdObservedInfo struct {
	ID, GlobalID, State string
	Primary             bool
	Mode                Mode
}

// imageInfoReply returns the undecoded rbd info of the image spec.
func (r rbdNativeRead) imageInfoReply(ctx context.Context, client testcontainers.Container, operation, spec string) ([]byte, error) {
	return r.exec(ctx, client, operation, "rbd", "info", spec, "--format", "json")
}

// imageInfo reads the mirroring info of the image spec, which must be called
// name and, unless mode is empty, use mode.
func (r rbdNativeRead) imageInfo(ctx context.Context, client testcontainers.Container, spec, name string, mode Mode) (rbdObservedInfo, error) {
	data, err := r.imageInfoReply(ctx, client, "read "+r.image+" info", spec)
	if err != nil {
		return rbdObservedInfo{}, err
	}
	info, _, err := r.decodeImageInfo(data, name, mode)
	return info, err
}

// nativeField is a field of a native reply that tells an omitted field from an
// explicit null. encoding/json also gives it the keys that differ only in case,
// one after the other, so a null stays recorded when a value follows it.
type nativeField[T any] struct {
	value         *T
	present, null bool
}

// UnmarshalJSON implements json.Unmarshaler. encoding/json calls it for null
// too, and not for an omitted field.
func (f *nativeField[T]) UnmarshalJSON(data []byte) error {
	f.present, f.null = true, f.null || string(data) == "null"
	return json.Unmarshal(data, &f.value)
}

// nativeFeatures is the feature list of an image. A malformed list matters
// only to EnableImage, so it does not fail the reply, but it stays recorded
// when another spelling of the key follows it.
type nativeFeatures struct {
	names     []string
	malformed bool
}

// UnmarshalJSON implements json.Unmarshaler.
func (f *nativeFeatures) UnmarshalJSON(data []byte) error {
	if json.Unmarshal(data, &f.names) != nil {
		f.malformed = true
	}
	return nil
}

// decodeImageInfo decodes an rbd info reply. It also returns the image's
// features, which only EnableImage needs.
func (r rbdNativeRead) decodeImageInfo(data []byte, name string, mode Mode) (rbdObservedInfo, nativeFeatures, error) {
	var result rbdObservedInfo
	if err := r.json(data); err != nil {
		return result, nativeFeatures{}, err
	}
	// Explicit native key tags matter: global_id is not Go's GlobalID.
	var native struct {
		Name      *string        `json:"name"`
		ID        *string        `json:"id"`
		Features  nativeFeatures `json:"features"`
		Mirroring nativeField[struct {
			Mode     nativeField[string] `json:"mode"`
			State    nativeField[string] `json:"state"`
			GlobalID nativeField[string] `json:"global_id"`
			Primary  nativeField[bool]   `json:"primary"`
		}] `json:"mirroring"`
	}
	if json.Unmarshal(data, &native) != nil || native.Name == nil || native.ID == nil || *native.Name != name || *native.ID == "" {
		return result, nativeFeatures{}, rbdImageGuardError("decode RBD mirror image info: missing or differing name/identity")
	}
	if native.Mirroring.null {
		return result, nativeFeatures{}, rbdImageGuardError("decode RBD mirror image info: null mirroring")
	}
	mirror := native.Mirroring.value
	if mirror != nil && (mirror.Mode.null || mirror.State.null || mirror.GlobalID.null || mirror.Primary.null) {
		return result, nativeFeatures{}, rbdImageGuardError("decode RBD mirror image info: null mirroring field")
	}
	// rbd info prints mirroring for a disabled image only when it has the
	// journaling feature, and then only the default mode and the state.
	if mirror == nil || mirror.Mode.value != nil && *mirror.Mode.value == "journal" && mirror.State.value != nil && *mirror.State.value == "disabled" && !mirror.GlobalID.present && !mirror.Primary.present {
		result.ID, result.State = *native.ID, "disabled"
		return result, native.Features, errRBDImageMirroringDisabled
	}
	if mirror.Mode.value == nil || mirror.State.value == nil || mirror.GlobalID.value == nil || mirror.Primary.value == nil {
		return result, nativeFeatures{}, rbdImageGuardError("decode RBD mirror image info: missing or differing mirroring fields")
	}
	info := rbdObservedInfo{ID: *native.ID, GlobalID: *mirror.GlobalID.value, State: *mirror.State.value, Primary: *mirror.Primary.value, Mode: Mode(*mirror.Mode.value)}
	// Squid's rbd before 19.2.3 has no name for the creating state, which
	// rbd-mirror sets on a new destination image, and prints "unknown". Like
	// creating, it is a valid state that is never replay-ready.
	if mode != "" && info.Mode != mode || mode == "" && info.Mode != ModeSnapshot && info.Mode != ModeJournal || !slices.Contains([]string{"creating", "unknown", "enabled", "disabling"}, info.State) || info.GlobalID == "" {
		return result, nativeFeatures{}, rbdImageGuardError("decode RBD mirror image info: missing or differing mirroring fields")
	}
	return info, native.Features, nil
}

type rbdObservedService struct {
	ServiceID  string `json:"service_id"`
	InstanceID string `json:"instance_id"`
	DaemonID   string `json:"daemon_id"`
}

type rbdObservedStatus struct {
	State, Description, LastUpdate string
	Service                        *rbdObservedService
}

// imageStatus reads the replay status of the image spec, which must have name
// and globalID.
func (r rbdNativeRead) imageStatus(ctx context.Context, client testcontainers.Container, spec, name, globalID string) (rbdObservedStatus, error) {
	var result rbdObservedStatus
	data, err := r.exec(ctx, client, "read "+r.image+" status", "rbd", "mirror", "image", "status", spec, "--format", "json")
	if err != nil {
		return result, err
	}
	if err := r.json(data); err != nil {
		return result, err
	}
	var native struct {
		Name        *string                         `json:"name"`
		GlobalID    *string                         `json:"global_id"`
		State       nativeField[string]             `json:"state"`
		Description nativeField[string]             `json:"description"`
		LastUpdate  nativeField[string]             `json:"last_update"`
		Service     nativeField[rbdObservedService] `json:"daemon_service"`
	}
	if json.Unmarshal(data, &native) != nil || native.Name == nil || *native.Name != name || native.GlobalID == nil || *native.GlobalID != globalID {
		return result, rbdImageGuardError("decode RBD mirror image status: missing, malformed or differing identity")
	}
	if native.Service.null {
		return result, rbdImageGuardError("decode RBD mirror image status: null daemon service")
	}
	state, description, updated, service := native.State.value, native.Description.value, native.LastUpdate.value, native.Service.value
	// Ceph omits all local fields when no local site report exists yet.
	// This supported initial state is non-ready, not a malformed schema.
	if state == nil && description == nil && updated == nil && service == nil {
		if native.State.null || native.Description.null || native.LastUpdate.null {
			return result, rbdImageGuardError("decode RBD mirror image status: null local fields")
		}
		return result, nil
	}
	if state == nil || description == nil || updated == nil || !validRBDMirrorObservedState(*state) {
		return result, rbdImageGuardError("decode RBD mirror image status: missing, malformed or differing identity/state")
	}
	// service is optional in v20.2.4; an incomplete present service cannot be
	// used as proof of a live owned receiving daemon.
	if service != nil && (service.ServiceID == "" || service.InstanceID == "" || service.DaemonID == "") {
		return result, rbdImageGuardError("decode RBD mirror image status: incomplete daemon service identity")
	}
	result.State, result.Description, result.LastUpdate, result.Service = *state, *description, *updated, service
	return result, nil
}

func validRBDMirrorObservedState(state string) bool {
	parts := strings.Split(state, "+")
	return len(parts) == 2 && slices.Contains([]string{"up", "down"}, parts[0]) && slices.Contains([]string{"unknown", "error", "syncing", "starting_replay", "replaying", "stopping_replay", "stopped"}, parts[1])
}

// Observer guards distinguish unavailable native queries from a successful
// read proving identity drift. Setup clients avoid taking a cluster mutation
// mutex that could outlive this observation's caller deadline.
func (p *rbdMirrorPair) checkObservedIdentities(ctx context.Context) error {
	_, err := rbdObservedRead.checkSites(ctx, p.config.Pool, p.setupSites(), "RBD mirror UUID, scope, remote mapping or site identity changed during observation")
	return err
}
