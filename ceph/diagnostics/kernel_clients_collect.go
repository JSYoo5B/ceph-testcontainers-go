package diagnostics

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidence"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/session"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/hookreg"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelowner"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
	"github.com/testcontainers/testcontainers-go"
)

// The sources of the kernel client observations, in report order.
const (
	kernelSourceSecrets     = "cluster-secrets"
	kernelSourceEngine      = "engine"
	kernelSourceClusterFSID = "cluster-fsid"
	kernelSourceInspection  = "inspection"
	kernelSourceTarget      = "target"
	kernelSourceHelper      = "helper"
	kernelSourceRecord      = "owner-record"
	kernelSourceRBDClients  = "rbd-clients"
	kernelSourceMDSSessions = "mds-sessions"
	kernelSourceReport      = "report"
)

// unavailableError is a source that is gone or not established.
type unavailableError struct{ reason string }

func (e unavailableError) Error() string { return e.reason }

func unavailable(reason string) error { return unavailableError{reason: reason} }

// kernelRun is one collection.
type kernelRun struct {
	config  KernelClientConfig
	sources kernelSources
	now     func() time.Time
	// fsid is the cluster's FSID, empty when it could not be read.
	fsid string
	// inventory is the inspection's verdicts, nil without one.
	inventory *kernelclient.Inventory
	// inspection is the error that left no inventory, nil with one or
	// without InspectionImage.
	inspection error
}

func collectKernelClients(ctx context.Context, config KernelClientConfig, targets []KernelClientTarget, sources kernelSources) (*KernelClientReport, error) {
	run := &kernelRun{config: config, sources: sources, now: func() time.Time { return time.Now().UTC() }}
	report := &KernelClientReport{SchemaVersion: 1, StartedAt: run.now(), Observations: []KernelObservation{}, Targets: []KernelClientEvidence{}}
	var secrets []string
	report.Observations = append(report.Observations, run.observe(ctx, kernelSourceSecrets, func(ctx context.Context) error {
		var err error
		secrets, err = sources.secrets(ctx)
		return err
	}))
	report.Observations = append(report.Observations, run.observe(ctx, kernelSourceEngine, func(ctx context.Context) error {
		var err error
		report.Engine, err = sources.engine(ctx)
		return err
	}))
	report.Observations = append(report.Observations, run.observe(ctx, kernelSourceClusterFSID, func(ctx context.Context) error {
		var err error
		run.fsid, err = sources.clusterFSID(ctx)
		return err
	}))
	report.ClusterFSID = run.fsid
	if config.InspectionImage != "" {
		observation := run.observe(ctx, kernelSourceInspection, func(ctx context.Context) error {
			var err error
			run.inventory, err = sources.inspect(ctx, config.InspectionImage)
			if err == nil && run.inventory == nil {
				err = errors.New("the inspection returned no inventory")
			}
			return err
		})
		if observation.Status != KernelObserved {
			run.inventory, run.inspection = nil, errors.New(observation.Error)
		} else {
			report.Engine.Boot = run.inventory.Boot
		}
		report.Observations = append(report.Observations, observation)
	}
	selected := map[string]string{}
	for _, target := range targets {
		report.Targets = append(report.Targets, run.target(ctx, target, selected))
	}
	return run.finish(ctx, report, secrets)
}

// observe runs one read under the operation timeout and records how it
// ended. The read's error decides the status: an unavailable source, a
// command that may still run, or a failure.
func (run *kernelRun) observe(ctx context.Context, source string, read func(context.Context) error) KernelObservation {
	observation := KernelObservation{Source: source, StartedAt: run.now()}
	err := ctx.Err()
	if err == nil {
		probe, cancel := context.WithTimeout(ctx, run.config.OperationTimeout)
		err = read(probe)
		if err == nil {
			err = probe.Err()
		}
		cancel()
	}
	observation.FinishedAt = run.now()
	run.settle(&observation, err)
	return observation
}

// settle sets the status and error of an observation that ended with err.
func (run *kernelRun) settle(observation *KernelObservation, err error) {
	var gone unavailableError
	switch {
	case err == nil:
		observation.Status = KernelObserved
		return
	case errors.As(err, &gone):
		observation.Status = KernelUnavailable
	default:
		observation.Status = KernelFailed
		if _, unconfirmed := supervised.Unconfirmed(err); unconfirmed {
			observation.Status = KernelUnsettled
			err = fmt.Errorf("its command may still run: %w", err)
		}
	}
	observation.Error = err.Error()
}

// skipped is an observation that did not run because its source is not
// available.
func (run *kernelRun) skipped(source, reason string) KernelObservation {
	at := run.now()
	return KernelObservation{Source: source, Status: KernelUnavailable, StartedAt: at, FinishedAt: at, Error: reason}
}

// target collects one target.
func (run *kernelRun) target(ctx context.Context, target KernelClientTarget, selected map[string]string) KernelClientEvidence {
	e := KernelClientEvidence{Name: target.Name, State: KernelClientUnknown, Observations: []KernelObservation{}}
	var helper testcontainers.Container
	var expected kernelclient.Kind
	var mountHostname string
	choices := 0
	if target.RBDMapping != nil {
		choices++
		expected, e.RecordID, helper = kernelclient.KindRBDMapping, target.RBDMapping.RecordID, target.RBDMapping.Container
		e.RBDMountState = KernelClientUnknown
	}
	if target.CephFSMount != nil {
		choices++
		expected, e.RecordID, helper = kernelclient.KindCephFSMount, target.CephFSMount.RecordID, target.CephFSMount.Container
		if target.CephFSMount.Mount.MountPoint != "" {
			e.RecordedCephFSMount = allowMount(target.CephFSMount.Mount)
			mountHostname = target.CephFSMount.Mount.Hostname
		}
	}
	if target.RecordID != "" {
		choices++
		e.RecordID = target.RecordID
	}
	e.Kind = expected
	if e.Name == "" {
		e.Name = e.RecordID
	}
	if reason := run.invalidTarget(target, choices, e.RecordID, selected); reason != "" {
		// A refused target keeps only a valid name and the refusal: the
		// record ID and the handle's identity are not reported.
		observation := run.skipped(kernelSourceTarget, reason)
		observation.Status = KernelFailed
		refused := KernelClientEvidence{Name: e.Name, State: KernelClientUnknown, Observations: []KernelObservation{observation}}
		if e.Name == e.RecordID || !utf8.ValidString(e.Name) || len(e.Name) > 128 || strings.ContainsFunc(e.Name, isControl) {
			refused.Name = ""
		}
		return refused
	}
	selected[e.RecordID] = e.Name
	if target.RBDMapping != nil {
		snapshot := hookreg.KRBD.(func(*krbd.Container, context.Context) (kernelclient.RBDMapping, kernelclient.RBDMount, error))
		observation := run.observe(ctx, kernelSourceTarget, func(probe context.Context) error {
			device, m, err := snapshot(target.RBDMapping, probe)
			if err != nil {
				return err
			}
			if validRBDMount(m, &device, e.RecordID) {
				e.RecordedRBDMount = allowRBDMount(m)
			}
			if device.Device != "" {
				e.RecordedRBDMapping = &device
			}
			return nil
		})
		if observation.Status != KernelObserved {
			e.Observations = append(e.Observations, observation)
		}
	}
	live := target.RBDMapping != nil || target.CephFSMount != nil
	if live {
		run.liveRecord(ctx, &e, helper, expected)
	}
	run.verdict(&e, live)
	switch e.Kind {
	case kernelclient.KindRBDMapping:
		run.rbdClients(ctx, &e)
	case kernelclient.KindCephFSMount:
		if mountHostname == "" && e.Request != nil {
			mountHostname = e.Request.Hostname
		}
		run.mdsSessions(ctx, &e, mountHostname)
	}
	return e
}

func isControl(r rune) bool { return r < 0x20 || r == 0x7f }

// invalidTarget is the reason a target is refused, or empty.
func (run *kernelRun) invalidTarget(target KernelClientTarget, choices int, record string, selected map[string]string) string {
	switch {
	case choices == 0:
		return "the target selects no kernel client fixture or record"
	case choices > 1:
		return "the target selects more than one of RBDMapping, CephFSMount and RecordID"
	case len(target.Name) > 128 || !utf8.ValidString(target.Name) || strings.ContainsFunc(target.Name, isControl):
		return "the target name is longer than 128 bytes or has control characters"
	case !naming.ValidUUID(record, naming.CanonicalUUID) || strings.ToLower(record) != record:
		return "the target's record ID is not a canonical lower case UUID"
	}
	if earlier, ok := selected[record]; ok {
		return fmt.Sprintf("the record was already selected by target %q", earlier)
	}
	return ""
}

// liveRecord reads the helper's Docker state and, while it runs, the owner
// record through it.
func (run *kernelRun) liveRecord(ctx context.Context, e *KernelClientEvidence, helper testcontainers.Container, kind kernelclient.Kind) {
	if evidence.IsNil(helper) {
		e.Observations = append(e.Observations, run.skipped(kernelSourceHelper, "the fixture has no helper container"),
			run.skipped(kernelSourceRecord, "the fixture has no helper to read its owner record"))
		return
	}
	e.HelperID = helper.GetContainerID()
	usable := false
	e.Observations = append(e.Observations, run.observe(ctx, kernelSourceHelper, func(ctx context.Context) error {
		state, err := run.sources.helper(ctx, e.HelperID)
		switch {
		case err != nil:
			return err
		case !state.exists:
			return unavailable("the fixture's helper container was removed")
		case state.label != e.RecordID:
			return fmt.Errorf("container %s is not the helper of record %s", e.HelperID, e.RecordID)
		case !state.running:
			return unavailable(fmt.Sprintf("the fixture's helper container is %s, not running", state.status))
		}
		usable = true
		return nil
	}))
	if !usable {
		e.Observations = append(e.Observations, run.skipped(kernelSourceRecord, "the fixture's helper is unavailable; the owner record and the kernel state were not read"))
		return
	}
	var truncated bool
	observation := run.observe(ctx, kernelSourceRecord, func(ctx context.Context) error {
		lockWait := max(run.config.OperationTimeout/2, time.Second)
		reply, err := run.sources.observe(ctx, helper, e.RecordID, lockWait)
		if err != nil {
			return kernelowner.Classify(ctx, "observe kernel client record", err)
		}
		truncated, err = run.applyRecord(e, kind, reply)
		return err
	})
	if observation.Status != KernelObserved && kind == kernelclient.KindRBDMapping {
		e.RBDMountState, e.CurrentRBDMount, e.Holders = KernelClientUnknown, nil, nil
	}
	observation.Truncated = truncated
	e.Observations = append(e.Observations, observation)
}

// The states that owner.py's observe command reports for each kind.
var ownerStates = map[kernelclient.Kind][]KernelClientState{
	kernelclient.KindRBDMapping:  {KernelClientPresent, KernelClientReplaced, KernelClientAbsent},
	kernelclient.KindCephFSMount: {KernelClientPresent, KernelClientCovered, KernelClientDisplaced, KernelClientHeld, KernelClientReplaced, KernelClientAbsent},
}

// applyRecord reads an observe reply into e. It reports whether a list was
// truncated.
func (run *kernelRun) applyRecord(e *KernelClientEvidence, kind kernelclient.Kind, reply kernelowner.Reply) (bool, error) {
	if reply.Status != kernelowner.StatusOK {
		if reply.Kind == "pending" {
			e.State = KernelClientPending
		}
		return false, kernelowner.Refusal("observe kernel client record", reply)
	}
	var observed kernelowner.Observation
	if err := reply.Decode(&observed); err != nil {
		return false, fmt.Errorf("decode the owner record: %w", err)
	}
	record := observed.Record
	switch {
	case record == nil:
		e.State = KernelClientUnrecorded
		return false, nil
	case record.Invalid:
		return false, errors.New("the owner record cannot be read")
	case kernelclient.Kind(record.Kind) != kind || record.ID != e.RecordID:
		return false, fmt.Errorf("the owner record is %s %s, not %s %s", record.Kind, record.ID, kind, e.RecordID)
	}
	request := kernelclient.Request(record.Spec)
	e.Request, e.Phase, e.Boot = &request, record.Phase, record.Boot
	if err := run.recorded(e, record.Native); err != nil {
		return false, err
	}
	if record.Phase != "confirmed" {
		e.State = KernelClientUnconfirmed
		return false, nil
	}
	state := KernelClientState(observed.State)
	if !slices.Contains(ownerStates[kind], state) {
		return false, fmt.Errorf("unknown kernel state %q of the owner record", observed.State)
	}
	e.State = state
	switch kind {
	case kernelclient.KindRBDMapping:
		current, err := kernelowner.Identity[kernelowner.Mapping](observed.Current)
		if err != nil {
			return false, fmt.Errorf("decode the current mapping: %w", err)
		}
		if current != nil {
			mapping := kernelclient.RBDMapping(*current)
			e.CurrentRBDMapping = &mapping
		}
		return run.rbdMount(e, record.FS, observed.FS)
	case kernelclient.KindCephFSMount:
		current, err := kernelowner.Identity[kernelowner.CephFSMount](observed.Current)
		if err != nil {
			return false, fmt.Errorf("decode the current mount: %w", err)
		}
		if current != nil {
			e.CurrentCephFSMount = allowMount(kernelclient.CephFSMount(*current))
		}
	}
	return run.addHolders(e, ownerHolders(observed.Holders)), nil
}

// ownerHolders converts the holders that owner.py reported.
func ownerHolders(in []kernelowner.Holder) []kernelclient.Holder {
	return kernelowner.Each(in, func(h kernelowner.Holder) kernelclient.Holder { return kernelclient.Holder(h) })
}

func (run *kernelRun) addHolders(e *KernelClientEvidence, all []kernelclient.Holder) bool {
	holders, truncated := bounded(all, run.config.MaxItems)
	for _, h := range holders {
		e.Holders = append(e.Holders, KernelHolder{Namespace: h.Namespace, PID: h.PID, Command: h.Command, ContainerID: h.ContainerID, MountPointCount: len(h.MountPoints)})
	}
	return truncated
}

// recorded fills the recorded identity from a record's native identity when
// the fixture's handle has none. A native identity that is present and does
// not decode is an error.
func (run *kernelRun) recorded(e *KernelClientEvidence, native json.RawMessage) error {
	switch e.Kind {
	case kernelclient.KindRBDMapping:
		m, err := kernelowner.Identity[kernelowner.Mapping](native)
		if err != nil {
			return fmt.Errorf("decode the recorded mapping: %w", err)
		}
		if e.RecordedRBDMapping == nil && m != nil && m.Device != "" {
			mapping := kernelclient.RBDMapping(*m)
			e.RecordedRBDMapping = &mapping
		}
	case kernelclient.KindCephFSMount:
		m, err := kernelowner.Identity[kernelowner.CephFSMount](native)
		if err != nil {
			return fmt.Errorf("decode the recorded mount: %w", err)
		}
		if m != nil && m.MountPoint != "" {
			if e.RecordedCephFSMount == nil {
				e.RecordedCephFSMount = allowMount(kernelclient.CephFSMount(*m))
			} else if e.RecordedCephFSMount.SessionID == 0 {
				e.RecordedCephFSMount.SessionID = m.SessionID
			}
		}
	}
	return nil
}

// verdict adds the inspection's judgement of the target's record. A target
// without a live handle depends on it.
func (run *kernelRun) verdict(e *KernelClientEvidence, live bool) {
	if run.inventory == nil {
		switch {
		case live:
		case run.config.InspectionImage == "":
			e.Observations = append(e.Observations, run.skipped(kernelSourceInspection, "without InspectionImage, a record without a live fixture is not read"))
		default:
			e.Observations = append(e.Observations, run.skipped(kernelSourceInspection, fmt.Sprintf("the inspection failed: %v", run.inspection)))
		}
		return
	}
	for _, r := range run.inventory.Resources {
		if r.ID != e.RecordID {
			continue
		}
		if e.Kind != "" && r.Kind != e.Kind {
			e.Observations = append(e.Observations, KernelObservation{Source: kernelSourceInspection, Status: KernelFailed, StartedAt: run.now(), FinishedAt: run.now(),
				Error: fmt.Sprintf("the inspected record is of kind %s, not %s", r.Kind, e.Kind)})
			return
		}
		e.Kind = r.Kind
		e.Verdict = &KernelRecordVerdict{Outcome: r.Outcome, Detail: r.Detail}
		if e.Request == nil {
			spec := r.Request
			e.Request, e.Phase, e.Boot = &spec, r.Phase, r.Boot
		}
		if e.RecordedRBDMapping == nil && r.RBDMapping != nil {
			m := *r.RBDMapping
			e.RecordedRBDMapping = &m
		}
		if r.Kind == kernelclient.KindRBDMapping && (!live || e.RecordedRBDMount == nil && e.RBDMountState == KernelClientUnknown) {
			inspectedMount(e, r, live)
		}
		if e.RecordedCephFSMount == nil && r.CephFSMount != nil {
			e.RecordedCephFSMount = allowMount(*r.CephFSMount)
		}
		if !live && run.addHolders(e, r.Holders) {
			at := run.now()
			e.Observations = append(e.Observations, KernelObservation{Source: kernelSourceInspection, Status: KernelObserved, StartedAt: at, FinishedAt: at, Truncated: true})
		}
		return
	}
	// The inspection read every record of the engine: this one is not
	// among them.
	if e.State == KernelClientUnknown {
		e.State = KernelClientUnrecorded
	}
}

// rbdClients reads the watchers and locks of a mapping's image and keeps
// those of its kernel client.
func (run *kernelRun) rbdClients(ctx context.Context, e *KernelClientEvidence) {
	identity := e.RecordedRBDMapping
	if identity == nil && e.Request != nil && e.Request.Image != "" {
		identity = &kernelclient.RBDMapping{ClusterFSID: e.Request.ClusterFSID, Pool: e.Request.Pool, Namespace: e.Request.Namespace, Image: e.Request.Image,
			ImageID: e.Request.ImageID}
	}
	switch {
	case identity == nil || identity.Image == "":
		e.Observations = append(e.Observations, run.skipped(kernelSourceRBDClients, "the mapped image is not known"))
		return
	case run.fsid == "":
		e.Observations = append(e.Observations, run.skipped(kernelSourceRBDClients, "the cluster's FSID is not known, so the image cannot be tied to it"))
		return
	case identity.ClusterFSID != run.fsid:
		e.Observations = append(e.Observations, run.skipped(kernelSourceRBDClients, fmt.Sprintf("the mapping belongs to cluster %s, not this cluster", identity.ClusterFSID)))
		return
	case identity.ImageID == "":
		e.Observations = append(e.Observations, run.skipped(kernelSourceRBDClients, "the mapped image's ID is not known, so its name cannot be tied to it"))
		return
	}
	client, clientKnown := uint64(0), false
	if id, ok := strings.CutPrefix(identity.ClientID, "client"); ok {
		parsed, err := strconv.ParseUint(id, 10, 64)
		client, clientKnown = parsed, err == nil
	}
	var truncated bool
	observation := run.observe(ctx, kernelSourceRBDClients, func(ctx context.Context) error {
		// A status that comes with an error holds what was read before it.
		status, err := run.sources.imageClients(ctx, identity.Pool, identity.Namespace, identity.Image)
		switch {
		case status == nil && err == nil:
			return errors.New("the image's clients were not returned")
		case status == nil:
			return err
		case status.ImageID != identity.ImageID:
			return unavailable(fmt.Sprintf("image %s is now image ID %q, not the mapped %q; its clients are not the mapping's", identity.Image, status.ImageID, identity.ImageID))
		case !clientKnown:
			e.OtherWatchers, e.OtherLocks = len(status.Watchers), len(status.Locks)
			return errors.Join(err, unavailable("the mapping's kernel client ID is not known; its watchers and locks cannot be told from others"))
		}
		var watchers []rbd.ImageWatcher
		for _, w := range status.Watchers {
			if w.ClientID == client {
				watchers = append(watchers, w)
			} else {
				e.OtherWatchers++
			}
		}
		var locks []rbd.ImageLock
		for _, l := range status.Locks {
			if l.Locker == fmt.Sprintf("client.%d", client) {
				locks = append(locks, l)
			} else {
				e.OtherLocks++
			}
		}
		var cutWatchers, cutLocks bool
		e.Watchers, cutWatchers = bounded(watchers, run.config.MaxItems)
		e.Locks, cutLocks = bounded(locks, run.config.MaxItems)
		truncated = cutWatchers || cutLocks
		return err
	})
	observation.Truncated = observation.Truncated || truncated
	e.Observations = append(e.Observations, observation)
}

// mdsSessions reads the MDS sessions of a mount's filesystem and keeps those
// that report its host name or its recorded session ID.
func (run *kernelRun) mdsSessions(ctx context.Context, e *KernelClientEvidence, hostname string) {
	var name, fsid string
	if e.Request != nil {
		name, fsid = e.Request.Filesystem, e.Request.ClusterFSID
	}
	var sessionID uint64
	if e.RecordedCephFSMount != nil {
		sessionID = e.RecordedCephFSMount.SessionID
	}
	switch {
	case hostname == "" && sessionID == 0:
		e.Observations = append(e.Observations, run.skipped(kernelSourceMDSSessions, "the mount's host name and session are not known"))
		return
	case fsid == "" || name == "":
		e.Observations = append(e.Observations, run.skipped(kernelSourceMDSSessions, "the mount's cluster and filesystem are not known, so its sessions cannot be told from others"))
		return
	case run.fsid == "":
		e.Observations = append(e.Observations, run.skipped(kernelSourceMDSSessions, "the cluster's FSID is not known, so the mount cannot be tied to it"))
		return
	case fsid != run.fsid:
		e.Observations = append(e.Observations, run.skipped(kernelSourceMDSSessions, fmt.Sprintf("the mount belongs to cluster %s, not this cluster", fsid)))
		return
	}
	var truncated bool
	observation := run.observe(ctx, kernelSourceMDSSessions, func(ctx context.Context) error {
		sessions, err := run.sources.sessions(ctx, name)
		var own []session.Session
		for _, s := range sessions {
			if (hostname != "" && s.Hostname == hostname) || (sessionID != 0 && s.ID == sessionID) {
				own = append(own, s)
			} else {
				e.OtherSessions++
			}
		}
		e.Sessions, truncated = bounded(own, run.config.MaxItems)
		return err
	})
	observation.Truncated = observation.Truncated || truncated
	e.Observations = append(e.Observations, observation)
}

// allowMount keeps the allowlisted identity of a mount.
func allowMount(m kernelclient.CephFSMount) *KernelCephFSMount {
	return &KernelCephFSMount{MountPoint: m.MountPoint, MountID: m.MountID, SuperblockDevice: m.SuperblockDevice, Type: m.Type, ReadOnly: m.ReadOnly,
		Hostname: m.Hostname, SessionID: m.SessionID}
}

func bounded[T any](items []T, limit int) ([]T, bool) {
	if len(items) <= limit {
		return items, false
	}
	return items[:limit], true
}

// finish redacts and bounds every text, decides completeness and joins the
// observation errors. Enum values are kept as they are. Free text (a target
// name, an observation error, a verdict detail, a holder command) is
// redacted and cut at MaxOutputBytes. A structural value (an identifier, a
// name, a path or an address that ties the report to a native resource) is
// never altered: one that redaction would change, or that is longer than
// MaxOutputBytes, is omitted. A gap note on the target, or on the report,
// names every cut or omitted field.
func (run *kernelRun) finish(ctx context.Context, report *KernelClientReport, secrets []string) (*KernelClientReport, error) {
	redact := evidence.Redactor(slices.Concat(run.config.RedactValues, secrets))
	limit := run.config.MaxOutputBytes
	gap := func(source string, budget *textBudget) KernelObservation {
		at := run.now()
		return KernelObservation{Source: source, Status: KernelObserved, StartedAt: at, FinishedAt: at, Error: budget.note(), Truncated: budget.truncated()}
	}
	observations, targets := report.Observations, report.Targets
	report.Observations, report.Targets = nil, nil
	budget := &textBudget{redact: redact, limit: limit}
	budget.walk(reflect.ValueOf(report).Elem(), "")
	if budget.note() != "" {
		observations = append(observations, gap(kernelSourceReport, budget))
	}
	report.Observations, report.Targets = observations, targets
	for i := range report.Targets {
		target := &report.Targets[i]
		observations := target.Observations
		target.Observations = nil
		budget := &textBudget{redact: redact, limit: limit}
		budget.walk(reflect.ValueOf(target).Elem(), "")
		if budget.note() != "" {
			observations = append(observations, gap(kernelSourceTarget, budget))
		}
		target.Observations = observations
	}
	var errs []error
	settle := func(owner string, observations []KernelObservation) bool {
		complete := true
		for i := range observations {
			o := &observations[i]
			if o.Error != "" {
				message, clipped := evidence.BoundText(redact(o.Error), limit)
				o.Error, o.Truncated = message, o.Truncated || clipped
			}
			if o.Status != KernelObserved {
				complete = false
				errs = append(errs, fmt.Errorf("%s%s: %s: %s", owner, o.Source, o.Status, o.Error))
			}
			complete = complete && !o.Truncated
		}
		return complete
	}
	report.Complete = settle("", report.Observations)
	for i := range report.Targets {
		target := &report.Targets[i]
		target.Complete = settle(fmt.Sprintf("kernel client %q ", target.Name), target.Observations)
		report.Complete = report.Complete && target.Complete
	}
	if err := ctx.Err(); err != nil {
		report.Complete = false
		errs = append(errs, err)
	}
	report.FinishedAt = run.now()
	return report, errors.Join(errs...)
}
