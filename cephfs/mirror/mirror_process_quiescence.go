package mirror

import (
	"context"
	"errors"
	"maps"
	"strconv"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/moby/moby/api/types/container"
	mobycl "github.com/moby/moby/client"
)

// A raw binding is a positive association to a trusted ordinary Docker API
// endpoint, not engine authentication, daemon incarnation or restore lineage.
type cephFSOriginalProcessDocker interface {
	Info(context.Context, mobycl.InfoOptions) (mobycl.SystemInfoResult, error)
	ContainerInspect(context.Context, string, mobycl.ContainerInspectOptions) (mobycl.ContainerInspectResult, error)
	Close() error
}

type cephFSOriginalProcessHandle interface {
	GetContainerID() string
	Inspect(context.Context) (*container.InspectResponse, error)
}

type cephFSBoundOriginalProcess struct {
	mu                                       sync.Mutex
	docker                                   cephFSOriginalProcessDocker
	originalHandle                           cephFSOriginalProcessHandle
	engineID, containerID, creationStartedAt string
	closed                                   bool
}

// ProcessBindingStatus is a local snapshot of optional capability.
// State contains a finite reason; factory errors and endpoint bodies are omitted.
type ProcessBindingStatus struct {
	Available                    bool
	State, EngineID, ContainerID string
}

// ProcessObserverBindingStatus reports local optional binding availability.
// It does not query Docker or establish task cessation.
//
// State is disabled, bound, partial-startup, context-unavailable,
// factory-error, empty-client, positive-binding-failed or closed, and
// unavailable for a nil Daemon.
//
//purpose:observation
func (d *Daemon) ProcessObserverBindingStatus() ProcessBindingStatus {
	if d == nil {
		return ProcessBindingStatus{State: "unavailable"}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	state := d.processBindingState
	if state == "" {
		state = "disabled"
	}
	result := ProcessBindingStatus{State: state}
	if b := d.originalProcess; b != nil {
		b.mu.Lock()
		defer b.mu.Unlock()
		result.EngineID, result.ContainerID = b.engineID, b.containerID
		result.Available = !b.closed
		if b.closed {
			result.State = "closed"
		}
	}
	return result
}

func bindOriginalProcessCandidate(ctx context.Context, d *Daemon, h cephFSOriginalProcessHandle, raw cephFSOriginalProcessDocker, factoryErr error) *cephFSBoundOriginalProcess {
	d.processBindingState = "positive-binding-failed"
	if factoryErr != nil {
		if raw != nil {
			_ = raw.Close()
		}
		d.processBindingState = "factory-error"
		return nil
	}
	if raw == nil {
		d.processBindingState = "empty-client"
		return nil
	}
	b, err := bindCephFSOriginalProcess(ctx, h, raw)
	if err != nil {
		_ = raw.Close()
		return nil
	}
	d.originalProcess, d.processBindingState = b, "bound"
	return b
}

func bindCephFSOriginalProcess(ctx context.Context, h cephFSOriginalProcessHandle, raw cephFSOriginalProcessDocker) (*cephFSBoundOriginalProcess, error) {
	if h == nil || raw == nil || !validCephFSContainerID(h.GetContainerID()) {
		return nil, cephFSObserveGuard("original process binding input is unavailable")
	}
	id := h.GetContainerID()
	before, err := h.Inspect(ctx)
	if err != nil {
		return nil, processQueryError(ctx, "inspect returned original process", err)
	}
	if !validOriginalLiveInspection(before, id) {
		return nil, cephFSObserveGuard("returned original live process is unavailable")
	}
	info, err := raw.Info(ctx, mobycl.InfoOptions{})
	if err != nil {
		return nil, processQueryError(ctx, "read original engine candidate", err)
	}
	if info.Info.ID == "" {
		return nil, cephFSObserveGuard("original engine candidate identity is unavailable")
	}
	b := &cephFSBoundOriginalProcess{docker: raw, originalHandle: h, engineID: info.Info.ID, containerID: id, creationStartedAt: before.State.StartedAt}
	for range 2 {
		probe, err := b.inspect(ctx)
		if err != nil {
			return nil, err
		}
		if probe.missing || !validOriginalLiveInspection(&probe.response, id) || !sameCephFSProcessStart(probe.response.State.StartedAt, before.State.StartedAt) {
			return nil, cephFSObserveGuard("candidate did not positively match the original live run")
		}
		after, err := h.Inspect(ctx)
		if err != nil {
			return nil, processQueryError(ctx, "confirm returned original process", err)
		}
		if h.GetContainerID() != id || !validOriginalLiveInspection(after, id) || !sameCephFSProcessStart(after.State.StartedAt, before.State.StartedAt) {
			return nil, cephFSObserveGuard("returned original process changed during binding")
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return b, nil
}

func validOriginalLiveInspection(i *container.InspectResponse, id string) bool {
	return i != nil && i.ID == id && normalOriginalRawProcess(i.State) && validProcessTime(i.State.StartedAt)
}

type cephFSOriginalProcessProbe struct {
	response container.InspectResponse
	missing  bool
}

// Inspect only the positively bound full CID, never a name/current default.
// Missing is admitted only between two uncached matching raw Info responses.
func (b *cephFSBoundOriginalProcess) inspect(ctx context.Context) (cephFSOriginalProcessProbe, error) {
	var result cephFSOriginalProcessProbe
	if b == nil || b.docker == nil || b.engineID == "" || !validCephFSContainerID(b.containerID) {
		return result, cephFSObserveGuard("original raw process binding is unavailable")
	}
	if err := clusterutil.LockMutex(ctx, &b.mu); err != nil {
		return result, err
	}
	defer b.mu.Unlock()
	if b.closed {
		return result, cephFSObserveGuard("original raw process binding is closed")
	}
	checkEngine := func() error {
		info, err := b.docker.Info(ctx, mobycl.InfoOptions{})
		if err != nil {
			return processQueryError(ctx, "query retained original engine identity", err)
		}
		if info.Info.ID == "" || info.Info.ID != b.engineID {
			return cephFSObserveGuard("retained original engine identity differs")
		}
		return ctx.Err()
	}
	if err := checkEngine(); err != nil {
		return result, err
	}
	i, inspectErr := b.docker.ContainerInspect(ctx, b.containerID, mobycl.ContainerInspectOptions{})
	if err := checkEngine(); err != nil {
		return result, err
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	if inspectErr != nil {
		if servicehook.OnlyMissingHostResource(inspectErr) {
			result.missing = true
			return result, nil
		}
		return result, processQueryError(ctx, "query retained original container", inspectErr)
	}
	if i.Container.ID != b.containerID || i.Container.State == nil {
		return result, cephFSObserveGuard("retained original container response is incomplete or substituted")
	}
	result.response = i.Container
	state := *i.Container.State
	result.response.State = &state
	return result, nil
}

func (b *cephFSBoundOriginalProcess) close(ctx context.Context) error {
	if err := clusterutil.LockMutex(ctx, &b.mu); err != nil {
		return err
	}
	defer b.mu.Unlock()
	if b.closed {
		return nil
	}
	if err := b.docker.Close(); err != nil {
		return processQueryError(ctx, "close original process observer", err)
	}
	b.closed = true
	return nil
}

func processQueryError(ctx context.Context, operation string, native error) error {
	ctxErr := ctx.Err()
	var causes []error
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		if errors.Is(ctxErr, cause) || errors.Is(native, cause) {
			causes = append(causes, cause)
		}
	}
	// Raw endpoint bodies/custom errors are never retained. Both canonical causes
	// survive, including cancellation after the single context snapshot.
	return cephFSObserveQuery(operation, errors.Join(causes...))
}

func normalOriginalRawProcess(s *container.State) bool {
	return normalCephFSMirrorProcess(s) && s.Status == container.StateRunning && s.Pid > 0 && s.Error == ""
}

func confirmCephFSOriginalRun(ctx context.Context, w cephFSRemovalWitness) error {
	if w.daemon == nil || w.originalProcess == nil || w.originalProcess.containerID != w.containerID || w.originalProcess.originalHandle != w.daemon.Container {
		return cephFSObserveGuard("original process receipt binding differs")
	}
	i, err := w.originalProcess.inspect(ctx)
	if err != nil {
		return err
	}
	if i.missing || !validOriginalLiveInspection(&i.response, w.containerID) || !sameCephFSProcessStart(i.response.State.StartedAt, w.startedAt) {
		return cephFSObserveGuard("original receipt run did not positively match its retained binding")
	}
	return ctx.Err()
}

// ProcessQuiescenceStatus is original-cohort evidence only.
// It does not assert graceful teardown, current fixture silence, successful
// remote unlock, irreversibility against checkpoint restore, Drained or Released.
type ProcessQuiescenceStatus struct {
	PeerID, Directory, SourceFilesystem, DestinationFilesystem string
	SourceFilesystemID, DestinationFilesystemID                int
	PolicyRemoved, OriginalQuiescent                           bool
	Daemons                                                    map[string]OriginalProcessStatus
}

// OriginalProcessStatus retains one original run and watcher.
// Evidence is unobserved before a usable read, original-running for the
// captured task or state-pending during an inconclusive transition.
// A later-run (new start), exited (confirmed exit) or container-removed
// (confirmed absence) proves task termination. Watcher retirement is separate.
// New runs and unrelated watchers never replace these receipt identities.
type OriginalProcessStatus struct {
	EngineID, ContainerID, StartedAt, InstanceID                 string
	OriginalTaskEnded, OriginalWatcherRetired, OriginalQuiescent bool
	Evidence, Problem                                            string
}

// cephFSQuiescenceReceipt is a removal receipt whose original processes
// ProcessQuiescence observes and AcknowledgeProcessQuiescence accepts. A peer
// removal and a directory removal differ only in these methods; the
// observation and the acknowledgment are shared.
type cephFSQuiescenceReceipt interface {
	// quiescenceCohort is the original daemon cohort of the receipt.
	quiescenceCohort() *cephFSRemovalCohort
	// quiescenceDirectory is the removed directory, empty for a peer.
	quiescenceDirectory() string
	// quiescenceOwner refuses a receipt that is closed or superseded or whose
	// fixture identity changed; retired original daemons are allowed.
	quiescenceOwner() error
	// policyAbsent reports whether the removed native policy is gone in the
	// original scope.
	policyAbsent(context.Context) (bool, error)
	// nativelyCompleted reports a native graceful completion (Drained or
	// Released), which an acknowledgment never replaces.
	nativelyCompleted() bool
	// acknowledge commits the acknowledged decision. Container.mu is held.
	acknowledge()
}

func (r *PeerRemoval) quiescenceCohort() *cephFSRemovalCohort { return &r.cohort }
func (r *PeerRemoval) quiescenceDirectory() string            { return "" }
func (r *PeerRemoval) quiescenceOwner() error                 { return r.checkHandle() }
func (r *PeerRemoval) nativelyCompleted() bool                { return r.completed }

func (r *PeerRemoval) policyAbsent(ctx context.Context) (bool, error) {
	present, fsPresent, err := r.scope.policy(ctx)
	return !present && !fsPresent && err == nil, err
}

func (r *PeerRemoval) acknowledge() {
	r.scope.mirror.peer.id = ""
	r.processQuiescenceAcknowledged = true
}

func (r *DirectoryRemoval) quiescenceCohort() *cephFSRemovalCohort { return &r.cohort }
func (r *DirectoryRemoval) quiescenceDirectory() string            { return r.directory }
func (r *DirectoryRemoval) quiescenceOwner() error                 { return r.checkDirectoryRemovalHandle(true) }
func (r *DirectoryRemoval) nativelyCompleted() bool                { return r.completed }

func (r *DirectoryRemoval) policyAbsent(ctx context.Context) (bool, error) {
	if err := r.peerPolicy(ctx); err != nil {
		return false, err
	}
	present, err := r.policy(ctx)
	return !present && err == nil, err
}

func (r *DirectoryRemoval) acknowledge() {
	r.forgetDesiredPolicy()
	r.processQuiescenceAcknowledged = true
}

// ProcessQuiescence checks peer policy absence and whether the original tasks ended and their watchers retired.
// It does not mutate completed or relax existing overlap gates.
//
//purpose:observation
func (r *PeerRemoval) ProcessQuiescence(ctx context.Context) (ProcessQuiescenceStatus, error) {
	if r == nil || r.scope == nil {
		return ProcessQuiescenceStatus{}, cephFSObserveGuard("original peer process receipt is unavailable")
	}
	return observeCephFSReceiptProcessQuiescence(ctx, r)
}

// ProcessQuiescence checks path policy absence and whether the original tasks ended and their watchers retired.
// It retains the peer tuple and original path generation.
// Path policy absence is the existing exact native mirror ls observation.
//
//purpose:observation
func (r *DirectoryRemoval) ProcessQuiescence(ctx context.Context) (ProcessQuiescenceStatus, error) {
	if r == nil || r.scope == nil {
		return ProcessQuiescenceStatus{}, cephFSObserveGuard("original directory process receipt is unavailable")
	}
	return observeCephFSReceiptProcessQuiescence(ctx, r)
}

func observeCephFSReceiptProcessQuiescence(ctx context.Context, receipt cephFSQuiescenceReceipt) (ProcessQuiescenceStatus, error) {
	c := receipt.quiescenceCohort()
	result := initialCephFSProcessQuiescenceStatus(c, receipt.quiescenceDirectory())
	if c.scope == nil || c.scope.mirror == nil {
		return result, cephFSObserveGuard("original process receipt owner is unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := clusterutil.LockMutex(ctx, &c.scope.mirror.mu); err != nil {
		return result, err
	}
	defer c.scope.mirror.mu.Unlock()
	return observeCephFSReceiptProcessQuiescenceLocked(ctx, receipt)
}

func initialCephFSProcessQuiescenceStatus(c *cephFSRemovalCohort, directory string) ProcessQuiescenceStatus {
	result := ProcessQuiescenceStatus{Directory: directory, Daemons: make(map[string]OriginalProcessStatus)}
	if c == nil || c.scope == nil {
		return result
	}
	s := c.scope
	result.PeerID, result.SourceFilesystem, result.DestinationFilesystem = s.peerID, s.pair.sourceFilesystem, s.pair.destinationFilesystem
	result.SourceFilesystemID, result.DestinationFilesystemID = s.pair.sourceFilesystemID, s.pair.destinationFilesystemID
	for _, w := range c.witnesses {
		entry := OriginalProcessStatus{ContainerID: w.containerID, StartedAt: w.startedAt, InstanceID: w.instanceID, Evidence: "unobserved"}
		if w.originalProcess != nil {
			entry.EngineID = w.originalProcess.engineID
		}
		result.Daemons[w.name] = entry
	}
	return result
}

// Called with mirror.mu held. Proof and an explicit acknowledgment decision can
// share one fixture gate without admitting a local generation change between.
func observeCephFSReceiptProcessQuiescenceLocked(ctx context.Context, receipt cephFSQuiescenceReceipt) (ProcessQuiescenceStatus, error) {
	c := receipt.quiescenceCohort()
	result := initialCephFSProcessQuiescenceStatus(c, receipt.quiescenceDirectory())
	if c.scope == nil || c.scope.mirror == nil {
		return result, cephFSObserveGuard("original process receipt owner is unavailable")
	}
	if err := receipt.quiescenceOwner(); err != nil {
		return result, err
	}
	if err := c.validateProcesses(ctx); err != nil {
		return result, err
	}
	absent, err := receipt.policyAbsent(ctx)
	if err != nil {
		return result, err
	}
	result.PolicyRemoved = absent
	if !absent {
		return result, ctx.Err()
	}
	before, err := c.scope.watchers(ctx)
	if err != nil {
		return result, err
	}
	if err := validateQuiescenceWatchers(before); err != nil {
		return result, err
	}
	first, err := probeCephFSOriginalProcesses(ctx, c, before, &result)
	if err != nil {
		return result, err
	}
	if err := confirmCephFSOriginalProcessesUnchanged(ctx, c, before, first, &result); err != nil {
		return result, err
	}
	// Policy/owner/context rechecks precede every published per-member success.
	absent, err = receipt.policyAbsent(ctx)
	if err != nil {
		return result, err
	}
	result.PolicyRemoved = absent
	if err := receipt.quiescenceOwner(); err != nil {
		return result, err
	}
	if err := c.validateProcesses(ctx); err != nil {
		return result, err
	}
	if err := ctx.Err(); err != nil {
		return result, err
	}
	all := absent
	for name, entry := range result.Daemons {
		entry.OriginalQuiescent = absent && entry.OriginalTaskEnded && entry.OriginalWatcherRetired
		result.Daemons[name] = entry
		all = all && entry.OriginalQuiescent
	}
	result.OriginalQuiescent = all
	return result, nil
}

// probeCephFSOriginalProcesses inspects every original process once, records
// its task evidence and whether its watcher has retired from before, and
// returns the probes for the closing comparison.
func probeCephFSOriginalProcesses(ctx context.Context, c *cephFSRemovalCohort, before map[string]string, result *ProcessQuiescenceStatus) (map[string]cephFSOriginalProcessProbe, error) {
	first := make(map[string]cephFSOriginalProcessProbe)
	for _, w := range c.witnesses {
		i, err := w.originalProcess.inspect(ctx)
		if err != nil {
			return nil, annotateProcessProblem(result, w.name, err)
		}
		kind, ended, err := classifyCephFSOriginalTask(w.startedAt, i)
		if err != nil {
			return nil, annotateProcessProblem(result, w.name, err)
		}
		first[w.name] = i
		entry := result.Daemons[w.name]
		entry.Evidence, entry.OriginalTaskEnded = kind, ended
		entry.OriginalWatcherRetired = originalNumericWatcherRetired(w.instanceID, before)
		result.Daemons[w.name] = entry
	}
	return first, nil
}

// confirmCephFSOriginalProcessesUnchanged rereads the watchers and every
// original process, so that a status assembled across a change is refused.
func confirmCephFSOriginalProcessesUnchanged(ctx context.Context, c *cephFSRemovalCohort, before map[string]string, first map[string]cephFSOriginalProcessProbe, result *ProcessQuiescenceStatus) error {
	after, err := c.scope.watchers(ctx)
	if err != nil {
		return err
	}
	if err := validateQuiescenceWatchers(after); err != nil {
		return err
	}
	if !maps.Equal(before, after) {
		return cephFSObserveQuery("original process watcher set changed during observation", nil)
	}
	for _, w := range c.witnesses {
		i, err := w.originalProcess.inspect(ctx)
		if err != nil {
			return annotateProcessProblem(result, w.name, err)
		}
		if !sameOriginalProcessProbe(first[w.name], i) {
			return cephFSObserveQuery("original process state changed during observation", nil)
		}
	}
	return nil
}

func annotateProcessProblem(result *ProcessQuiescenceStatus, name string, err error) error {
	entry := result.Daemons[name]
	entry.Problem = "original process evidence unavailable"
	if errors.Is(err, errCephFSObservationGuard) {
		entry.Problem = "original process identity guard"
	}
	result.Daemons[name] = entry
	return err
}

func validateQuiescenceWatchers(values map[string]string) error {
	if values == nil {
		return cephFSObserveGuard("complete original process watcher set is unavailable")
	}
	for address, value := range values {
		gid, err := strconv.ParseUint(value, 10, 64)
		if address == "" || err != nil || gid == 0 {
			return cephFSObserveGuard("original process watcher identity is invalid")
		}
	}
	return nil
}

func originalNumericWatcherRetired(baseline string, values map[string]string) bool {
	old, _ := strconv.ParseUint(baseline, 10, 64)
	for _, value := range values {
		gid, _ := strconv.ParseUint(value, 10, 64)
		if gid == old {
			return false
		}
	}
	return true
}

func classifyCephFSOriginalTask(original string, i cephFSOriginalProcessProbe) (string, bool, error) {
	start, err := time.Parse(time.RFC3339Nano, original)
	if err != nil || start.IsZero() {
		return "", false, cephFSObserveGuard("original process start is invalid")
	}
	if i.missing {
		return "container-removed", true, nil
	}
	s := i.response.State
	if s == nil {
		return "", false, cephFSObserveGuard("original process state is unavailable")
	}
	current, err := time.Parse(time.RFC3339Nano, s.StartedAt)
	if err != nil || current.IsZero() {
		return "", false, cephFSObserveGuard("original process observed start is invalid")
	}
	if current.Before(start) {
		return "", false, cephFSObserveGuard("original process start regressed")
	}
	if normalOriginalRawProcess(s) {
		if current.After(start) {
			return "later-run", true, nil
		}
		return "original-running", false, nil
	}
	if s.Status == container.StateRunning {
		return "", false, cephFSObserveGuard("original raw running state is incoherent")
	}
	if s.Status == container.StateExited && !s.Running && !s.Paused && !s.Restarting && !s.Dead && s.Pid == 0 && s.Error == "" {
		finished, err := time.Parse(time.RFC3339Nano, s.FinishedAt)
		if err != nil || finished.IsZero() || finished.Before(start) || finished.Before(current) {
			return "", false, cephFSObserveGuard("original process exit evidence is incoherent")
		}
		return "exited", true, nil
	}
	return "state-pending", false, nil
}

func sameOriginalProcessProbe(a, b cephFSOriginalProcessProbe) bool {
	if a.missing || b.missing {
		return a.missing && b.missing
	}
	if a.response.ID != b.response.ID || a.response.State == nil || b.response.State == nil {
		return false
	}
	x, y := a.response.State, b.response.State
	return x.Status == y.Status && x.Running == y.Running && x.Paused == y.Paused && x.Restarting == y.Restarting && x.Dead == y.Dead && x.Pid == y.Pid && x.Error == y.Error && sameCephFSProcessStart(x.StartedAt, y.StartedAt) && x.FinishedAt == y.FinishedAt
}
