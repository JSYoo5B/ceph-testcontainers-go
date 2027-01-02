package finalize

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidence"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidencehook"
)

// Config selects what the cleanup that TerminateOnCleanup registers does
// before it terminates the cluster. Zero durations select two
// minutes for the checks together, three minutes for the failure archive, and
// three minutes for the cleanups together and again for Terminate; each is at
// most ten minutes.
type Config struct {
	// Archive enables the failure archive: when the test has failed, a
	// check failed or a finalization cleanup failed, the diagnostics, crash
	// metadata, the registered kernel client fixtures and a manifest are
	// written before termination. If Terminate itself fails first, a new
	// directory holds only a final, incomplete manifest of at most 1 MiB.
	// It counts omitted steps and makes no claim about remaining resources.
	// An earlier archive attempt is never retried as a termination archive.
	// The finalization of a passing run collects nothing. For a testing.T
	// with a deadline, it also arms a before-deadline archive: when the test
	// still runs ArchiveTimeout plus ten seconds before the test binary's
	// -timeout, whose panic runs no cleanup, the archive is written while
	// the test and the cluster still run, whether or not the test has
	// failed. It includes reports and optional logs already settled by
	// Verification.Finish without waiting for ongoing evaluations.
	// A test that then passes keeps that archive, with its manifest
	// not final.
	Archive bool
	// ArchiveDirectory is the root under which each archive gets its own
	// directory, named after the test, the cluster and a random execution
	// ID. Empty selects the test's ArtifactDir, which go test keeps only
	// with its -artifacts flag; otherwise it is removed after the test.
	ArchiveDirectory string
	// Scenario labels the manifest, for example with a batch or profile name.
	Scenario string
	// CheckTimeout gives all checks together a cooperative context budget
	// (default 2 minutes), ArchiveTimeout the archive preparation, collectors
	// and snapshot writes (default 3 minutes), and CleanupTimeout the cleanups
	// together and Terminate separately (default 3 minutes). Callbacks and local
	// filesystem calls are joined, never abandoned or overlapped with later
	// cleanup; they can delay finalization indefinitely if they do not return.
	// Completion after expiry is recorded as a failure or incomplete archive.
	// The final manifest rewrite after termination is outside ArchiveTimeout.
	// Each budget is at most 10 minutes; invalid fields are refused before
	// anything is registered.
	CheckTimeout   time.Duration
	ArchiveTimeout time.Duration
	CleanupTimeout time.Duration
	// Diagnostics and CrashMetadata configure the two collectors; select
	// caller-owned clients or mirror daemons with their AdditionalContainers.
	// TerminateOnCleanup keeps its own copy of their AdditionalContainers and
	// RedactValues, so changing or reusing those slices afterwards changes
	// neither the selected targets nor the masked values; the containers
	// that the targets name are still the caller's.
	Diagnostics   diagnostics.Config
	CrashMetadata diagnostics.CrashMetadataConfig
	// KernelClients bounds the collection of the kernel client fixtures
	// that Finalization.CollectKernelClient registers; it collects nothing
	// without a registered target. TerminateOnCleanup keeps its own copy of
	// its RedactValues.
	KernelClients diagnostics.KernelClientConfig
}

// Finalization is the single cleanup path that TerminateOnCleanup registers.
// It runs, in this order: the checks in registration order, the failure
// archive, the cleanups in reverse registration order, then Terminate, so
// that a check registered after the test body still decides whether to
// archive and that a client removed by a cleanup is still there to inspect.
// Captures registered with Capture are settled after the checks and before the
// archive. The archive is written when the test has failed by then, so a
// failure reported by a check or a capture settlement triggers it too, and a
// cleanup that fails when nothing had failed before triggers an archive of
// what still runs, labelled after-cleanup. A first failure in Terminate
// instead records only a manifest when Archive is enabled.
// Test cleanups registered after
// TerminateOnCleanup run before all of this, as Go runs cleanups last-in
// first-out, so route the removal of clients the archive should see through
// Cleanup. A check fails the test by returning an error, by panicking or
// through t. Adding a step after the finalization has started fails the test.
type Finalization struct {
	finalizationLabel
	t      testing.TB
	config Config

	mu       sync.Mutex
	started  bool
	checks   []finalizationStep
	cleanups []finalizationStep
	// captures are the registered packet captures, and captureReports the
	// reports of those that were settled, for the archive.
	captures       []finalizationCapture
	captureReports []finalizationCaptureReport
	// Verifications in activation order for a before-deadline snapshot.
	// Ordinary archives use only the reports applied by the checks.
	verifications       []*Verification
	verificationNames   map[string]bool
	verificationReports []*VerificationReport
	// debugWindows are the registered debug level handles in registration
	// order; a nil entry is a registration without a handle.
	debugWindows []DebugLevelReceipter
	// kernelClients are the kernel client targets of the archive, in
	// registration order.
	kernelClients []diagnostics.KernelClientTarget

	// The cluster's operations, replaced in tests.
	//testdouble:wired-operation
	cluster string
	images  ceph.ImageSet
	//testdouble:wired-operation
	collectDiagnostics func(context.Context, diagnostics.Config) (*diagnostics.Report, error)
	//testdouble:wired-operation
	collectCrash func(context.Context, diagnostics.CrashMetadataConfig) (*diagnostics.CrashMetadataReport, error)
	//testdouble:wired-operation
	collectKernelClients func(context.Context, []diagnostics.KernelClientTarget, diagnostics.KernelClientConfig) (*diagnostics.KernelClientReport, error)
	//testdouble:wired-operation
	clusterSecrets func(context.Context) []string
	//testdouble:wired-operation
	terminate   func(context.Context) error
	activate    func(context.Context, VerificationConfig) (*Verification, error)
	writeFile   func(string, []byte) error
	artifactDir func() (string, bool)
	now         func() time.Time
	newID       func() string
	// deadline is the test binary's deadline, and afterFunc arms the
	// before-deadline archive; both are replaced in tests.
	//testdouble:wired-operation
	deadline func() (time.Time, bool)
	//testdouble:wired-operation
	afterFunc func(time.Duration, func()) *time.Timer
	// deadlineTimer is the armed before-deadline archive, and deadlineDone
	// is closed when its function has returned.
	deadlineTimer *time.Timer
	deadlineDone  chan struct{}
	// secretsMu guards knownSecrets, every cluster secret that a lookup has
	// returned, so that a lookup that times out still masks the earlier ones.
	secretsMu    sync.Mutex
	knownSecrets []string
}

// Promote Format to both values and pointers without copying the handle.
type finalizationLabel struct{}

// Format prints only the handle type to keep redaction secrets out of logs.
func (finalizationLabel) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, "Finalization") }

type finalizationStep struct {
	name string
	run  func(context.Context) error
}

const (
	defaultCheckTimeout   = 2 * time.Minute
	defaultArchiveTimeout = 3 * time.Minute
	defaultCleanupTimeout = 3 * time.Minute
	maxFinalizationBound  = 10 * time.Minute
	// deadlineArchiveGrace is the time left between the end of a
	// before-deadline archive's bound and the test binary's deadline.
	deadlineArchiveGrace = 10 * time.Second
	// secretLookupTimeout bounds one lookup of the cluster's secrets for
	// redaction.
	secretLookupTimeout = 5 * time.Second
)

// TerminateOnCleanup registers one t.Cleanup that finalizes and then
// terminates the cluster, and returns the Finalization to add checks and
// cleanups to. Register it right after ceph.Run instead of another cleanup
// that terminates the cluster, and route the removal of caller-owned clients that
// the archive should still see through Finalization.Cleanup: test cleanups
// registered later run before it.
//
// Every phase uses a fresh context with its own cooperative timeout, because
// the test's context has ended by then. Steps must honor cancellation: an
// uncooperative step delays subsequent cleanup until it returns. Check, collection and storage errors
// never skip the cleanups or Terminate. A check's error and Terminate's error
// fail the test; collection and storage errors are logged and recorded in the
// manifest. With Config.Archive and a test binary deadline, it also arms the
// before-deadline archive that Config.Archive describes. Nothing else runs
// after a forced process exit or a lost runner.
//
//purpose:observation,lifetime
func TerminateOnCleanup(t testing.TB, cluster *ceph.Container, config Config) (*Finalization, error) {
	if cluster == nil || t == nil {
		return nil, invalid(errors.New("TerminateOnCleanup needs a cluster and a test"))
	}
	f, err := newFinalization(t, config)
	if err != nil {
		return nil, err
	}
	facts, _ := ceph.FactsOf(cluster)
	f.cluster, f.images = evidencehook.Owner(cluster), facts.Images
	f.collectDiagnostics = func(ctx context.Context, config diagnostics.Config) (*diagnostics.Report, error) {
		return diagnostics.Collect(ctx, cluster, config)
	}
	f.collectCrash = func(ctx context.Context, config diagnostics.CrashMetadataConfig) (*diagnostics.CrashMetadataReport, error) {
		return diagnostics.CollectCrashMetadata(ctx, cluster, config)
	}
	f.collectKernelClients = func(ctx context.Context, targets []diagnostics.KernelClientTarget, config diagnostics.KernelClientConfig) (*diagnostics.KernelClientReport, error) {
		return diagnostics.CollectKernelClients(ctx, cluster, targets, config)
	}
	f.clusterSecrets = func(ctx context.Context) []string {
		inv, _ := evidencehook.Inventory(ctx, cluster)
		return inv.Secrets
	}
	f.terminate = func(ctx context.Context) error { return cluster.Terminate(ctx) }
	f.activate = func(ctx context.Context, config VerificationConfig) (*Verification, error) {
		return startVerification(ctx, cluster, config)
	}
	f.armDeadline()
	t.Cleanup(f.finalize)
	return f, nil
}

// invalid marks err as a request refused before anything is registered.
func invalid(err error) error {
	return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Err: err}
}

func newFinalization(t testing.TB, config Config) (*Finalization, error) {
	for _, bound := range []*time.Duration{&config.CheckTimeout, &config.ArchiveTimeout, &config.CleanupTimeout} {
		if *bound < 0 || *bound > maxFinalizationBound {
			return nil, invalid(errors.New("finalization timeouts must be between zero and ten minutes"))
		}
	}
	if config.CheckTimeout == 0 {
		config.CheckTimeout = defaultCheckTimeout
	}
	if config.ArchiveTimeout == 0 {
		config.ArchiveTimeout = defaultArchiveTimeout
	}
	if config.CleanupTimeout == 0 {
		config.CleanupTimeout = defaultCleanupTimeout
	}
	if len(config.Scenario) > 256 || strings.ContainsAny(config.Scenario, "\x00\r\n") {
		return nil, invalid(errors.New("finalization scenario must be one line of at most 256 bytes"))
	}
	if strings.ContainsRune(config.ArchiveDirectory, 0) {
		return nil, invalid(errors.New("finalization archive directory contains a NUL byte"))
	}
	// The finalization owns its collectors' selections: a caller that reuses
	// its slices after registration changes neither the targets nor the
	// values redacted. The targets' containers stay the caller's handles.
	config.Diagnostics.AdditionalContainers = slices.Clone(config.Diagnostics.AdditionalContainers)
	config.Diagnostics.RedactValues = slices.Clone(config.Diagnostics.RedactValues)
	config.CrashMetadata.AdditionalContainers = slices.Clone(config.CrashMetadata.AdditionalContainers)
	config.CrashMetadata.RedactValues = slices.Clone(config.CrashMetadata.RedactValues)
	config.KernelClients.RedactValues = slices.Clone(config.KernelClients.RedactValues)
	if _, err := evidence.NormalizeDiagnosticsConfig(evidence.DiagnosticsConfig[diagnostics.Target](config.Diagnostics)); err != nil {
		return nil, invalid(err)
	}
	if _, err := evidence.NormalizeCrashConfig(evidence.CrashConfig[diagnostics.Target](config.CrashMetadata)); err != nil {
		return nil, invalid(err)
	}
	if _, err := evidence.NormalizeKernelClientConfig(evidence.KernelClientConfig(config.KernelClients)); err != nil {
		return nil, invalid(err)
	}
	f := &Finalization{t: t, config: config, now: func() time.Time { return time.Now().UTC() }, newID: newExecutionID}
	f.writeFile = func(path string, data []byte) error { return os.WriteFile(path, data, 0o644) }
	if deadliner, ok := t.(interface{ Deadline() (time.Time, bool) }); ok {
		f.deadline = deadliner.Deadline
	}
	f.afterFunc = time.AfterFunc
	f.artifactDir = func() (string, bool) {
		retained := false
		if value := flag.Lookup("test.artifacts"); value != nil {
			retained = value.Value.String() == "true"
		}
		return t.ArtifactDir(), retained
	}
	return f, nil
}

// Check adds a post-test check. Checks run before the archive decision, in
// registration order, while the cluster and every client still run. A check
// that returns an error, or panics, fails the test and triggers the archive;
// a check may also report through the test itself, including with t.Fatal,
// which ends only the check. Adding a check after
// finalization has started fails the test instead.
//
//purpose:observation
func (f *Finalization) Check(name string, check func(context.Context) error) {
	f.add(&f.checks, "Check", name, check)
}

// Cleanup adds a cleanup that runs after the archive and before Terminate,
// in reverse registration order, such as the removal of a caller-owned
// client. Its error, or panic, fails the test; when nothing has failed
// before, it also triggers an archive of what still runs.
//
//purpose:observation,lifetime
func (f *Finalization) Cleanup(name string, cleanup func(context.Context) error) {
	f.add(&f.cleanups, "Cleanup", name, cleanup)
}

// CollectKernelClient adds a kernel RBD mapping or CephFS kernel mount
// fixture to the failure archive: the archive writes
// diagnostics.CollectKernelClients of every registered target, bounded by
// Config.KernelClients, into kernel-clients.json. The archive runs before the
// cleanups, so terminate the fixture, and before it the consumers that hold
// its device or mount, through Cleanup to keep the resource in the evidence;
// a fixture terminated by a test cleanup registered after
// TerminateOnCleanup is gone by then and reported so. The collection changes
// nothing, and its errors never skip the cleanups or Terminate. Adding a
// target after finalization has started, or more than 64, fails the test
// instead.
//
//purpose:evidence
func (f *Finalization) CollectKernelClient(target diagnostics.KernelClientTarget) {
	if f == nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	// The refusal names the target as the archive would: redacted and cut
	// at the longest valid name.
	label := func() string {
		name, _ := evidence.BoundText(f.redactor()(target.Name), 128)
		return name
	}
	switch {
	case f.started:
		f.t.Errorf("ceph finalization: kernel client %q was added after finalization started", label())
	case len(f.kernelClients) >= evidence.MaxKernelClientTargets:
		f.t.Errorf("ceph finalization: kernel client %q exceeds %d targets", label(), evidence.MaxKernelClientTargets)
	default:
		f.kernelClients = append(f.kernelClients, target)
	}
}

func (f *Finalization) add(steps *[]finalizationStep, kind, name string, run func(context.Context) error) {
	if f == nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if run == nil {
		f.t.Errorf("ceph finalization: %s %q has no function", kind, name)
		return
	}
	if f.started {
		f.t.Errorf("ceph finalization: %s %q was added after finalization started", kind, name)
		return
	}
	*steps = append(*steps, finalizationStep{name: name, run: run})
}

// finalizationRun is the state of one finalization, which the manifest
// reports.
type finalizationRun struct {
	manifest finalizationManifest
	// directory is where the archive is written; empty until it exists.
	directory string
	// archiveAttempted keeps a second trigger from retrying a failed archive
	// directory, whose creation may have ended the cleanup's goroutine.
	archiveAttempted bool
}

// armDeadline arms the before-deadline archive when the archive is enabled
// and the test binary has a deadline that leaves room for it.
func (f *Finalization) armDeadline() {
	if !f.config.Archive || f.deadline == nil {
		return
	}
	deadline, ok := f.deadline()
	if !ok {
		return
	}
	wait := time.Until(deadline) - f.config.ArchiveTimeout - deadlineArchiveGrace
	if wait <= 0 {
		return
	}
	done := make(chan struct{})
	f.deadlineDone = done
	f.deadlineTimer = f.afterFunc(wait, func() {
		defer close(done)
		f.archiveBeforeDeadline(deadline)
	})
}

// archiveBeforeDeadline writes an archive of the still-running test into
// its own directory, labelled before-deadline. The test binary's timeout
// panic that follows runs no cleanup, so its manifest is never final and
// records no cleanup or termination. A test that ends after it is finalized
// as usual, with its own archive when it has failed.
func (f *Finalization) archiveBeforeDeadline(deadline time.Time) {
	f.mu.Lock()
	started := f.started
	f.mu.Unlock()
	if started {
		return
	}
	run := &finalizationRun{manifest: f.newManifest()}
	run.manifest.Trigger.TestFailed = f.t.Failed()
	run.manifest.Trigger.TestDeadline = &deadline
	f.archive(run, "before-deadline")
}

// endDeadline disarms the before-deadline archive, or waits for one that
// has started, so that it never runs alongside the finalization.
func (f *Finalization) endDeadline() {
	if f.deadlineTimer == nil || f.deadlineTimer.Stop() {
		return
	}
	<-f.deadlineDone
}

func (f *Finalization) finalize() {
	f.mu.Lock()
	f.started = true
	checks, cleanups, captures := f.checks, f.cleanups, f.captures
	f.mu.Unlock()
	f.endDeadline()
	f.refreshSecrets()
	run := &finalizationRun{manifest: f.newManifest()}
	run.manifest.Trigger.TestFailed = f.t.Failed()
	// Deferred, so that the cleanups and Terminate still run when the
	// archive directory's creation ends this goroutine through t.Fatal.
	defer f.finish(run, cleanups)
	ctx, cancel := context.WithTimeout(context.Background(), f.config.CheckTimeout)
	for _, check := range checks {
		outcome := f.runStep(ctx, check)
		if outcome.Error != "" {
			run.manifest.Trigger.CheckFailed = true
			f.t.Errorf("ceph finalization check %s: %s", check.name, outcome.Error)
		}
		run.manifest.Trigger.CheckReportedFailure = run.manifest.Trigger.CheckReportedFailure || outcome.FailedTest
		run.manifest.Checks = append(run.manifest.Checks, outcome)
	}
	cancel()
	f.settleCaptures(run, captures)
	if f.config.Archive && f.t.Failed() {
		f.archive(run, "before-cleanup")
	}
}

func (f *Finalization) finish(run *finalizationRun, cleanups []finalizationStep) {
	defer f.terminateCluster(run)
	f.refreshSecrets()
	ctx, cancel := context.WithTimeout(context.Background(), f.config.CleanupTimeout)
	defer cancel()
	for i := len(cleanups) - 1; i >= 0; i-- {
		outcome := f.runStep(ctx, cleanups[i])
		if outcome.Error != "" {
			run.manifest.Trigger.CleanupFailed = true
			f.t.Errorf("ceph finalization cleanup %s: %s", cleanups[i].name, outcome.Error)
		}
		run.manifest.Trigger.CleanupReportedFailure = run.manifest.Trigger.CleanupReportedFailure || outcome.FailedTest
		run.manifest.Cleanups = append(run.manifest.Cleanups, outcome)
	}
	if f.config.Archive {
		f.snapshotDebugWindows(&run.manifest, "after-cleanup", true)
	}
	if f.config.Archive && !run.archiveAttempted && f.t.Failed() {
		f.archive(run, "after-cleanup")
	}
}

func (f *Finalization) terminateCluster(run *finalizationRun) {
	ctx, cancel := context.WithTimeout(context.Background(), f.config.CleanupTimeout)
	defer cancel()
	failedBefore := f.t.Failed()
	outcome := f.runStep(ctx, finalizationStep{name: "terminate", run: f.terminate})
	run.manifest.Termination = &outcome
	if outcome.Error != "" {
		f.t.Errorf("ceph finalization: terminate the cluster: %s", outcome.Error)
	}
	if f.config.Archive && !run.archiveAttempted && !failedBefore && (outcome.Error != "" || outcome.FailedTest) {
		f.archiveTermination(run)
		return
	}
	if run.directory == "" {
		return
	}
	// The late outcomes complete the manifest that the archive wrote while
	// the cluster still ran; the snapshot itself is not taken again.
	run.manifest.Final = true
	if err := f.writeManifest(run); err != nil {
		f.t.Logf("ceph failure archive: rewrite the manifest with the cleanup outcomes: %v", err)
	}
}

// runStep runs one check, cleanup or Terminate on its own goroutine and
// records its outcome. A panic, and a t.FailNow, t.Fatal, t.SkipNow or
// runtime.Goexit that ends the step's goroutine instead of returning, become
// the step's error, so that neither can skip the later phases. A step that
// turns a passing test into a failed one through the test is recorded as
// such, apart from its error; a test that had already failed cannot
// attribute a later report to the step.
func (f *Finalization) runStep(ctx context.Context, step finalizationStep) (outcome finalizationOutcome) {
	outcome = finalizationOutcome{Name: boundedName(f.redactor()(step.name)), StartedAt: f.now()}
	failedBefore := f.t.Failed()
	var err error
	done := make(chan struct{})
	go func() {
		returned := false
		defer close(done)
		defer func() {
			if recovered := recover(); recovered != nil {
				err = fmt.Errorf("panic: %v", recovered)
			} else if !returned {
				err = errors.New("ended its goroutine without returning (t.FailNow, t.Fatal, t.SkipNow or runtime.Goexit)")
			}
		}()
		err = step.run(ctx)
		returned = true
	}()
	<-done
	err = errors.Join(err, ctx.Err())
	outcome.FinishedAt = f.now()
	if err != nil {
		outcome.Error, outcome.ErrorTruncated = evidence.ErrorText(err, f.redactor(), 64<<10)
	}
	outcome.FailedTest = !failedBefore && f.t.Failed()
	return outcome
}
