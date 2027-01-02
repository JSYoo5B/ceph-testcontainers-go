package finalize

import (
	"crypto/rand"
	"encoding/hex"
	"os"
	"runtime"
	"runtime/debug"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidence"
)

func boundedName(name string) string {
	name, _ = evidence.BoundText(strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return '_'
		}
		return r
	}, name), 128)
	return name
}

// finalizationManifest is manifest.json. Missing provenance stays listed in
// Missing instead of being guessed.
type finalizationManifest struct {
	SchemaVersion int                   `json:"schema_version"`
	Test          string                `json:"test"`
	Scenario      string                `json:"scenario,omitempty"`
	Cluster       string                `json:"cluster"`
	Execution     finalizationExecution `json:"execution"`
	// Images are the cluster's role images; a daemon started with DaemonOptions.WithImage
	// is not reflected, the diagnostics archive records each container's image.
	Images       ceph.ImageSet                `json:"images"`
	Missing      []string                     `json:"missing_provenance"`
	Phase        string                       `json:"phase,omitempty"`
	Trigger      finalizationTrigger          `json:"trigger"`
	Checks       []finalizationOutcome        `json:"checks"`
	Captures     []finalizationCaptureOutcome `json:"captures,omitempty"`
	Archive      finalizationArchive          `json:"archive"`
	Collectors   []finalizationCollector      `json:"collectors"`
	Files        []finalizationFile           `json:"files"`
	CaptureFiles []finalizationCaptureFile    `json:"capture_files,omitempty"`
	Cleanups     []finalizationOutcome        `json:"cleanups"`
	// DebugWindows are the registered debug level windows, one per
	// registration, each with an archive-phase and a final receipt copy.
	DebugWindows        []finalizationDebugWindow `json:"debug_windows"`
	FieldsTruncated     int                       `json:"fields_truncated,omitempty"`
	ChecksOmitted       int                       `json:"checks_omitted,omitempty"`
	CapturesOmitted     int                       `json:"captures_omitted,omitempty"`
	CleanupsOmitted     int                       `json:"cleanups_omitted,omitempty"`
	DebugWindowsOmitted int                       `json:"debug_windows_omitted,omitempty"`
	Termination         *finalizationOutcome      `json:"termination,omitempty"`
	// Final means that the cleanups and Terminate have finished and their
	// outcomes are recorded; the reports remain the earlier snapshot.
	Final bool     `json:"final"`
	Notes []string `json:"notes"`
}

type finalizationExecution struct {
	ID         string    `json:"id"`
	StartedAt  time.Time `json:"started_at"`
	GoVersion  string    `json:"go_version"`
	Platform   string    `json:"platform"`
	Revision   string    `json:"revision,omitempty"`
	Modified   *bool     `json:"modified,omitempty"`
	Repository string    `json:"repository,omitempty"`
	// WorkflowSHA is GITHUB_SHA, the revision of the workflow's event. It is
	// not the revision that was checked out and built: a comment-triggered
	// run of a pull request checks out another revision. Only Revision
	// identifies the source.
	WorkflowSHA string `json:"workflow_sha,omitempty"`
	Workflow    string `json:"workflow,omitempty"`
	Job         string `json:"job,omitempty"`
	RunID       string `json:"run_id,omitempty"`
	RunAttempt  string `json:"run_attempt,omitempty"`
}

type finalizationTrigger struct {
	// TestFailed is the test's state before the checks ran, or when a
	// before-deadline archive started.
	TestFailed bool `json:"test_failed"`
	// TestDeadline is the test binary's deadline that a before-deadline
	// archive preceded; the test was still running when it started.
	TestDeadline *time.Time `json:"test_deadline,omitempty"`
	// CheckFailed and CleanupFailed mean that a step returned an error,
	// panicked or ended its goroutine.
	CheckFailed   bool `json:"check_failed"`
	CleanupFailed bool `json:"cleanup_failed"`
	// CheckReportedFailure and CleanupReportedFailure mean that a step
	// turned the passing test into a failed one through the test itself.
	CheckReportedFailure bool `json:"check_reported_failure"`
	// CaptureFailed means that a capture's settlement returned an error,
	// panicked or ended its goroutine.
	CaptureFailed          bool `json:"capture_failed,omitempty"`
	CleanupReportedFailure bool `json:"cleanup_reported_failure"`
	// TerminationFailed identifies only a first failure during Terminate.
	TerminationFailed bool `json:"termination_failed,omitempty"`
}

type finalizationOutcome struct {
	Name           string    `json:"name"`
	StartedAt      time.Time `json:"started_at"`
	FinishedAt     time.Time `json:"finished_at"`
	Error          string    `json:"error,omitempty"`
	ErrorTruncated bool      `json:"error_truncated,omitempty"`
	// FailedTest means that the test was passing before the step and had
	// failed after it.
	FailedTest bool `json:"failed_test"`
}

type finalizationArchive struct {
	// ID is the archive directory's name; the manifest records no host path.
	ID            string    `json:"id,omitempty"`
	Retained      bool      `json:"retained"`
	Timeout       string    `json:"timeout,omitempty"`
	StartedAt     time.Time `json:"started_at"`
	FinishedAt    time.Time `json:"finished_at"`
	ClusterClosed *bool     `json:"cluster_closed"`
	Complete      bool      `json:"complete"`
	Error         string    `json:"error,omitempty"`
}

type finalizationCollector struct {
	Name          string                           `json:"name"`
	File          string                           `json:"file"`
	StartedAt     *time.Time                       `json:"started_at"`
	FinishedAt    *time.Time                       `json:"finished_at"`
	Reported      bool                             `json:"reported"`
	Complete      bool                             `json:"complete"`
	Error         string                           `json:"error,omitempty"`
	CrashOutcomes map[diagnostics.CrashOutcome]int `json:"crash_outcomes,omitempty"`
}

func (c *finalizationCollector) record(reported, complete bool, err error, redact func(string) string) {
	c.Reported, c.Complete = reported, complete
	if err != nil {
		c.Error = redact(err.Error())
	}
}

type finalizationFile struct {
	Name  string `json:"name"`
	Bytes int    `json:"bytes"`
	Error string `json:"error,omitempty"`
}

var finalizationNotes = []string{
	"The reports are a snapshot taken during finalization: observations are not atomic and log tails are not continuous history.",
	"No crash records is not proof that a daemon never crashed; a removed container takes its records along.",
	"Cleanup and termination outcomes were recorded after the snapshot; nothing was collected after termination.",
	"Nothing is archived after a forced process exit or a lost runner.",
}

func (f *Finalization) newManifest() finalizationManifest {
	m := finalizationManifest{SchemaVersion: 1, Test: f.t.Name(), Scenario: f.config.Scenario, Cluster: f.cluster,
		Images: f.images, Checks: []finalizationOutcome{}, Collectors: []finalizationCollector{},
		Files: []finalizationFile{}, Cleanups: []finalizationOutcome{}, DebugWindows: []finalizationDebugWindow{}, Missing: []string{},
		Notes: finalizationNotes}
	m.Execution = finalizationExecution{ID: f.newID(), StartedAt: f.now(), GoVersion: runtime.Version(),
		Platform: runtime.GOOS + "/" + runtime.GOARCH}
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			switch setting.Key {
			case "vcs.revision":
				m.Execution.Revision = setting.Value
			case "vcs.modified":
				modified := setting.Value == "true"
				m.Execution.Modified = &modified
			}
		}
	}
	// Only these public identifiers of a GitHub Actions run are read; no
	// other environment variable is.
	for name, field := range map[string]*string{"GITHUB_REPOSITORY": &m.Execution.Repository, "GITHUB_SHA": &m.Execution.WorkflowSHA,
		"GITHUB_WORKFLOW": &m.Execution.Workflow, "GITHUB_JOB": &m.Execution.Job, "GITHUB_RUN_ID": &m.Execution.RunID,
		"GITHUB_RUN_ATTEMPT": &m.Execution.RunAttempt} {
		*field = boundedName(os.Getenv(name))
	}
	// The workflow's revision does not stand in for the source revision.
	if m.Execution.Revision == "" {
		m.Missing = append(m.Missing, "source revision")
	}
	if m.Execution.RunID == "" {
		m.Missing = append(m.Missing, "CI run identity")
	}
	if m.Scenario == "" {
		m.Missing = append(m.Missing, "scenario")
	}
	// Image IDs are in the diagnostics' container-inspect artifacts; the
	// bug compatibility selection is a build property that the library
	// does not see.
	m.Missing = append(m.Missing, "bug compatibility selection")
	return m
}

func newExecutionID() string {
	var id [8]byte
	_, _ = rand.Read(id[:])
	return hex.EncodeToString(id[:])
}
