package finalize

import (
	"encoding/json"
	"errors"
	"path/filepath"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidence"
)

const terminationManifestLimit = 1 << 20

func archiveCollectors(kernel bool) []finalizationCollector {
	collectors := []finalizationCollector{{Name: "diagnostics", File: "diagnostics.json"}, {Name: "crash-metadata", File: "crash-metadata.json"}}
	if kernel {
		collectors = append(collectors, finalizationCollector{Name: "kernel-clients", File: "kernel-clients.json"})
	}
	return collectors
}

// archiveTermination uses only local outcomes. In particular even refreshing
// redaction secrets would require another cluster inventory after Terminate.
func (f *Finalization) archiveTermination(run *finalizationRun) {
	run.archiveAttempted = true
	m := &run.manifest
	m.Phase, m.Final, m.Trigger.TerminationFailed = "after-termination", true, true
	m.Archive.StartedAt = f.now()
	directory, retained, err := f.archiveDirectory(run)
	if err != nil {
		f.t.Logf("ceph failure archive (after-termination): no directory, nothing was written")
		return
	}
	m.Archive.ID, m.Archive.Retained = filepath.Base(directory), retained
	m.Archive.Error = "termination failed first; no snapshot was taken"
	m.Collectors = archiveCollectors(len(f.kernelClients) > 0)
	for i := range m.Collectors {
		m.Collectors[i].Error = "not attempted after termination"
	}
	m.Notes = []string{
		"Resource cleanup state is unknown. A termination error does not establish a leak.",
		"No reports, verification logs or capture files were collected for this manifest.",
	}
	// Receipts can carry large transition histories. Count the registrations
	// without encoding or reading the handles again.
	m.DebugWindowsOmitted += len(m.DebugWindows)
	m.DebugWindows = []finalizationDebugWindow{}
	redact := f.redactor()
	e, images := &m.Execution, &m.Images
	for _, field := range []*string{&m.Test, &m.Cluster, &m.Scenario, &e.Repository, &e.WorkflowSHA, &e.Workflow, &e.Job, &e.RunID, &e.RunAttempt,
		&images.Essential, &images.Client, &images.CephFS, &images.RBDAux, &images.RGW, &images.MGR, &images.All} {
		var clipped bool
		*field, clipped = evidence.BoundText(redact(*field), 512)
		if clipped {
			m.FieldsTruncated++
		}
	}
	m.Archive.FinishedAt = f.now()
	data, err := encodeTerminationManifest(*m)
	if err != nil || f.publishManifest(directory, data) != nil {
		// Storage errors may contain a host path or credentials.
		f.t.Logf("ceph failure archive (after-termination): could not publish manifest.json")
		return
	}
	f.t.Logf("ceph failure archive (after-termination): manifest.json only, retained=%t", retained)
}

// Reserve the cause, provenance and largest omission counters first. Charge
// only bounded entries, never marshal the unbounded history to measure it.
func encodeTerminationManifest(m finalizationManifest) ([]byte, error) {
	checks, captures, cleanups := m.Checks, m.Captures, m.Cleanups
	m.Checks, m.Captures, m.Cleanups = []finalizationOutcome{}, nil, []finalizationOutcome{}
	m.ChecksOmitted, m.CapturesOmitted, m.CleanupsOmitted = len(checks), len(captures), len(cleanups)
	base, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return nil, err
	}
	// Allow for the newline and the optional captures array header.
	remaining := terminationManifestLimit - len(base) - 32
	m.Checks, m.ChecksOmitted = terminationPrefix(checks, &remaining)
	m.Captures, m.CapturesOmitted = terminationPrefix(captures, &remaining)
	m.Cleanups, m.CleanupsOmitted = terminationPrefix(cleanups, &remaining)
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return nil, err
	}
	if len(data)+1 > terminationManifestLimit {
		return nil, errors.New("termination manifest exceeds size limit")
	}
	return append(data, '\n'), nil
}

func terminationPrefix[T any](steps []T, remaining *int) ([]T, int) {
	for i, step := range steps {
		data, err := json.MarshalIndent(step, "    ", "  ")
		// Leading whitespace, separator and closing indentation.
		if err != nil || len(data)+8 > *remaining {
			return steps[:i], len(steps) - i
		}
		*remaining -= len(data) + 8
	}
	return steps, 0
}
