package finalize

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics"
)

// archive gives preparation, both collectors and the snapshot writes one
// cooperative budget: it prepares the directory, collects, publishes what
// the collectors and the earlier phases left, then the manifest.
func (f *Finalization) archive(run *finalizationRun, phase string) {
	run.archiveAttempted = true
	ctx, cancel := context.WithTimeout(context.Background(), f.config.ArchiveTimeout)
	defer cancel()
	m := &run.manifest
	m.Archive.StartedAt = f.now()
	f.refreshSecretsWithin(ctx)
	m.Phase = phase
	f.snapshotDebugWindows(m, phase, false)
	m.Archive.Timeout = f.config.ArchiveTimeout.String()
	directory, retained, err := f.archiveDirectory(run)
	m.Archive.Retained = retained
	if err != nil {
		m.Archive.Error = f.redact(err.Error())
		f.t.Logf("ceph failure archive: no directory, nothing was written: %v", err)
		return
	}
	run.directory = directory
	m.Archive.ID = filepath.Base(directory)
	collectors := f.archiveCollectors()
	collected := f.collectArchive(ctx, m, collectors)
	f.publishArchive(ctx, directory, m, collectors, collected)
	manifestErr := f.concludeArchive(ctx, run)
	where := directory
	if !retained {
		where += " (a temporary directory that is removed after the test; run go test with -artifacts to keep it)"
	}
	f.t.Logf("ceph failure archive (%s) in %s: %s", phase, where, archiveSummary(m, manifestErr))
}

// archiveCollector is one collector of the archive: its name in the
// manifest, the file of its report and its function.
type archiveCollector struct {
	name, file string
	// collect fills the receipt and returns what the collector reported.
	collect func(ctx context.Context, receipt *finalizationCollector) collectedReport
}

// collectedReport is what a collector handed over to publication.
type collectedReport struct {
	// report may be partial; it is nil when the collector returned none.
	report any
	// closed means that the collector found the cluster closed.
	closed bool
}

// archiveCollectors lists the collectors in the order of the manifest. The
// kernel client collector is listed only when a target was registered.
func (f *Finalization) archiveCollectors() []archiveCollector {
	f.mu.Lock()
	kernelClients := slices.Clone(f.kernelClients)
	f.mu.Unlock()
	collectors := []archiveCollector{
		{name: "diagnostics", file: "diagnostics.json", collect: func(ctx context.Context, receipt *finalizationCollector) collectedReport {
			report := runCollector(ctx, f, receipt, func() (*diagnostics.Report, error) {
				return f.collectDiagnostics(ctx, f.config.Diagnostics)
			}, func(report *diagnostics.Report) bool { return report.Complete })
			if report == nil {
				return collectedReport{}
			}
			return collectedReport{report: report, closed: report.Closed}
		}},
		{name: "crash-metadata", file: "crash-metadata.json", collect: func(ctx context.Context, receipt *finalizationCollector) collectedReport {
			report := runCollector(ctx, f, receipt, func() (*diagnostics.CrashMetadataReport, error) {
				return f.collectCrash(ctx, f.config.CrashMetadata)
			}, func(report *diagnostics.CrashMetadataReport) bool { return report.Complete })
			if report == nil {
				return collectedReport{}
			}
			receipt.CrashOutcomes = map[diagnostics.CrashOutcome]int{}
			for _, container := range report.Containers {
				receipt.CrashOutcomes[container.Outcome]++
			}
			return collectedReport{report: report, closed: report.Closed}
		}},
	}
	if len(kernelClients) > 0 {
		collectors = append(collectors, archiveCollector{name: "kernel-clients", file: "kernel-clients.json", collect: func(ctx context.Context, receipt *finalizationCollector) collectedReport {
			report := runCollector(ctx, f, receipt, func() (*diagnostics.KernelClientReport, error) {
				return f.collectKernelClients(ctx, kernelClients, f.config.KernelClients)
			}, func(report *diagnostics.KernelClientReport) bool { return report.Complete })
			if report == nil {
				return collectedReport{}
			}
			return collectedReport{report: report}
		}})
	}
	return collectors
}

// collectorReceipts returns the empty receipt of each collector, in order.
func collectorReceipts(collectors []archiveCollector) []finalizationCollector {
	receipts := make([]finalizationCollector, len(collectors))
	for i, collector := range collectors {
		receipts[i] = finalizationCollector{Name: collector.name, File: collector.file}
	}
	return receipts
}

// collectArchive runs the collectors concurrently within ctx, records their
// receipts in m.Collectors and returns what each of them reported, in the
// same order.
func (f *Finalization) collectArchive(ctx context.Context, m *finalizationManifest, collectors []archiveCollector) []collectedReport {
	m.Collectors = collectorReceipts(collectors)
	collected := make([]collectedReport, len(collectors))
	var running sync.WaitGroup
	for i, collector := range collectors {
		running.Go(func() { collected[i] = collector.collect(ctx, &m.Collectors[i]) })
	}
	running.Wait()
	return collected
}

// runCollector is the receipt policy of one collector: it records the start,
// recovers a panic, joins the expiry of ctx to the collector's error, records
// the end and whether a report, complete or not, came back. It returns that
// report, which may be partial.
func runCollector[R any](ctx context.Context, f *Finalization, receipt *finalizationCollector, collect func() (*R, error), complete func(*R) bool) *R {
	receipt.StartedAt = new(f.now())
	report, err := collectSafely(collect)
	err = errors.Join(err, ctx.Err())
	receipt.FinishedAt = new(f.now())
	receipt.record(report != nil, report != nil && complete(report), err, f.redact)
	return report
}

func collectSafely[R any](collect func() (*R, error)) (report *R, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			err = errors.Join(err, fmt.Errorf("panic: %v", recovered))
		}
	}()
	return collect()
}

// publishArchive writes the collected reports, the verification reports
// and kept log lines, and the capture reports and files into directory,
// recording each file in m. It never runs a collector again.
func (f *Finalization) publishArchive(ctx context.Context, directory string, m *finalizationManifest, collectors []archiveCollector, collected []collectedReport) {
	m.Archive.ClusterClosed = new(bool)
	for i, collector := range collectors {
		if collected[i].report == nil {
			continue
		}
		*m.Archive.ClusterClosed = *m.Archive.ClusterClosed || collected[i].closed
		m.Files = append(m.Files, f.writeReport(directory, collector.file, collected[i].report))
	}
	for i, report := range f.archiveVerifications(m.Phase) {
		m.Files = append(m.Files, f.writeReport(directory, fmt.Sprintf("verification-%d-%s.json", i+1, artifactName(report.Name)), report))
		if report.archiveLogs {
			m.Files = append(m.Files, f.writeLogLines(directory, fmt.Sprintf("verification-%d-%s-logs.jsonl", i+1, artifactName(report.Name)), report.logLines))
		}
	}
	f.mu.Lock()
	captureReports := slices.Clone(f.captureReports)
	f.mu.Unlock()
	for _, report := range captureReports {
		if !report.reported {
			// A file capture without a report keeps only its pcap.
			continue
		}
		m.Files = append(m.Files, f.writeReport(directory, captureReportFile(report.sequence, report.name), report.report))
	}
	f.archiveCaptureFiles(ctx, directory, captureReports, captureArchiveBytes, m)
}

// concludeArchive reduces the receipts, the file writes and the budget to
// the archive's completeness and writes the manifest. A manifest write that
// ends after the budget is kept, then rewritten as incomplete.
func (f *Finalization) concludeArchive(ctx context.Context, run *finalizationRun) error {
	m := &run.manifest
	m.Archive.FinishedAt = f.now()
	m.Archive.Complete = true
	for _, collector := range m.Collectors {
		m.Archive.Complete = m.Archive.Complete && collector.Complete && collector.Error == ""
	}
	for _, file := range m.Files {
		m.Archive.Complete = m.Archive.Complete && file.Error == ""
	}
	if err := ctx.Err(); err != nil {
		m.Archive.Complete = false
		m.Archive.Error = f.redact(err.Error())
	}
	manifestErr := f.writeManifest(run)
	// A local manifest write can finish after the budget too. Preserve it,
	// then publish the incomplete outcome instead of abandoning the writer.
	if err := ctx.Err(); err != nil && m.Archive.Error == "" {
		m.Archive.Complete = false
		m.Archive.Error = f.redact(err.Error())
		m.Archive.FinishedAt = f.now()
		manifestErr = errors.Join(manifestErr, f.writeManifest(run))
	}
	return manifestErr
}

// archiveSummary is the one-line state of each collector and every failed
// write, for the test log.
func archiveSummary(m *finalizationManifest, manifestErr error) string {
	summary := []string{}
	for _, collector := range m.Collectors {
		state := "complete"
		switch {
		case !collector.Reported:
			state = "no report"
		case !collector.Complete:
			state = "incomplete"
		}
		if collector.Error != "" {
			state += ": " + collector.Error
		}
		summary = append(summary, collector.Name+" "+state)
	}
	for _, file := range m.Files {
		if file.Error != "" {
			summary = append(summary, "write "+file.Name+": "+file.Error)
		}
	}
	if manifestErr != nil {
		summary = append(summary, "write manifest.json: "+manifestErr.Error())
	}
	return strings.Join(summary, "; ")
}

func (f *Finalization) writeReport(directory, name string, report any) finalizationFile {
	file := finalizationFile{Name: name}
	data, err := json.MarshalIndent(report, "", "  ")
	if err == nil {
		err = f.writeFile(filepath.Join(directory, name), append(data, '\n'))
	}
	if err != nil {
		file.Error = f.redact(err.Error())
		return file
	}
	file.Bytes = len(data) + 1
	return file
}

// writeLogLines writes the lines that a verification kept, one JSON object
// per line, in the order received.
func (f *Finalization) writeLogLines(directory, name string, lines []verificationLogLine) finalizationFile {
	file := finalizationFile{Name: name}
	written, err := createLogLines(filepath.Join(directory, name), lines)
	if err != nil {
		file.Error = f.redact(err.Error())
		return file
	}
	file.Bytes = written
	return file
}

// createLogLines encodes lines straight into the file at path, so that the
// encoded lines are never in memory together, and returns the file's size.
func createLogLines(path string, lines []verificationLogLine) (written int, err error) {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	return encodeLogLines(file, lines)
}

// encodeLogLines writes lines to w through a small buffer and returns the
// number of bytes encoded.
func encodeLogLines(w io.Writer, lines []verificationLogLine) (int, error) {
	buffered := bufio.NewWriterSize(w, 64<<10)
	counted := &countingWriter{w: buffered}
	encoder := json.NewEncoder(counted)
	encoder.SetEscapeHTML(false)
	for _, line := range lines {
		if err := encoder.Encode(line); err != nil {
			return counted.n, err
		}
	}
	return counted.n, buffered.Flush()
}

type countingWriter struct {
	w io.Writer
	n int
}

func (c *countingWriter) Write(data []byte) (int, error) {
	n, err := c.w.Write(data)
	c.n += n
	return n, err
}

// writeManifest replaces manifest.json through a rename, so that a reader
// sees either the earlier manifest or the complete new one.
func (f *Finalization) writeManifest(run *finalizationRun) error {
	data, err := json.MarshalIndent(run.manifest, "", "  ")
	if err != nil {
		return err
	}
	return f.publishManifest(run.directory, append(data, '\n'))
}

func (f *Finalization) publishManifest(directory string, data []byte) error {
	temporary := filepath.Join(directory, ".manifest.json.tmp")
	err := f.writeFile(temporary, data)
	if err == nil {
		err = os.Rename(temporary, filepath.Join(directory, "manifest.json"))
	}
	if err != nil {
		// Best effort only. Preserve the publication failure for the caller.
		_ = os.Remove(temporary)
	}
	return err
}

// archiveDirectory creates a new directory for this archive: under
// ArchiveDirectory, in a directory named after the test, or in the test's
// artifact directory, which is already unique to this test execution. The
// random execution ID keeps parallel and repeated executions apart.
func (f *Finalization) archiveDirectory(run *finalizationRun) (string, bool, error) {
	parent, retained := f.config.ArchiveDirectory, true
	if parent == "" {
		parent, retained = f.artifactDir()
	} else {
		parent = filepath.Join(parent, artifactName(f.t.Name()))
	}
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return "", retained, err
	}
	cluster := f.cluster
	if len(cluster) > 12 {
		cluster = cluster[:12]
	}
	var err error
	for range 4 {
		directory := filepath.Join(parent, "ceph-"+artifactName(cluster)+"-"+run.manifest.Execution.ID)
		if err = os.Mkdir(directory, 0o755); err == nil {
			return directory, retained, nil
		}
		if !errors.Is(err, os.ErrExist) {
			break
		}
		run.manifest.Execution.ID = f.newID()
	}
	return "", retained, err
}

// artifactName keeps letters, digits, dot, dash and underscore, and shortens
// a long name with a hash of the whole name.
func artifactName(name string) string {
	clean := strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '.' || r == '-' || r == '_' {
			return r
		}
		return '_'
	}, name)
	clean = strings.Trim(clean, ".")
	if clean == "" {
		clean = "unnamed"
	}
	if len(clean) > 96 {
		hash := fnv.New64a()
		_, _ = hash.Write([]byte(name))
		clean = fmt.Sprintf("%s-%016x", clean[:79], hash.Sum64())
	}
	return clean
}
