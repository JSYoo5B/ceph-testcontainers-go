package integration_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/capture"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/finalize"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/dockerbridge"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/testcontainers/testcontainers-go"
)

// The archive of a failed test holds the report of a packet capture, and its
// packets only with the consent of the caller. The container that was captured
// belongs to the caller and keeps running.
func TestCaptureFailureArchive(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	for _, raw := range []bool{false, true} {
		t.Run(fmt.Sprintf("raw_%t", raw), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 7*time.Minute)
			defer cancel()
			f := newCaptureArchive(t, ctx)
			f.failWorkload(t, ctx, raw)
			f.requireCapture(t, ctx)
			f.requireDiagnostics(t)
			f.requirePackets(t, raw)
			f.requireTargetUntouched(t, ctx)
		})
	}
}

// controlledFailureTB records an intentional workload failure without failing
// the test itself. Real capture, archive and cleanup run unchanged.
type controlledFailureTB struct {
	testing.TB
	failed   bool
	errors   []string
	cleanups []func()
}

func (tb *controlledFailureTB) Failed() bool { return tb.failed }

func (tb *controlledFailureTB) Errorf(format string, args ...any) {
	tb.failed = true
	tb.errors = append(tb.errors, fmt.Sprintf(format, args...))
}

func (tb *controlledFailureTB) Cleanup(fn func()) { tb.cleanups = append(tb.cleanups, fn) }

func (tb *controlledFailureTB) finish() {
	for i := len(tb.cleanups) - 1; i >= 0; i-- {
		tb.cleanups[i]()
	}
	tb.cleanups = nil
}

// captureArchive is an HTTP server and a client on one network, a cluster whose
// termination archives a failure, and what the failure left.
type captureArchive struct {
	bridge         string
	target, client testcontainers.Container
	address        string
	startedAt      string
	tb             *controlledFailureTB
	finalization   *finalize.Finalization
	root           string
	// output is the capture file of the caller, and packets its content.
	output  string
	session *capture.Session
	packets []byte
	// manifest is the one in directory, and raw its bytes.
	directory string
	manifest  captureArchiveManifest
	raw       []byte
}

type captureArchiveManifest struct {
	Final   bool `json:"final"`
	Trigger struct {
		TestFailed bool `json:"test_failed"`
	} `json:"trigger"`
	Phase   string `json:"phase"`
	Archive struct {
		Retained, Complete bool
		Error              string
	} `json:"archive"`
	Collectors []struct {
		Name               string
		Reported, Complete bool
		Error              string
	} `json:"collectors"`
	Files        []struct{ Name, Error string } `json:"files"`
	CaptureFiles []struct {
		Copied bool
		Bytes  int64
		SHA256 string
		Error  string
	} `json:"capture_files"`
	Captures []struct {
		Reported bool
		Error    string
	} `json:"captures"`
}

func newCaptureArchive(t *testing.T, ctx context.Context) *captureArchive {
	t.Helper()
	bridge, err := dockerbridge.New(ctx)
	if bridge != nil {
		t.Cleanup(func() {
			cleanup, done := context.WithTimeout(context.Background(), time.Minute)
			defer done()
			if err := bridge.Remove(cleanup); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	f := &captureArchive{bridge: bridge.Name}
	f.target = f.busybox(t, ctx, "mkdir -p /www && echo archive-payload > /www/index.html && httpd -p 7000 -h /www && exec sleep infinity")
	f.client = f.busybox(t, ctx, "exec sleep infinity")
	inspected, err := f.target.Inspect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	endpoint := inspected.NetworkSettings.Networks[bridge.Name]
	if endpoint == nil {
		t.Fatal("no capture endpoint")
	}
	f.address, f.startedAt = endpoint.IPAddress.String(), inspected.State.StartedAt

	image, options := harness.NativeIntegrationImages(t)
	cluster, err := ceph.Run(ctx, image, append(options, ceph.WithOSDStorage(ceph.OSDStorage{}.WithStartupBenchmark(ceph.OSDBenchmarkSkip)),
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1).WithPoolDefaults(1, 1)))...)
	if cluster != nil {
		t.Cleanup(func() {
			cleanup, done := context.WithTimeout(context.Background(), 3*time.Minute)
			defer done()
			if err := cluster.Terminate(cleanup); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	f.root, f.tb = filepath.Join(t.ArtifactDir(), "failure-archives"), &controlledFailureTB{TB: t}
	f.finalization, err = finalize.TerminateOnCleanup(f.tb, cluster, finalize.Config{
		Archive: true, ArchiveDirectory: f.root, Scenario: "capture-raw-copy",
		// The mgrmap of a release can exceed the default limit of 64 KiB.
		Diagnostics: diagnostics.Config{MaxOutputBytes: 1 << 20},
	})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *captureArchive) busybox(t *testing.T, ctx context.Context, script string) testcontainers.Container {
	t.Helper()
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{Image: harness.BusyboxImage, Networks: []string{f.bridge}, Cmd: []string{"sh", "-c", script}}, Started: true})
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// failWorkload captures one HTTP request, fails and runs the cleanup that
// writes the archive.
func (f *captureArchive) failWorkload(t *testing.T, ctx context.Context, raw bool) {
	t.Helper()
	f.output = filepath.Join(t.TempDir(), "traffic.pcap")
	session, err := capture.Start(ctx, f.target, capture.Request{HelperImage: harness.CaptureImage(t), Network: f.bridge, Interface: "eth0", Filter: "tcp port 7000", SnapLen: 512, MaxPackets: 128, Output: f.output})
	if session != nil {
		t.Cleanup(func() {
			cleanup, done := context.WithTimeout(context.Background(), 3*time.Minute)
			defer done()
			_, _ = session.Stop(cleanup)
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	f.session = session
	if raw {
		f.finalization.CaptureWithFile("traffic", session, 1<<20)
	} else {
		f.finalization.Capture("traffic", session)
	}
	code, body, err := f.client.Exec(ctx, []string{"wget", "-qO-", "http://" + f.address + ":7000/"})
	if err != nil {
		t.Fatal(err)
	}
	response, err := io.ReadAll(body)
	if err != nil || code != 0 || !bytes.Contains(response, []byte("archive-payload")) {
		t.Fatalf("workload %d %q %v", code, response, err)
	}
	const failure = "controlled original workload failure"
	f.tb.Errorf(failure)
	f.tb.finish()
	if len(f.tb.errors) != 1 || f.tb.errors[0] != failure {
		t.Fatalf("the cleanup reported %v, want only the failure of the workload", f.tb.errors)
	}
}

// requireCapture requires a complete capture, and an archive with its report.
func (f *captureArchive) requireCapture(t *testing.T, ctx context.Context) {
	t.Helper()
	report, err := f.session.Stop(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Retrieved || !report.HelperRemoved || report.Target != capture.TargetUnchanged || report.File.Status != capture.FileValid || report.File.Packets == 0 {
		t.Fatalf("capture report %+v", report)
	}
	if f.packets, err = os.ReadFile(f.output); err != nil {
		t.Fatal(err)
	}
	if report.RetrievedSHA256 != f.digest() || report.RetrievedBytes != int64(len(f.packets)) {
		t.Fatal("retrieved identity mismatch")
	}
	manifests, err := filepath.Glob(filepath.Join(f.root, "*", "ceph-*", "manifest.json"))
	if err != nil || len(manifests) != 1 {
		t.Fatalf("archive discovery %v %v", manifests, err)
	}
	f.directory = filepath.Dir(manifests[0])
	if f.raw, err = os.ReadFile(manifests[0]); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(f.raw, &f.manifest); err != nil {
		t.Fatal(err)
	}
	m := f.manifest
	if !m.Final || !m.Trigger.TestFailed || !m.Archive.Retained || m.Archive.Error != "" || m.Phase != "before-cleanup" || len(m.Captures) != 1 || !m.Captures[0].Reported || m.Captures[0].Error != "" {
		t.Fatalf("manifest %s", f.raw)
	}
	for _, file := range m.Files {
		if file.Error != "" {
			t.Fatalf("archive write failed %s", file.Name)
		}
	}
}

func (f *captureArchive) digest() string { return fmt.Sprintf("%x", sha256.Sum256(f.packets)) }

// requireDiagnostics requires that the verdict of the archive is that of its
// collectors. A log that exceeds the limit leaves the diagnostics incomplete,
// which has nothing to do with the capture. Nothing else may.
func (f *captureArchive) requireDiagnostics(t *testing.T) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(f.directory, "diagnostics.json"))
	if err != nil {
		t.Fatal(err)
	}
	var found struct {
		Complete  bool
		Artifacts []struct {
			Kind, Name, Data string
			Truncated        bool
			Error            string
		}
	}
	if err := json.Unmarshal(data, &found); err != nil {
		t.Fatal(err)
	}
	mgrmap, truncated := false, false
	for _, artifact := range found.Artifacts {
		if artifact.Error != "" || artifact.Truncated && artifact.Kind != "container-logs" {
			t.Fatalf("diagnostic %s/%s: truncated=%t error=%q", artifact.Kind, artifact.Name, artifact.Truncated, artifact.Error)
		}
		mgrmap = mgrmap || artifact.Kind == "ceph" && artifact.Name == "mgrmap" && artifact.Data != ""
		truncated = truncated || artifact.Truncated
	}
	if !mgrmap {
		t.Fatal("missing or empty mgrmap in the archive")
	}
	if found.Complete == truncated {
		t.Fatal("unexplained diagnostic completeness")
	}
	want := map[string]bool{"diagnostics": found.Complete, "crash-metadata": true}
	if len(f.manifest.Collectors) != len(want) {
		t.Fatalf("collectors %+v", f.manifest.Collectors)
	}
	for _, collector := range f.manifest.Collectors {
		complete, known := want[collector.Name]
		delete(want, collector.Name)
		if !known || !collector.Reported || collector.Error != "" || collector.Complete != complete {
			t.Fatalf("collector outcome %+v", collector)
		}
	}
	if f.manifest.Archive.Complete != found.Complete {
		t.Fatal("aggregate archive completeness contradicts its collectors")
	}
}

// requirePackets requires the packets in the archive with consent, and neither
// them nor the path of the caller's file without it.
func (f *captureArchive) requirePackets(t *testing.T, raw bool) {
	t.Helper()
	kept, err := os.ReadFile(filepath.Join(f.directory, "capture-1-traffic.pcap"))
	files := f.manifest.CaptureFiles
	if raw {
		if err != nil || !bytes.Equal(kept, f.packets) || len(files) != 1 || !files[0].Copied || files[0].SHA256 != f.digest() || files[0].Bytes != int64(len(f.packets)) {
			t.Fatalf("raw identity %v %+v", err, files)
		}
	} else if !os.IsNotExist(err) || len(files) != 0 {
		t.Fatal("raw bytes included without consent")
	}
	metadata, err := os.ReadFile(filepath.Join(f.directory, "capture-1-traffic.json"))
	if err != nil {
		t.Fatal(err)
	}
	if directory := []byte(filepath.Dir(f.output)); bytes.Contains(metadata, directory) || bytes.Contains(f.raw, directory) {
		t.Fatal("source host path leaked")
	}
}

func (f *captureArchive) requireTargetUntouched(t *testing.T, ctx context.Context) {
	t.Helper()
	after, err := f.target.Inspect(ctx)
	if err != nil || after.State == nil || !after.State.Running || after.State.StartedAt != f.startedAt {
		t.Fatal("caller target changed", err)
	}
}
