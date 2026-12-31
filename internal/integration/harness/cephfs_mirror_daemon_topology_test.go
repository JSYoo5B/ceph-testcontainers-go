package harness

import (
	"context"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

func TestDaemonSnapshotEvidenceKeepsCompletedPathsAcrossTimeouts(t *testing.T) {
	var evidence daemonSnapshotEvidence
	first := supervised.Report{ExitCode: 1, Stdout: []byte("/daemon-a matched\n/daemon-b byte mismatch\n/daemon-c missing snapshot\n/daemon-d matched\n")}
	stalled := supervised.Report{TimedOut: true, Stdout: []byte("/daemon-a matched\n/daemon-b reading\n")}
	if evidence.observe(first, nil) || evidence.observe(stalled, nil) || evidence.observe(supervised.Report{}, context.DeadlineExceeded) {
		t.Fatal("failed or interrupted probe proved delivery")
	}
	if evidence.completed["/daemon-a"] != "attempt 2: matched" || evidence.completed["/daemon-b"] != "attempt 1: byte mismatch" ||
		evidence.completed["/daemon-c"] != "attempt 1: missing snapshot" || !strings.Contains(evidence.lastProbe, "/daemon-b reading") ||
		evidence.lastError != context.DeadlineExceeded {
		t.Fatalf("lost probe history: %+v", evidence)
	}
}

func TestDaemonSnapshotEvidenceNeedsAllFourMatchesTogether(t *testing.T) {
	var evidence daemonSnapshotEvidence
	left := "/daemon-a matched\n/daemon-b matched\n"
	right := "/daemon-c matched\n/daemon-d matched\n"
	for _, report := range []supervised.Report{
		{Stdout: []byte(left)}, {Stdout: []byte(right)},
		{Stdout: []byte("/daemon-a byte mismatch\n" + left + right)},
		{Stdout: []byte(left + right), TimedOut: true},
		{Stdout: []byte(left + right), StdoutTruncated: true},
		{Stdout: []byte(left + right), ExitCode: 1},
	} {
		if evidence.observe(report, nil) {
			t.Fatalf("accepted incomplete probe: %+v", report)
		}
	}
	if !evidence.observe(supervised.Report{Stdout: []byte(left + right)}, nil) {
		t.Fatal("rejected a complete verification")
	}
}
