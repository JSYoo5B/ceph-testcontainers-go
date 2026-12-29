package expect_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/capture"
	"github.com/JSYoo5B/ceph-testcontainers-go/capture/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func sample() capture.Report {
	digest := strings.Repeat("a", 64)
	return capture.Report{
		SchemaVersion: 1, ContainerID: "target", Network: "bridge-a", Interface: "eth0", MACAddress: "mac",
		SandboxID: "sandbox", TargetStartedAt: "first", Namespace: "inode",
		ReadyAt: time.Unix(1, 0), StopRequestedAt: time.Unix(2, 0),
		End: capture.EndStopped, Target: capture.TargetUnchanged,
		Retrieved: true, RetrievedBytes: 100, RetrievedSHA256: digest,
		File: capture.FileReport{Status: capture.FileValid, Complete: true, BytesRead: 100, SHA256: digest, Packets: 1},
	}
}

func evaluate(t *testing.T, s expect.Segment, r capture.Report, fields ...string) expect.Evaluation {
	t.Helper()
	got, err := s.Evaluate(r)
	if err != nil || got.Matched != (len(fields) == 0) || len(got.Mismatches) != len(fields) {
		t.Fatalf("got %v, %v, want mismatches on %v", got, err, fields)
	}
	for i, field := range fields {
		if got.Mismatches[i].Field != field {
			t.Fatalf("got %v, want mismatches on %v", got, fields)
		}
	}
	return got
}

func TestPinnedSegment(t *testing.T) {
	s := expect.Segment{AtReady: expect.Endpoint{
		ContainerID: "target", Network: "bridge-a", Interface: "eth0", MACAddress: "mac",
		SandboxID: "sandbox", TargetStartedAt: "first", Namespace: "inode",
	}}
	r := sample()
	evaluate(t, s, r)
	r.Target = capture.TargetChanged
	evaluate(t, s, r)
	s.Unchanged = true
	evaluate(t, s, r, "Target")
	r.Target = capture.TargetUnchanged
	r.TargetStartedAt = "second"
	evaluate(t, s, r, "TargetStartedAt")
	r.SandboxID = "other"
	evaluate(t, s, r, "SandboxID", "TargetStartedAt")
	r.ContainerID, r.Network, r.Interface, r.MACAddress, r.Namespace = "other", "other", "other", "other", ""
	got := evaluate(t, s, r, "ContainerID", "Network", "Interface", "MACAddress", "SandboxID", "TargetStartedAt", "Namespace")
	if got.Mismatches[6].Reason != expect.Unavailable {
		t.Fatalf("missing optional namespace when pinned: %v", got)
	}
	r = sample()
	r.StopRequestedAt = r.ReadyAt.Add(-time.Second)
	evaluate(t, s, r, "StopRequestedAt")
	r.StopRequestedAt = time.Time{}
	r.End, r.Target = capture.EndFailed, capture.TargetUnknown
	evaluate(t, s, r, "StopRequestedAt", "Target")
	r.ReadyAt = time.Time{}
	evaluate(t, expect.Segment{Ready: true}, r, "ReadyAt", "StopRequestedAt")
}

func TestSegmentEnd(t *testing.T) {
	for _, end := range []capture.EndReason{capture.EndPacketLimit, capture.EndPremature, capture.EndKilled, capture.EndFailed, capture.EndUnknown} {
		r := sample()
		r.End = end
		got := evaluate(t, expect.Segment{UntilStop: true, MinPackets: 1}, r, "End")
		m := got.Mismatches[0]
		if m.Observed != string(end) || (m.Reason == expect.Unavailable) != (end == capture.EndUnknown) {
			t.Errorf("end %s: %v", end, got)
		}
	}
}

func TestSegmentDelivery(t *testing.T) {
	whole := expect.Segment{WholeFile: true}
	r := sample()
	evaluate(t, whole, r)
	r.Retrieved, r.RetrievedSHA256 = false, "" // output close failed
	evaluate(t, expect.Segment{ValidFile: true}, r)
	evaluate(t, whole, r, "Retrieved")
	r = sample()
	r.File = capture.FileReport{} // validation I/O error
	evaluate(t, expect.Segment{Retrieved: true}, r)
	evaluate(t, expect.Segment{MinPackets: 1}, r, "File.Status", "File.Complete")
	r.Retrieved, r.RetrievedSHA256 = false, "" // copy failed after writing data
	evaluate(t, whole, r, "Retrieved", "File.Complete")
	r = sample()
	r.File.BytesRead--
	r.File.SHA256 = strings.Repeat("b", 64)
	got := evaluate(t, whole, r, "File.BytesRead", "File.SHA256")
	for _, m := range got.Mismatches {
		if m.Reason != expect.Inconsistent {
			t.Fatalf("expected disagreement: %v", got)
		}
	}
	r = sample()
	r.File.SHA256, r.RetrievedSHA256 = "", ""
	got = evaluate(t, whole, r, "File.SHA256")
	if got.Mismatches[0].Reason != expect.Unavailable {
		t.Fatalf("empty digests: %v", got)
	}
}

func TestSegmentCounters(t *testing.T) {
	r := sample()
	s := expect.Segment{CapturedMatches: true, ReceivedByFilter: true, NoKernelDrops: true, NoInterfaceDrops: true}
	evaluate(t, s, r, "Statistics.Captured", "Statistics.ReceivedByFilter", "Statistics.DroppedByKernel", "Statistics.DroppedByInterface")
	captured, received, kernel, iface := uint64(1), uint64(10), uint64(0), uint64(0)
	r.Statistics = capture.Statistics{Captured: &captured, ReceivedByFilter: &received, DroppedByKernel: &kernel, DroppedByInterface: &iface}
	evaluate(t, s, r)
	captured, kernel = 0, 2
	before := r
	got := evaluate(t, s, r, "Statistics.Captured", "Statistics.DroppedByKernel")
	if r != before || captured != 0 || received != 10 || kernel != 2 || iface != 0 {
		t.Fatal("evaluation changed report or counter")
	}
	captured, kernel = 1, 0
	evaluate(t, s, r)
	if got.Mismatches[0].Observed != "0" || got.Mismatches[1].Observed != "2" || got.Mismatches[1].Reason != expect.Dropped {
		t.Fatalf("lost independent counter evidence: %v", got)
	}
	r.File.Status, r.File.Complete = capture.FileLimitExceeded, false
	captured = 9
	evaluate(t, s, r, "File.Status", "File.Complete")
}

func TestSegmentErrors(t *testing.T) {
	for _, s := range []expect.Segment{
		{}, {MinPackets: -1},
		{AtReady: expect.Endpoint{ContainerID: "target", Namespace: "inode"}},
		{AtReady: expect.Endpoint{ContainerID: "target", SandboxID: "sandbox"}},
		{AtReady: expect.Endpoint{TargetStartedAt: "first", SandboxID: "sandbox"}},
	} {
		if got, err := s.Evaluate(sample()); !errors.Is(err, ceph.ErrInvalidRequest) || got.Matched || len(got.Mismatches) != 0 {
			t.Errorf("invalid expectation %+v: %v, %v", s, got, err)
		}
	}
	for name, breakReport := range map[string]func(*capture.Report){
		"impossible length": func(r *capture.Report) { r.File.BytesRead = 39 },
		"schema":            func(r *capture.Report) { r.SchemaVersion++ },
		"end":               func(r *capture.Report) { r.End = "sensitive" },
		"exit":              func(r *capture.Report) { r.ExitCode = 1 },
		"target":            func(r *capture.Report) { r.Target = "sensitive" },
		"verdict":           func(r *capture.Report) { r.File.Status = "sensitive" },
		"prefix":            func(r *capture.Report) { r.File.Status = capture.FileLimitExceeded },
		"records":           func(r *capture.Report) { r.File.Packets = -1 },
		"negative":          func(r *capture.Report) { r.File.TruncatedPackets = -1 },
		"truncated":         func(r *capture.Report) { r.File.TruncatedPackets = 2 },
		"retrieved":         func(r *capture.Report) { r.RetrievedBytes = -1 },
		"read":              func(r *capture.Report) { r.File.BytesRead = -1 },
		"digest":            func(r *capture.Report) { r.File.SHA256 = "sensitive" },
		"encoding":          func(r *capture.Report) { r.RetrievedSHA256 = strings.Repeat("z", 64) },
	} {
		r := sample()
		breakReport(&r)
		got, err := (expect.Segment{Ready: true}).Evaluate(r)
		if err == nil || errors.Is(err, ceph.ErrInvalidRequest) || strings.Contains(err.Error(), "sensitive") || got.Matched || len(got.Mismatches) != 0 {
			t.Errorf("malformed report %s: %v, %v", name, got, err)
		}
	}
}

func TestSegmentExplanations(t *testing.T) {
	r := sample()
	r.Output, r.Filter, r.Stderr, r.File.Reason = "sensitive-path", "sensitive-filter", "sensitive-log", "sensitive-payload"
	r.Network, r.End, r.Target = "sensitive-network", capture.EndFailed, capture.TargetGone
	r.Retrieved, r.RetrievedSHA256 = false, ""
	r.File = capture.FileReport{Status: capture.FileMalformed, Reason: r.File.Reason}
	s := expect.Segment{AtReady: expect.Endpoint{Network: "sensitive-pin"}, UntilStop: true, Unchanged: true,
		MinPackets: 1, CapturedMatches: true, ReceivedByFilter: true, NoKernelDrops: true, NoInterfaceDrops: true}
	got := evaluate(t, s, r, "Network", "Target", "End", "Retrieved", "File.Status", "File.Complete",
		"Statistics.Captured", "Statistics.ReceivedByFilter", "Statistics.DroppedByKernel", "Statistics.DroppedByInterface")
	if strings.Contains(fmt.Sprintf("%#v %v", got, got), "sensitive") || !strings.HasSuffix(got.String(), "2 more") {
		t.Fatalf("unsafe or unbounded evaluation: %v", got)
	}
}
