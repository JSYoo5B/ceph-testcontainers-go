package capture_test

import (
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/capture"
	"github.com/JSYoo5B/ceph-testcontainers-go/capture/expect"
)

// checkSegment checks every reason in order, including the absence of
// additional mismatches on otherwise usable partial reports.
func checkSegment(t *testing.T, report capture.Report, want expect.Segment, reasons ...expect.Reason) {
	t.Helper()
	got, err := want.Evaluate(report)
	if err != nil {
		t.Fatal(err)
	}
	var actual []expect.Reason
	for _, m := range got.Mismatches {
		actual = append(actual, m.Reason)
	}
	if got.Matched != (len(reasons) == 0) || !slices.Equal(actual, reasons) {
		t.Fatalf("evaluation %v, want reasons %v", got, reasons)
	}
}

func TestStopOutcomes(t *testing.T) {
	capture.CheckStopOutcomes(t, func(name string, r capture.Report) {
		t.Run(name, func(t *testing.T) {
			checkSegment(t, r, expect.Segment{Ready: true})
			switch name {
			case "premature end", "killed", "nonzero":
				checkSegment(t, r, expect.Segment{UntilStop: true, MinPackets: 2}, expect.Different)
			case "self end without a file":
				checkSegment(t, r, expect.Segment{UntilStop: true, Retrieved: true}, expect.Unavailable, expect.Unavailable)
			case "empty capture":
				checkSegment(t, r, expect.Segment{ValidFile: true, WholeFile: true})
				checkSegment(t, r, expect.Segment{MinPackets: 1}, expect.TooFewPackets)
			case "snaplen truncation":
				checkSegment(t, r, expect.Segment{MinPackets: 1})
				checkSegment(t, r, expect.Segment{FullPackets: true}, expect.Truncated)
			case "target gone":
				checkSegment(t, r, expect.Segment{Unchanged: true, MinPackets: 2}, expect.Different)
			case "cut off":
				checkSegment(t, r, expect.Segment{WholeFile: true, ValidFile: true}, expect.Different)
			case "no header snaplen", "larger header snaplen", "pcapng":
				checkSegment(t, r, expect.Segment{Retrieved: true, ValidFile: true}, expect.Different)
			case "over bound":
				if r.RetrievedBytes != r.File.BytesRead || r.RetrievedSHA256 != r.File.SHA256 {
					t.Fatal("expected matching prefix length and digest")
				}
				checkSegment(t, r, expect.Segment{WholeFile: true}, expect.Unavailable)
			case "not retrieved":
				checkSegment(t, r, expect.Segment{Retrieved: true, ValidFile: true}, expect.Unavailable, expect.Unavailable)
			default:
				t.Fatalf("unchecked Stop outcome %q", name)
			}
		})
	})
}

func TestStopReportsPacketLimitOnlyWhenReached(t *testing.T) {
	capture.CheckPacketLimit(t, func(name string, r capture.Report) {
		t.Run(name, func(t *testing.T) {
			checkSegment(t, r, expect.Segment{MinPackets: 2})
			checkSegment(t, r, expect.Segment{UntilStop: true}, expect.Different)
			counter := expect.Segment{CapturedMatches: true}
			switch name {
			case "counter disagrees":
				checkSegment(t, r, counter, expect.Inconsistent)
			case "no counter printed":
				checkSegment(t, r, counter, expect.Unavailable)
			default:
				checkSegment(t, r, counter)
			}
		})
	})
}

func TestParseStatistics(t *testing.T) {
	stats, unknown := capture.CheckParsedStatistics(t)
	r := capture.Report{SchemaVersion: 1, Target: capture.TargetUnknown, End: capture.EndUnknown, Statistics: stats}
	want := expect.Segment{ReceivedByFilter: true, NoKernelDrops: true}
	checkSegment(t, r, want)
	want.NoInterfaceDrops = true
	checkSegment(t, r, want, expect.Dropped)
	r.Statistics = unknown
	checkSegment(t, r, want, expect.Unavailable, expect.Unavailable, expect.Unavailable)
}
