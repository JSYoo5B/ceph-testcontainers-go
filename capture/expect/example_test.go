package expect_test

import (
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/capture"
	"github.com/JSYoo5B/ceph-testcontainers-go/capture/expect"
)

// A valid file can contain only the beginning of a packet. Check the
// same report twice before deciding what the test can inspect.
func ExampleSegment_Evaluate() {
	// Selected fields of a short-snaplen report from Stop.
	const digest = "927521b0bb137db18276d0364076cd58c9e2d62e6f961d66a7f0185496f55fd8"
	report := capture.Report{
		SchemaVersion: 1, End: capture.EndStopped, Target: capture.TargetUnchanged,
		SnapLen: 54, Retrieved: true, RetrievedBytes: 94, RetrievedSHA256: digest,
		File: capture.FileReport{
			Status: capture.FileValid, Complete: true, BytesRead: 94, SHA256: digest,
			SnapLen: 54, Packets: 1, TruncatedPackets: 1,
		},
	}
	headers := expect.Segment{MinPackets: 1}
	full := expect.Segment{MinPackets: 1, FullPackets: true}
	for _, want := range []expect.Segment{headers, full} {
		result, err := want.Evaluate(report)
		if err != nil {
			fmt.Println(err)
			return
		}
		fmt.Println(result)
	}
	// Output:
	// match
	// File.TruncatedPackets truncated (want 0, observed 1)
}
