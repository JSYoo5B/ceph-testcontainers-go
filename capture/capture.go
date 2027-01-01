// Package capture records packets in one container's network namespace with
// an opt-in packet-capture helper, retrieves the classic pcap file and checks
// its structure. It never interprets the packets: a structurally valid file
// does not show that the intended traffic was captured, that nothing was
// dropped, or that any protocol message in it is valid.
//
// The helper meets contract 1 of the packet-capture extension of
// ceph-testcontainers-images. Callers explicitly select a helper image that
// meets that contract; the package never selects one by itself.
package capture

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/captureprobe"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
)

var (
	// ErrImageUnsupported reports a helper image that does not meet the
	// capture contract: a missing sh, sleep, tcpdump or python3, a tcpdump
	// that does not run or compile a filter, or a helper that runs as root.
	// It belongs to ceph.ErrImageCapability.
	ErrImageUnsupported error = captureprobe.ErrImageUnsupported
	// ErrPermissionDenied reports an engine that did not let the helper's
	// tcpdump run or open its device with NET_RAW. It belongs to
	// ceph.ErrEnvironmentUnavailable.
	ErrPermissionDenied error = captureprobe.ErrPermissionDenied
	// ErrFailed reports a capture that did not start, end or deliver as the
	// contract says: tcpdump exited before readiness or with a nonzero
	// status, did not end within the stop grace, the target's network
	// namespace changed, the helper's file is missing or non-regular, or it is not
	// a valid classic pcap. It belongs to ceph.ErrNativeFailure.
	ErrFailed error = nshelper.Category("the packet capture failed", ceph.ErrNativeFailure)
)

// Session owns one running capture helper. The caller owns the session and
// calls Stop, also after a failed workload: no cluster Terminate knows it.
// Stop is retryable.
type Session struct {
	mu         sync.Mutex
	backend    backend
	request    Request
	output     *os.File // reserved by Start and held until retrieval finishes
	outputInfo os.FileInfo
	target     nshelper.Target
	helper     string
	// probe is a probe container that could not be removed; Stop retries.
	probe     string
	selfEnded bool
	report    Report
	finished  bool
	err       error
}

// capturePath is the helper's capture file below /tmp, which the contract
// makes writable by the helper's user.
const capturePath = "/tmp/ceph-testcontainers-capture.pcap"

// stderrLimit bounds the helper's diagnostics kept in a Report.
const stderrLimit = 64 << 10

// finishTimeout bounds Stop's own Docker work beyond the stop grace, from a
// context that the caller's cancellation does not end.
const finishTimeout = 2 * time.Minute

var pollInterval = 100 * time.Millisecond

// SettlementAllowance bounds Docker work after Stop acquires the session lock.
// Time queued behind another Stop or Settle is additional. The allowance
// is the stop grace plus two minutes (130 seconds with the default
// stop grace), whatever context Settle is given. It is what
// finalize.Finalization.Capture admits for this session. Callers that do not use
// a finalization call Stop instead of Settle.
//
//purpose:evidence
func (s *Session) SettlementAllowance() time.Duration {
	if s == nil {
		return 0
	}
	return s.stopGrace() + finishTimeout
}

// Settle is Stop for a finalize.Finalization, which registers the session
// with Finalization.Capture. It returns the Report as an any value and, so that an
// archived report names no host path, with Output reduced to its base name.
// It shares Stop's behavior: the context's cancellation does not shorten it,
// it waits for a Stop that is already running, and a Stop that already
// finished is not repeated.
//
// Deprecated: As of v1.3.0, use SettleReport. The legacy finalize.CaptureSettler
// interface requires this method. Session will stop satisfying it when the
// method is removed.
//
//purpose:evidence,lifetime
func (s *Session) Settle(ctx context.Context) (any, error) { return s.SettleReport(ctx) }

// SettleReport stops the capture and returns its report with only the output
// base name. Repeated calls return the first result, including any error.
//
//purpose:evidence,lifetime
func (s *Session) SettleReport(ctx context.Context) (Report, error) {
	report, err := s.Stop(ctx)
	if report.Output != "" {
		report.Output = filepath.Base(report.Output)
	}
	return report, err
}
