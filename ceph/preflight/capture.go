package preflight

import (
	"context"
	"errors"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/captureprobe"
)

const (
	captureImageGuidance = "use a helper image that meets contract 1 of the packet-capture extension, such as the extension-capture-v1 image of ceph-testcontainers-images, which runs as its own non-root user"
	netRawGuidance       = "allow NET_RAW in containers on this engine; rootless engines, user-namespace remapping and runtime policies can drop it"
)

// captureLoopbackMAC is the MAC address of a loopback interface, the
// endpoint the probe reads in the helper's own namespace.
const captureLoopbackMAC = "00:00:00:00:00:00"

// captureState maps an outcome of the capture probe, judged by
// captureprobe.Parse, Report.Check and Report.CheckOpen as capture.Start
// judges it, onto the NET_RAW check: nil is observed,
// captureprobe.ErrPermissionDenied, which capture.Start returns as
// ceph.ErrEnvironmentUnavailable, is unavailable, and
// captureprobe.ErrImageUnsupported and anything else unknown.
func captureState(err error) (State, Kind) {
	switch {
	case err == nil:
		return StateObserved, ""
	case errors.Is(err, captureprobe.ErrPermissionDenied):
		return StateUnavailable, KindEnvironment
	}
	return StateUnknown, ""
}

// captureOutcome judges one probe run.
func captureOutcome(result captureprobe.Result) error {
	report, err := captureprobe.Parse(result)
	if err != nil {
		return err
	}
	if err := report.Check("lo", "the helper's own namespace", captureLoopbackMAC); err != nil {
		return err
	}
	return report.CheckOpen()
}

// observeCapture starts a helper with capture.Start's confinement in a
// network namespace of its own, runs capture.Start's probe on its loopback
// and opens a capture there.
func observeCapture(ctx context.Context, probes prober, image string, report *Report) []error {
	r := &resources{report: report}
	from := len(report.Helpers)
	errs := runCapture(ctx, probes, r, image, report)
	return append(errs, r.release(ctx, from)...)
}

func runCapture(ctx context.Context, probes prober, r *resources, image string, report *Report) []error {
	helper, err := r.container(ctx, probes, "capture.helper", image, captureprobe.HelperOptions("bridge", []string{"sleep", "infinity"})...)
	if err != nil {
		return []error{startFailed(ctx, err, report, CheckKeyCaptureHelperStart, refused, netRawGuidance, captureImageGuidance)}
	}
	report.set(CheckKeyCaptureHelperStart, StateObserved, "", SourceHelperStart, "", "")
	// Namespace tracking and opening a socket are independent prerequisites.
	var errs []error
	present, err := helper.HasSandbox(ctx)
	switch {
	case err != nil:
		report.set(CheckKeyCaptureSandbox, StateUnknown, "", SourceHelperProbe, "could not inspect the running capture helper", "")
		errs = append(errs, cause(ctx, err, ceph.ErrEnvironmentUnavailable, "inspect the capture helper"))
	case !present:
		report.set(CheckKeyCaptureSandbox, StateUnavailable, KindEnvironment, SourceHelperProbe, "the engine exposes no network sandbox identity for a bridge container", "use an engine that reports NetworkSettings.SandboxID so capture can track the target namespace")
	default:
		report.set(CheckKeyCaptureSandbox, StateObserved, "", SourceHelperProbe, "", "")
	}
	return append(errs, probeCaptureLoopback(ctx, helper, report)...)
}

func probeCaptureLoopback(ctx context.Context, helper probeContainer, report *Report) []error {
	run, err := helper.Run(ctx, "probe the capture helper", captureprobe.Argv("lo", "tcp", true)...)
	if err != nil || commandFailed(run) {
		return []error{probeFailed(ctx, errors.Join(err, errors.New("the capture probe did not complete")), report, CheckKeyCaptureNetRaw, captureImageGuidance)}
	}
	outcome := captureOutcome(captureprobe.Result{ExitCode: run.ExitCode, Stdout: run.Stdout, Stderr: run.Stderr})
	switch state, kind := captureState(outcome); {
	case state == StateObserved:
		report.set(CheckKeyCaptureNetRaw, state, "", SourceHelperProbe, "", "")
	case state == StateUnavailable:
		report.set(CheckKeyCaptureNetRaw, state, kind, SourceHelperProbe, "the engine did not let tcpdump capture with NET_RAW", netRawGuidance)
	case errors.Is(outcome, captureprobe.ErrImageUnsupported):
		return []error{imageFailed(report, CheckKeyCaptureNetRaw, captureImageGuidance)}
	default:
		report.set(CheckKeyCaptureNetRaw, StateUnknown, "", SourceHelperProbe, "tcpdump did not open a capture", "")
		return []error{failure(ceph.ErrNativeFailure, "the capture probe was inconclusive")}
	}
	return nil
}
