package preflight

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	control "github.com/JSYoo5B/ceph-testcontainers-go/internal/blockio"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
)

// ownerLabel marks the helper containers and bridge of Observe.
const ownerLabel = "org.testcontainers.ceph.preflight-owner"

const cleanupTimeout = 30 * time.Second

// blockIOHelper names the block I/O helper in Report.Helpers.
const blockIOHelper = "blockio.helper"

// blockIOHelperOptions run the block I/O keeper's helper request with the
// keeper's privileges and device access: root, privileged, the engine host's
// /dev and no network.
func blockIOHelperOptions() []testcontainers.ContainerCustomizer {
	return []testcontainers.ContainerCustomizer{testcontainers.CustomizeRequestOption(func(req *testcontainers.GenericContainerRequest) error {
		req.ContainerRequest = control.HelperRequest(req.Image, "tcpre-"+uuid.NewString())
		return nil
	})}
}

const (
	blockPullGuidance = "pass a helper image that the engine can pull, such as blockio.HelperImage"
	toolsGuidance     = "use a helper image that meets contract 1 of the blockio extension, such as blockio.HelperImage"
	kernelGuidance    = "make the engine kernel provide loop devices and device-mapper; on Docker Desktop, prepare the engine kernel as the desktop setup guide of this module describes"
	targetGuidance    = "register the device-mapper %s target in the engine kernel (kernel feature %s of the desktop setup guide); the library loads no kernel module"
	refusedGuidance   = "allow privileged containers with the engine host's /dev on this engine; rootless engines and authorization plugins can refuse them"
)

// observeBlockIO runs the helper level checks of block I/O in one helper of
// image and removes it, also when the probe failed.
func observeBlockIO(ctx context.Context, probes prober, image string, report *Report) []error {
	r := &resources{report: report}
	from := len(report.Helpers)
	err := runBlockIO(ctx, probes, r, image, report)
	return append([]error{err}, r.release(ctx, from)...)
}

func runBlockIO(ctx context.Context, probes prober, r *resources, image string, report *Report) error {
	helper, err := r.container(ctx, probes, blockIOHelper, image, blockIOHelperOptions()...)
	if err != nil {
		return startFailed(ctx, err, report, CheckKeyBlockIOHelperStart, refused, refusedGuidance, blockPullGuidance)
	}
	raw, err := blockIOProbe(ctx, helper)
	if err != nil {
		return probeFailure(ctx, err, report)
	}
	probe, err := control.ParseProbe(raw)
	if err != nil {
		report.set(CheckKeyBlockIOImageTools, StateUnknown, "", SourceHelperProbe, "the helper probe returned invalid output", "")
		return failure(ceph.ErrNativeFailure, "the helper probe returned invalid output")
	}
	return record(probe, report)
}

// blockIOProbe returns the output of control.ProbeScript in helper, and an
// error for a run that did not complete or exited nonzero.
func blockIOProbe(ctx context.Context, helper probeContainer) ([]byte, error) {
	const label = "preflight helper"
	result, err := helper.Run(ctx, label, "python3", "-I", "-c", control.ProbeScript)
	switch {
	case err != nil:
		return nil, err
	case result.TimedOut:
		return nil, &supervised.ProcessTimeoutError{Label: label, ExitCode: result.ExitCode}
	case commandFailed(result):
		return nil, errors.New("the helper probe output was truncated")
	case result.ExitCode != 0:
		return nil, &supervised.ExitError{Label: label, Code: result.ExitCode}
	}
	return result.Stdout, nil
}

// probeFailure classifies a probe that returned no output. A helper that
// cannot run python3 lacks an image tool.
func probeFailure(ctx context.Context, err error, report *Report) error {
	report.set(CheckKeyBlockIOHelperStart, StateObserved, "", SourceHelperStart, "", "")
	if ctx.Err() == nil && supervised.MissingPython(err) {
		report.set(CheckKeyBlockIOImageTools, StateUnavailable, KindImage, SourceHelperProbe, "the helper image cannot run python3", toolsGuidance)
		return nil
	}
	report.set(CheckKeyBlockIOImageTools, StateUnknown, "", SourceHelperProbe, "the helper probe did not complete", "")
	return cause(ctx, err, ceph.ErrNativeFailure, "probe the helper")
}

// probeChecks are the checks of the probe's gates before the targets, with
// the reason and guidance of an unavailable gate.
var probeChecks = []struct {
	gate             control.GateKey
	key              CheckKey
	reason, guidance string
}{
	{control.GateTools, CheckKeyBlockIOImageTools, "the helper image lacks a required tool", toolsGuidance},
	{control.GateDrivers, CheckKeyBlockIODrivers, "the engine kernel registers no device-mapper or loop driver", kernelGuidance},
	{control.GateControl, CheckKeyBlockIOControlAccess, "the device-mapper or loop control device is not accessible", kernelGuidance},
}

// probeTargets are the target checks, with the device-mapper target each
// needs and the kernel feature of the desktop setup guide that provides it.
var probeTargets = []struct {
	key             CheckKey
	target, feature string
}{
	{CheckKeyBlockIOTargetLinear, "linear", "dm"},
	{CheckKeyBlockIOTargetDelay, "delay", "dm-delay"},
	{CheckKeyBlockIOTargetError, "error", "dm"},
}

var gateKinds = map[control.GateKind]Kind{control.GateImage: KindImage, control.GateEnvironment: KindEnvironment}

// record maps the probe's gates onto the report, by gate key. The targets
// are conclusive only when the probe read the registered target list. A gate
// whose observation failed is unknown and returns an error.
func record(probe control.Probe, report *Report) error {
	var failed []string
	report.set(CheckKeyBlockIOHelperStart, StateObserved, "", SourceHelperStart, "", "")
	for _, check := range probeChecks {
		gate := probe.Gate(check.gate)
		switch gate.State {
		case control.GateObserved:
			report.set(check.key, StateObserved, "", SourceHelperProbe, "", "")
		case control.GateUnavailable:
			reason := check.reason
			if len(gate.Missing) > 0 {
				reason = "the helper image lacks " + joinTools(gate.Missing)
			}
			report.set(check.key, StateUnavailable, gateKinds[gate.Kind], SourceHelperProbe, reason, check.guidance)
		case control.GateUnknown:
			report.set(check.key, StateUnknown, "", SourceHelperProbe, "the probe could not observe this gate", "")
			failed = append(failed, string(check.key))
		}
	}
	targets := probe.Gate(control.GateTargets)
	for _, check := range probeTargets {
		switch targets.State {
		case control.GateObserved:
			if slices.Contains(probe.Targets, check.target) {
				report.set(check.key, StateObserved, "", SourceHelperProbe, "", "")
			} else {
				report.set(check.key, StateUnavailable, KindEnvironment, SourceHelperProbe, "dmsetup targets does not list "+check.target, fmt.Sprintf(targetGuidance, check.target, check.feature))
			}
		case control.GateUnknown:
			report.set(check.key, StateUnknown, "", SourceHelperProbe, "dmsetup targets could not be read", "")
		}
	}
	if targets.State == control.GateUnknown {
		failed = append(failed, "the device-mapper target list")
	}
	if len(failed) > 0 {
		return failure(ceph.ErrNativeFailure, "the helper probe could not observe %s", strings.Join(failed, ", "))
	}
	return nil
}

// joinTools names the missing tools that the probe requires only, so that
// the report holds no text of the helper.
func joinTools(missing []string) string {
	var names []string
	for _, name := range missing {
		if slices.Contains(control.ProbeTools, name) {
			names = append(names, name)
		}
	}
	if len(names) == 0 {
		return "a required tool"
	}
	return strings.Join(names, ", ")
}
