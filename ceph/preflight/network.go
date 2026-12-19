package preflight

import (
	"context"
	"errors"
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/netem"
)

const (
	netemImageGuidance   = "use a helper image that meets the netem contract, such as fault.NetemHelperImage"
	netAdminGuidance     = "allow NET_ADMIN in containers on this engine; rootless engines, user-namespace remapping and restricted runtimes can drop it"
	netemKernelGuidance  = "make the engine kernel provide the netem qdisc (sch_netem); on Docker Desktop and WSL 2, use a kernel that includes it"
	netemFeatureGuidance = "make the engine kernel provide what this profile needs: netem's rate and packet faults (sch_netem), the prio qdisc (sch_prio) and the u32 classifier (cls_u32)"
)

// networkFaults are the netem packet faults that
// CapabilityNetworkPacketFaults checks.
var networkFaults = []string{"reorder", "duplicate", "corrupt"}

// networkState maps an outcome of netem.Preflight.Check, the check that
// fault.ApplyNetworkProfile, ApplyLinkProfile and ApplyZoneProfile run
// before they install anything, onto a check state: nil is observed;
// netem.ErrPermissionDenied and netem.ErrKernelUnsupported, which the
// operations return as ceph.ErrEnvironmentUnavailable, are unavailable with
// KindEnvironment; netem.ErrImageUnsupported, an image that does not meet the
// contract, and any other failure are unknown.
func networkState(err error) (State, Kind) {
	switch {
	case err == nil:
		return StateObserved, ""
	case errors.Is(err, netem.ErrPermissionDenied), errors.Is(err, netem.ErrKernelUnsupported):
		return StateUnavailable, KindEnvironment
	}
	return StateUnknown, ""
}

// observeNetwork runs the netem preflight of the requested network
// capabilities in one helper, started as the operations start their
// preflight helper: netem.HelperOptions in a network namespace of its own.
func observeNetwork(ctx context.Context, probes prober, request Request, report *Report) []error {
	r := &resources{report: report}
	from := len(report.Helpers)
	errs := runNetwork(ctx, probes, r, request, report)
	return append(errs, r.release(ctx, from)...)
}

func runNetwork(ctx context.Context, probes prober, r *resources, request Request, report *Report) []error {
	helper, err := r.container(ctx, probes, "network.helper", request.Images.Netem, netem.HelperOptions("bridge")...)
	if err != nil {
		return []error{startFailed(ctx, err, report, CheckKeyNetworkHelperStart, refused, netAdminGuidance, netemImageGuidance)}
	}
	report.set(CheckKeyNetworkHelperStart, StateObserved, "", SourceHelperStart, "", "")
	// Use the helper as a disposable bridge target. The qdisc probe still
	// touches only loopback, but cannot establish sandbox identity by itself.
	present, err := helper.HasSandbox(ctx)
	if err != nil {
		report.set(CheckKeyNetworkNetem, StateUnknown, "", SourceHelperProbe, "could not inspect the running network helper", "")
		return []error{cause(ctx, err, ceph.ErrEnvironmentUnavailable, "inspect the network helper")}
	}
	if !present {
		report.set(CheckKeyNetworkNetem, StateUnavailable, KindEnvironment, SourceHelperProbe, "the engine exposes no network sandbox identity for a bridge container", "use an engine that reports NetworkSettings.SandboxID so faults can track the target namespace")
		return nil
	}
	all := netem.Preflight{
		Rate:  slices.Contains(request.Capabilities, CapabilityNetworkRate),
		Peers: slices.Contains(request.Capabilities, CapabilityNetworkPeers),
	}
	if slices.Contains(request.Capabilities, CapabilityNetworkPacketFaults) {
		all.Faults = networkFaults
	}
	result, err := netem.RunScript(ctx, helper.Run, "check the netem helper", all.Args()...)
	switch {
	case errors.Is(err, netem.ErrImageUnsupported):
		report.set(CheckKeyNetworkNetAdmin, StateUnknown, "", SourceHelperProbe, "the helper image cannot run the probe", netemImageGuidance)
		return []error{imageFailed(report, CheckKeyNetworkNetem, netemImageGuidance)}
	case err != nil:
		report.set(CheckKeyNetworkNetAdmin, StateUnknown, "", SourceHelperProbe, "the helper probe did not complete", "")
		return []error{probeFailed(ctx, err, report, CheckKeyNetworkNetem, "")}
	}
	if err := recordNetwork(result, all, report); err != nil {
		return []error{err}
	}
	return nil
}

// recordNetwork maps one preflight report onto the network checks. The base
// check, netem.Preflight{}, decides NET_ADMIN and netem; each requested part
// is then checked alone, on the same report, by the same Check.
func recordNetwork(result netem.Report, all netem.Preflight, report *Report) error {
	var inconclusive []string
	base := netem.Preflight{}.Check(result)
	switch state, kind := networkState(base); {
	case state == StateObserved:
		report.set(CheckKeyNetworkNetAdmin, StateObserved, "", SourceHelperProbe, "", "")
		report.set(CheckKeyNetworkNetem, StateObserved, "", SourceHelperProbe, "", "")
	case errors.Is(base, netem.ErrPermissionDenied):
		report.set(CheckKeyNetworkNetAdmin, state, kind, SourceHelperProbe, "the helper has no NET_ADMIN", netAdminGuidance)
	case errors.Is(base, netem.ErrKernelUnsupported):
		report.set(CheckKeyNetworkNetAdmin, StateObserved, "", SourceHelperProbe, "", "")
		report.set(CheckKeyNetworkNetem, state, kind, SourceHelperProbe, "the engine kernel refused the netem qdisc", netemKernelGuidance)
	case errors.Is(base, netem.ErrImageUnsupported):
		report.set(CheckKeyNetworkNetAdmin, StateUnknown, "", SourceHelperProbe, "the helper image cannot run the probe", netemImageGuidance)
		return imageFailed(report, CheckKeyNetworkNetem, netemImageGuidance)
	default:
		if result.NetAdmin {
			report.set(CheckKeyNetworkNetAdmin, StateObserved, "", SourceHelperProbe, "", "")
		} else {
			report.set(CheckKeyNetworkNetAdmin, StateUnknown, "", SourceHelperProbe, "tc failed on the helper's loopback", "")
			inconclusive = append(inconclusive, string(CheckKeyNetworkNetAdmin))
		}
		report.set(CheckKeyNetworkNetem, StateUnknown, "", SourceHelperProbe, "tc failed on the helper's loopback", "")
		inconclusive = append(inconclusive, string(CheckKeyNetworkNetem))
	}
	if base == nil {
		var image bool
		for _, part := range []struct {
			key       CheckKey
			requested bool
			preflight netem.Preflight
			reason    string
		}{
			{CheckKeyNetworkRate, all.Rate, netem.Preflight{Rate: true}, "the engine kernel refused netem's rate"},
			{CheckKeyNetworkPacketFaults, len(all.Faults) > 0, netem.Preflight{Faults: all.Faults}, "the engine kernel refused a netem packet fault"},
			{CheckKeyNetworkPeers, all.Peers, netem.Preflight{Peers: true}, "the engine kernel refused the prio qdisc or the u32 classifier"},
		} {
			if !part.requested {
				continue
			}
			err := part.preflight.Check(result)
			switch state, kind := networkState(err); {
			case state == StateObserved:
				report.set(part.key, state, "", SourceHelperProbe, "", "")
			case state == StateUnavailable:
				report.set(part.key, state, kind, SourceHelperProbe, part.reason, netemFeatureGuidance)
			case errors.Is(err, netem.ErrImageUnsupported):
				report.set(part.key, StateUnknown, "", SourceHelperProbe, "the helper image cannot run the probe", netemImageGuidance)
				image = true
			default:
				report.set(part.key, StateUnknown, "", SourceHelperProbe, "tc failed on the helper's loopback", "")
				inconclusive = append(inconclusive, string(part.key))
			}
		}
		if image {
			return errors.Join(failure(ceph.ErrImageCapability, "the netem helper image cannot run the probe"), inconclusiveError(inconclusive))
		}
	}
	return inconclusiveError(inconclusive)
}

func inconclusiveError(keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	return failure(ceph.ErrNativeFailure, "the helper probe could not observe %v", keys)
}
