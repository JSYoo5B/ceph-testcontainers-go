package preflight

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

const (
	kernelImageGuidance      = "use a Ceph image with python3 as Images.Ceph, such as the client image that maps or mounts"
	kernelRefusedGuidance    = "allow privileged containers on this engine (for RBD with the engine host's /dev); rootless engines, user-namespace remapping and authorization plugins can refuse them"
	kernelPrivilegesGuidance = "use a rootful engine without user-namespace remapping whose privileged containers hold CAP_SYS_ADMIN; the kernel admits a mapping or a ceph mount only in the initial user namespace"
	kernelModuleGuidance     = "register the %s in the engine kernel, as a module or built in; on Docker Desktop load operator-supplied modules as the module setup guide describes; the library loads no kernel module"
)

// kernelClient is the helper and the checks of one kernel client
// capability.
type kernelClient struct {
	capability Capability
	client     kernelclient.Client
	helper     string
	start      CheckKey
	gates      []kernelGate
	fs         filesystemChecks
}

// kernelGate maps one gate of the probe onto a check.
type kernelGate struct {
	gate kernelclient.GateKey
	key  CheckKey
}

var (
	kernelRBD = kernelClient{
		capability: CapabilityKernelRBD, client: kernelclient.RBD, helper: "kernel.rbd.helper", start: CheckKeyKernelRBDHelperStart,
		gates: kernelGates(kernelclient.RBD),
	}
	kernelCephFS = kernelClient{
		capability: CapabilityKernelCephFS, client: kernelclient.CephFS, helper: "kernel.cephfs.helper", start: CheckKeyKernelCephFSHelperStart,
		gates: kernelGates(kernelclient.CephFS),
	}
)

// kernelGates are the probe's gates of client with their checks: the check
// of a gate has the key of the kernelclient.GateError that a fixture reports
// for it.
func kernelGates(client kernelclient.Client) []kernelGate {
	var gates []kernelGate
	for _, gate := range kernelclient.Gates(client) {
		gates = append(gates, kernelGate{gate, CheckKey(client.Public(gate))})
	}
	return gates
}

// keys are the checks of k, in report order.
func (k kernelClient) keys() []CheckKey {
	keys := []CheckKey{k.start}
	for _, gate := range k.gates {
		keys = append(keys, gate.key)
	}
	return keys
}

// kernelUnavailable are the reason and guidance of each conclusive cause.
var kernelUnavailable = map[kernelclient.Cause]struct{ reason, guidance string }{
	kernelclient.CauseNotDevtmpfs:   {"the engine's /dev is not a devtmpfs, so no device node appears for a mapping without udev", "use an engine whose /dev is a devtmpfs, which the containers of the map path bind"},
	kernelclient.CauseReadOnly:      {"the helper cannot write the RBD bus control file", kernelRefusedGuidance},
	kernelclient.CauseNoSysAdmin:    {"the helper holds no effective CAP_SYS_ADMIN", kernelPrivilegesGuidance},
	kernelclient.CauseUserNamespace: {"the helper runs in a user namespace, where the kernel refuses a mapping and a ceph mount", kernelPrivilegesGuidance},
}

// observeKernelClient starts the helper of k with the configuration of the
// client container that maps or mounts, runs the read-only probe of
// internal/kernelclient in it and removes it. It never maps, mounts, writes
// to sysfs or makes the kernel load a module.
func observeKernelClient(ctx context.Context, probes prober, image string, report *Report, k kernelClient) []error {
	r := &resources{report: report}
	from := len(report.Helpers)
	err := runKernelClient(ctx, probes, r, image, report, k)
	errs := append([]error{err}, r.release(ctx, from)...)
	if k.fs.formatter != "" && ctx.Err() == nil {
		from = len(report.Helpers)
		errs = append(errs, k.fs.lookup(ctx, probes, r))
		errs = append(errs, r.release(ctx, from)...)
	}
	return errs
}

func runKernelClient(ctx context.Context, probes prober, r *resources, image string, report *Report, k kernelClient) error {
	helper, err := r.container(ctx, probes, k.helper, image, kernelclient.HelperOptions(k.client)...)
	if err != nil {
		return startFailed(ctx, err, report, k.start, refused, kernelRefusedGuidance, kernelImageGuidance)
	}
	report.set(k.start, StateObserved, "", SourceHelperStart, "", "")
	first := k.gates[0].key
	result, err := helper.Run(ctx, "kernel client probe", kernelclient.ProbeCommand(k.client)...)
	switch {
	case err != nil && ctx.Err() == nil && supervised.MissingPython(err):
		// The image's failure, not the engine's: the engine checks stay
		// unknown and the error is the image's.
		return imageFailed(report, first, kernelImageGuidance)
	case err != nil || commandFailed(result) || result.ExitCode != 0:
		return probeFailed(ctx, errors.Join(err, errors.New("the kernel client probe did not complete")), report, first, kernelImageGuidance)
	}
	probe, err := kernelclient.Parse(k.client, result.Stdout)
	if err != nil {
		report.set(first, StateUnknown, "", SourceHelperProbe, "the helper probe returned invalid output", "")
		return failure(ceph.ErrNativeFailure, "the kernel client probe of %s returned invalid output", k.capability)
	}
	var failed []string
	for i, gate := range probe.Gates {
		key := k.gates[i].key
		switch gate.State {
		case kernelclient.Observed:
			report.set(key, StateObserved, "", SourceHelperProbe, "", "")
		case kernelclient.Unavailable:
			reason, guidance := kernelReason(gate)
			report.set(key, StateUnavailable, KindEnvironment, SourceHelperProbe, reason, guidance)
		case kernelclient.Unknown:
			report.set(key, StateUnknown, "", SourceHelperProbe, "the probe could not read this evidence", "")
			failed = append(failed, string(key))
		}
		// A gate that was not run stays for notRun: the bus it depends on
		// was not observed.
	}
	if k.fs.kind != "" {
		err = k.fs.registration(ctx, helper, report)
	}
	if len(failed) > 0 {
		return errors.Join(err, failure(ceph.ErrNativeFailure, "the kernel client probe could not observe %s", strings.Join(failed, ", ")))
	}
	return err
}

// kernelReason is the fixed reason and guidance of an unavailable gate.
func kernelReason(gate kernelclient.Gate) (string, string) {
	switch gate.Key {
	case kernelclient.GateRBDBus:
		return "the engine kernel has no rbd driver registered", fmt.Sprintf(kernelModuleGuidance, "rbd driver")
	case kernelclient.GateCephFSFilesystem:
		return "the engine kernel has no ceph filesystem type registered", fmt.Sprintf(kernelModuleGuidance, "ceph filesystem type")
	}
	text := kernelUnavailable[gate.Cause]
	return text.reason, text.guidance
}
