package preflight

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/krbdconfig"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

// RBDProbe identifies the prerequisite checks for a kernel RBD mapping.
// Mode is "raw" with no Filesystem, or "clone" or "fresh" with Filesystem
// "ext4", "xfs" or "btrfs". It identifies neither a volume nor an image.
type RBDProbe struct {
	Mode       string `json:"mode"`
	Filesystem string `json:"filesystem,omitempty"`
}

type filesystemChecks struct {
	kind, formatter, mode string
	clone                 bool
}

func filesystemRequirements(request Request) (filesystemChecks, error) {
	if request.Filesystem == nil {
		return filesystemChecks{}, nil
	}
	if !slices.Contains(request.Capabilities, CapabilityKernelRBD) {
		return filesystemChecks{}, failure(ceph.ErrInvalidRequest, "Filesystem requires %s", CapabilityKernelRBD)
	}
	kind, formatter, mode, clone, err := krbdconfig.Requirements(request.Filesystem)
	if err != nil {
		return filesystemChecks{}, failure(ceph.ErrInvalidRequest, "invalid Filesystem: %w", err)
	}
	return filesystemChecks{kind, formatter, mode, clone}, nil
}

func (fs filesystemChecks) plan(report *Report) {
	if !slices.Contains(report.Capabilities, CapabilityKernelRBD) {
		return
	}
	probe := RBDProbe{Mode: "raw"}
	if fs.kind != "" {
		probe = RBDProbe{Mode: "fresh", Filesystem: fs.kind}
		if fs.clone {
			probe.Mode = "clone"
		}
	}
	probe.plan(report)
}

func (probe RBDProbe) plan(report *Report) {
	report.RBD = probe
	if probe.Filesystem != "" {
		report.Checks = append(report.Checks, Check{Key: CheckKeyKernelRBDFilesystem, Capabilities: []Capability{CapabilityKernelRBD}})
	}
	if probe.Mode == "fresh" {
		report.Checks = append(report.Checks, Check{Key: CheckKeyKernelRBDFormatter, Capabilities: []Capability{CapabilityKernelRBD}})
	}
}

func (fs filesystemChecks) registration(ctx context.Context, helper probeContainer, report *Report) error {
	const key = CheckKeyKernelRBDFilesystem
	result, err := helper.Run(ctx, "filesystem registration", krbdconfig.RegistrationProbe(fs.kind, fs.clone)...)
	registered, readErr := krbdconfig.Registered(fs.kind, result.ExitCode, result.Stdout)
	if err != nil || ctx.Err() != nil || readErr != nil || commandFailed(result) {
		return probeFailed(ctx, errors.Join(err, readErr, errors.New("incomplete filesystem probe")), report, key, kernelImageGuidance)
	}
	if !registered {
		if fs.kind == "btrfs" && fs.clone {
			report.set(key, StateUnavailable, KindEnvironment, SourceHelperProbe, "Btrfs or temporary FSID support unavailable", "use a kernel with Btrfs temporary FSIDs")
			return nil
		}
		report.set(key, StateUnavailable, KindEnvironment, SourceHelperProbe, "the engine kernel has no "+fs.kind+" filesystem type registered", fmt.Sprintf(kernelModuleGuidance, fs.kind+" filesystem type"))
	} else {
		report.set(key, StateObserved, "", SourceHelperProbe, "", "")
	}
	return nil
}

func (fs filesystemChecks) lookup(ctx context.Context, probes prober, r *resources) error {
	const key = CheckKeyKernelRBDFormatter
	guidance := "use a formatter image with sh, sleep and " + krbdconfig.FormatterTools(fs.kind, fs.mode)
	helper, err := r.container(ctx, probes, "kernel.rbd.formatter", fs.formatter,
		testcontainers.WithEntrypoint("sleep", "infinity"), testcontainers.WithCmd(),
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) { h.NetworkMode = "none" }))
	if err != nil {
		return startFailed(ctx, err, r.report, key, refused, "allow the isolated formatter container", guidance)
	}
	result, err := helper.Exec(ctx, "sh", "-c", krbdconfig.FormatterProbe(fs.kind, fs.mode))
	switch {
	case err != nil || ctx.Err() != nil || commandFailed(result):
		return probeFailed(ctx, errors.Join(err, errors.New("incomplete tool lookup")), r.report, key, guidance)
	case result.ExitCode == krbdconfig.FormatterMissing:
		r.report.set(key, StateUnavailable, KindImage, SourceHelperProbe, "the formatter lacks "+krbdconfig.FormatterTools(fs.kind, fs.mode), guidance)
	case result.ExitCode != 0:
		return probeFailed(ctx, errors.New("formatter lookup failed"), r.report, key, guidance)
	default:
		r.report.set(key, StateObserved, "", SourceHelperProbe, "", "")
	}
	return nil
}
