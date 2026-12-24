package preflight

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

// ObserveResources samples Linux MemAvailable and writable-layer filesystem
// space on the selected Docker engine with a temporary essential image.
// Pass "amd64" for Linux or "arm64" for Docker Desktop. The two-minute
// probe replaces both free values in a copy of budget. Failed samples leave
// unavailable values nil. Supply remaining limits and image costs separately.
// Pass the returned budget to any estimator. Cancellation preserves the context
// error. Failed pulls and missing python3 match ceph.ErrImageCapability.
//
//purpose:observation
func ObserveResources(ctx context.Context, image, architecture string, budget ResourceBudget) (ResourceBudget, error) {
	return checker{}.observeResources(ctx, image, architecture, budget)
}

func (c checker) observeResources(ctx context.Context, image, architecture string, b ResourceBudget) (ResourceBudget, error) {
	b.FreeMemoryMiB, b.FreeDiskMiB = nil, nil
	if strings.TrimSpace(image) == "" {
		return b, failure(ceph.ErrInvalidRequest, "sizing requires an essential image")
	}
	if architecture != "amd64" && architecture != "arm64" {
		return b, failure(ceph.ErrInvalidRequest, "sizing requires architecture amd64 or arm64")
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	info, err := c.check(ctx, Request{})
	if err != nil {
		return b, err
	}
	if info.Verdict(CapabilityEngine) != StateObserved || !matchesPlatform(info.Engine, architecture) {
		return b, failure(ceph.ErrEnvironmentUnavailable, "selected engine unavailable or outside planned platform")
	}
	resources := resources{report: &Report{}}
	helper, err := resources.container(ctx, c.prober(), "sizing", image, ceph.WithIdleEntrypoint())
	if err != nil {
		err = imageStartError(ctx, err, "start sizing helper")
	} else {
		result, probeErr := helper.Run(ctx, "sizing", "python3", "-I", "-c", sizingProbe)
		switch {
		case interrupted(ctx, probeErr):
			err = cause(ctx, probeErr, ceph.ErrNativeFailure, "sample sizing resources")
		case probeErr != nil && supervised.MissingPython(probeErr), result.ExitCode == 126, result.ExitCode == 127:
			err = failure(ceph.ErrImageCapability, "sizing helper cannot run python3")
		case probeErr != nil || commandFailed(result) || result.ExitCode != 0:
			err = failure(ceph.ErrNativeFailure, "sample sizing resources")
		default:
			b.FreeMemoryMiB, b.FreeDiskMiB = parseSupply(string(result.Stdout))
			if b.FreeMemoryMiB == nil || b.FreeDiskMiB == nil {
				err = failure(ceph.ErrEnvironmentUnavailable, "incomplete sizing sample")
			}
		}
	}
	return b, errors.Join(append(resources.release(ctx, 0), err)...)
}

func matchesPlatform(e EngineFacts, arch string) bool {
	if e.OSType != "linux" || e.Desktop == nil {
		return false
	}
	if *e.Desktop {
		return arch == "arm64" && (e.Architecture == "arm64" || e.Architecture == "aarch64")
	}
	return arch == "amd64" && (e.Architecture == "amd64" || e.Architecture == "x86_64")
}

const sizingProbe = `
import os
try:
    with open("/proc/meminfo") as f:
        print(next(int(row.split()[1]) // 1024 for row in f if row.startswith("MemAvailable:")))
except (OSError, StopIteration, ValueError, IndexError):
    print("?")
try:
    fs = os.statvfs("/")
    print(fs.f_bavail * fs.f_frsize // 1048576)
except OSError:
    print("?")
`

func parseSupply(raw string) (*int64, *int64) {
	fields := strings.Fields(raw)
	if len(fields) != 2 {
		return nil, nil
	}
	parse := func(s string) *int64 {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil || n < 0 {
			return nil
		}
		return &n
	}
	return parse(fields[0]), parse(fields[1])
}
