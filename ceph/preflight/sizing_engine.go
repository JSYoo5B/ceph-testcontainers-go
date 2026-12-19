package preflight

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// ObserveResources samples Linux MemAvailable and writable-layer filesystem
// space on the selected Docker engine with a temporary essential image.
// It replaces both Free fields. Supply remaining effective limits separately,
// including ancestor cgroups and volume quotas. Specify image costs still
// outstanding after helper startup. Probe failures retain demand.
//
//purpose:observation
func ObserveResources(ctx context.Context, image string, plan FixturePlan, budget ResourceBudget) (SizingReport, error) {
	return checker{}.observeResources(ctx, image, plan, budget)
}

func (c checker) observeResources(ctx context.Context, image string, p FixturePlan, b ResourceBudget) (SizingReport, error) {
	b.FreeMemory, b.FreeDisk = nil, nil
	r := EstimateResources(p, b)
	if r.Unsupported != "" {
		return r, nil
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	info, err := c.check(ctx, Request{})
	if err != nil {
		return r, err
	}
	if info.Verdict(CapabilityEngine) != StateObserved || !matchesPlatform(info.Engine, p.Architecture) {
		return r, failure(ceph.ErrEnvironmentUnavailable, "selected engine unavailable or outside planned platform")
	}
	if strings.TrimSpace(image) == "" {
		return r, failure(ceph.ErrInvalidRequest, "sizing requires an essential image")
	}
	resources := resources{report: &Report{}}
	helper, err := resources.container(ctx, c.prober(), "sizing", image, ceph.WithIdleEntrypoint())
	if err != nil {
		err = cause(ctx, err, ceph.ErrEnvironmentUnavailable, "start sizing helper")
	} else {
		result, probeErr := helper.Run(ctx, "sizing", "python3", "-I", "-c", sizingProbe)
		if probeErr != nil || result.ExitCode != 0 {
			err = failure(ceph.ErrEnvironmentUnavailable, "sample sizing resources")
		} else {
			b.FreeMemory, b.FreeDisk = parseSupply(string(result.Stdout))
			r = EstimateResources(p, b)
			if b.FreeMemory == nil || b.FreeDisk == nil {
				err = failure(ceph.ErrEnvironmentUnavailable, "incomplete sizing sample")
			}
		}
	}
	return r, errors.Join(append(resources.release(ctx, 0), err)...)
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
