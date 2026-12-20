package preflight

import (
	"context"
	"errors"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/moby/moby/api/types/system"
	"github.com/moby/moby/client"
	"github.com/moby/moby/client/pkg/versions"
	"github.com/testcontainers/testcontainers-go"
)

// engineClient is the part of the Docker client that Observe uses.
//
//testdouble:dependency-port
type engineClient interface {
	Info(context.Context) (system.Info, error)
	EffectiveAPI(context.Context) (string, error)
	DaemonHost() string
	Close() error
}

// clientEngine reads the engine through the Docker client directly, past
// testcontainers' cached and logged Info.
type clientEngine struct{ docker *client.Client }

func (e clientEngine) Info(ctx context.Context) (system.Info, error) {
	result, err := e.docker.Info(ctx, client.InfoOptions{})
	return result.Info, err
}

// Match offline attachment even if Info used a cached or default API.
func (e clientEngine) EffectiveAPI(ctx context.Context) (string, error) {
	_, err := e.docker.Ping(ctx, client.PingOptions{NegotiateAPIVersion: true})
	return e.docker.ClientVersion(), err
}

func (e clientEngine) DaemonHost() string { return e.docker.DaemonHost() }

func (e clientEngine) Close() error { return e.docker.Close() }

// pick returns the capabilities of requested that are among of, in report
// order.
func pick(requested []Capability, of ...Capability) []Capability {
	var selected []Capability
	for _, capability := range capabilities {
		if slices.Contains(of, capability) && slices.Contains(requested, capability) {
			selected = append(selected, capability)
		}
	}
	return selected
}

var networkCapabilities = []Capability{CapabilityNetworkNetem, CapabilityNetworkRate, CapabilityNetworkPacketFaults, CapabilityNetworkPeers}

// plan lists the checks of the requested capabilities, each with the
// capabilities that depend on it. Engine reachability is a gate of every
// capability, a Linux engine of every capability but CapabilityCPULimit,
// whose operation judges the engine by its cgroup alone.
func plan(requested []Capability) []Check {
	checks := []Check{{Key: CheckKeyEngineInfo, Capabilities: append([]Capability{CapabilityEngine}, requested...)}}
	add := func(key CheckKey, of []Capability) {
		if len(of) > 0 {
			checks = append(checks, Check{Key: key, Capabilities: slices.Clone(of)})
		}
	}
	add(CheckKeyEngineOS, slices.DeleteFunc(slices.Clone(requested), func(c Capability) bool { return c == CapabilityCPULimit }))
	blockIO := pick(requested, CapabilityBlockIODelay, CapabilityBlockIOEIO)
	for _, key := range []CheckKey{CheckKeyBlockIOHelperStart, CheckKeyBlockIOImageTools, CheckKeyBlockIODrivers, CheckKeyBlockIOControlAccess, CheckKeyBlockIOTargetLinear} {
		add(key, blockIO)
	}
	add(CheckKeyBlockIOTargetDelay, pick(requested, CapabilityBlockIODelay))
	add(CheckKeyBlockIOTargetError, pick(requested, CapabilityBlockIOEIO))
	network := pick(requested, networkCapabilities...)
	for _, key := range []CheckKey{CheckKeyNetworkHelperStart, CheckKeyNetworkNetAdmin, CheckKeyNetworkNetem} {
		add(key, network)
	}
	add(CheckKeyNetworkRate, pick(requested, CapabilityNetworkRate))
	add(CheckKeyNetworkPacketFaults, pick(requested, CapabilityNetworkPacketFaults))
	add(CheckKeyNetworkPeers, pick(requested, CapabilityNetworkPeers))
	for _, group := range []struct {
		capability Capability
		keys       []CheckKey
	}{
		{CapabilityVolumeSubpath, []CheckKey{CheckKeyVolumeSubpath}},
		{CapabilityZoneBoundary, []CheckKey{CheckKeyZoneRouterStart, CheckKeyZoneRouteAgent}},
		{CapabilityCPULimit, []CheckKey{CheckKeyCPUCgroupV2, CheckKeyCPUCFSQuota, CheckKeyCPUController}},
		{CapabilityIOLimit, []CheckKey{CheckKeyIOLimitController}},
		{CapabilityMemoryLimit, []CheckKey{CheckKeyMemoryController}},
		{CapabilityHostNetwork, []CheckKey{CheckKeyHostNetworkAddress, CheckKeyHostNetworkReach}},
		{CapabilityPacketCapture, []CheckKey{CheckKeyCaptureHelperStart, CheckKeyCaptureSandbox, CheckKeyCaptureNetRaw}},
		{CapabilityIPv6, []CheckKey{CheckKeyIPv6Bridge, CheckKeyIPv6Address}},
		{CapabilityImmutableObjectCache, []CheckKey{CheckKeyImmutableObjectCacheHelperStart, CheckKeyImmutableObjectCacheCachePath, CheckKeyImmutableObjectCacheSocketDirectory}},
		{CapabilityKernelRBD, kernelRBD.keys()},
		{CapabilityKernelCephFS, kernelCephFS.keys()},
	} {
		for _, key := range group.keys {
			add(key, pick(requested, group.capability))
		}
	}
	return checks
}

const engineGuidance = "start the selected Docker engine or set tc.host in ~/.testcontainers.properties or DOCKER_HOST (tc.host takes precedence). Changing the Docker CLI context alone does not select the Testcontainers Go engine"

// inspect resolves the engine the way a fixture does and reads its facts.
// It reports whether the facts were read.
func (c checker) inspect(ctx context.Context, report *Report) (engineClient, bool, error) {
	newEngine := c.engine
	if newEngine == nil {
		newEngine = func(ctx context.Context) (engineClient, error) {
			docker, err := testcontainers.NewDockerClientWithOpts(ctx)
			if err != nil {
				return nil, err
			}
			return clientEngine{docker.Client}, nil
		}
	}
	engine, err := newEngine(ctx)
	switch {
	case err == nil:
	case interrupted(ctx, err):
		report.set(CheckKeyEngineInfo, StateUnknown, "", SourceEngineInfo, "the engine selection was interrupted", engineGuidance)
		return nil, false, cause(ctx, err, ceph.ErrEnvironmentUnavailable, "select the engine")
	case onlyConnectionFailures(err):
		// testcontainers reads the information of each candidate endpoint
		// and caches the result for the process, so a fixture started next
		// fails the same way.
		report.set(CheckKeyEngineInfo, StateUnavailable, KindEnvironment, SourceEngineInfo, "testcontainers found no reachable engine", engineGuidance)
		return nil, false, nil
	default:
		// A candidate answered with an error, no candidate was found, or the
		// runtime provider failed: nothing proves the engine unreachable.
		report.set(CheckKeyEngineInfo, StateUnknown, "", SourceEngineInfo, "testcontainers could not select an engine", engineGuidance)
		return nil, false, cause(ctx, err, ceph.ErrEnvironmentUnavailable, "select the engine")
	}
	report.Engine.Transport = transport(engine.DaemonHost())
	info, err := engine.Info(ctx)
	switch {
	case err == nil:
	case ctx.Err() == nil && client.IsErrConnectionFailed(err):
		report.set(CheckKeyEngineInfo, StateUnavailable, KindEnvironment, SourceEngineInfo, "the selected engine is not reachable", engineGuidance)
		return engine, false, nil
	default:
		report.set(CheckKeyEngineInfo, StateUnknown, "", SourceEngineInfo, "the engine did not return its information", engineGuidance)
		return engine, false, cause(ctx, err, ceph.ErrEnvironmentUnavailable, "read the engine information")
	}
	report.Engine = facts(info, report.Engine.Transport)
	report.set(CheckKeyEngineInfo, StateObserved, "", SourceEngineInfo, "", "")
	if _, ok := report.Lookup(CheckKeyVolumeSubpath); ok {
		version, err := engine.EffectiveAPI(ctx)
		if err != nil || !dockerAPI.MatchString(version) {
			report.set(CheckKeyVolumeSubpath, StateUnknown, "", SourceEngineInfo, "the effective Docker API could not be determined", "")
			return engine, true, cause(ctx, err, ceph.ErrEnvironmentUnavailable, "negotiate the effective Docker API")
		}
		observeSubpath(report, version)
	}
	return engine, true, nil
}

var dockerAPI = regexp.MustCompile(`^[0-9]+[.][0-9]+$`)

func observeSubpath(report *Report, version string) {
	report.Engine.ClientAPI = version
	if versions.LessThan(version, "1.45") {
		report.set(CheckKeyVolumeSubpath, StateUnavailable, KindEnvironment, SourceEngineInfo, "VolumeOptions.Subpath requires Docker API 1.45 or newer", "check DOCKER_API_VERSION and the selected engine")
	} else {
		report.set(CheckKeyVolumeSubpath, StateObserved, "", SourceEngineInfo, "", "")
	}
}

// onlyConnectionFailures reports whether every failure that err joins is a
// failed connection to an engine. testcontainers wraps the failure of each
// candidate endpoint and joins them, so one candidate that answered with an
// error keeps the selection inconclusive.
func onlyConnectionFailures(err error) bool {
	switch e := err.(type) {
	case nil:
		return false
	case interface{ Unwrap() []error }:
		children := e.Unwrap()
		if len(children) == 0 {
			return false
		}
		for _, child := range children {
			if !onlyConnectionFailures(child) {
				return false
			}
		}
		return true
	}
	if inner := errors.Unwrap(err); inner != nil && joins(inner) {
		return onlyConnectionFailures(inner)
	}
	return client.IsErrConnectionFailed(err)
}

// joins reports whether err or an error it wraps joins several errors.
func joins(err error) bool {
	for ; err != nil; err = errors.Unwrap(err) {
		if _, ok := err.(interface{ Unwrap() []error }); ok {
			return true
		}
	}
	return false
}

// transport keeps only the scheme of an engine endpoint.
func transport(host string) string {
	parsed, err := url.Parse(host)
	if err != nil {
		return ""
	}
	switch scheme := strings.ToLower(parsed.Scheme); scheme {
	case "unix", "npipe", "tcp", "ssh", "http", "https":
		return scheme
	}
	return ""
}

func facts(info system.Info, transport string) EngineFacts {
	f := EngineFacts{
		Transport:       transport,
		ServerVersion:   info.ServerVersion,
		OSType:          info.OSType,
		Architecture:    info.Architecture,
		KernelVersion:   info.KernelVersion,
		OperatingSystem: info.OperatingSystem,
		CgroupVersion:   info.CgroupVersion,
		StorageDriver:   info.Driver,
	}
	cfsQuota := info.CPUCfsQuota
	f.CPUCFSQuota = &cfsQuota
	desktop := strings.Contains(info.OperatingSystem, "Docker Desktop")
	f.Desktop = &desktop
	if strings.Contains(strings.ToLower(info.KernelVersion), "microsoft-standard-wsl2") {
		f.Backend = "wsl2"
	}
	if info.SecurityOptions != nil {
		rootless, userns := false, false
		for _, option := range info.SecurityOptions {
			for field := range strings.SplitSeq(option, ",") {
				switch field {
				case "name=rootless":
					rootless = true
				case "name=userns":
					userns = true
				}
			}
		}
		f.Rootless, f.UserNamespaces = &rootless, &userns
	}
	return f
}

// inspectLevel runs the checks that the engine information concludes.
func inspectLevel(report *Report, request Request) []error {
	var errs []error
	if _, planned := report.Lookup(CheckKeyEngineOS); planned {
		if err := engineOS(report); err != nil {
			errs = append(errs, err)
		}
	}
	if slices.Contains(request.Capabilities, CapabilityCPULimit) {
		cpuEngine(report)
	}
	if slices.Contains(request.Capabilities, CapabilityHostNetwork) && request.Level == LevelInspect && report.state(CheckKeyEngineOS) == StateObserved {
		report.set(CheckKeyHostNetworkReach, StateUnknown, "", SourceEngineInfo, "the engine information cannot prove that host-network ports reach this process", hostGuidance(report.Engine, request.HostAddress))
	}
	return errs
}

// engineOS is the gate that every capability but CapabilityCPULimit needs a
// Linux engine. An engine that answered without its operating system returns
// an error.
func engineOS(report *Report) error {
	switch report.Engine.OSType {
	case "linux":
		report.set(CheckKeyEngineOS, StateObserved, "", SourceEngineInfo, "", "")
	case "":
		report.set(CheckKeyEngineOS, StateUnknown, "", SourceEngineInfo, "the engine did not report its operating system", "")
		return failure(ceph.ErrEnvironmentUnavailable, "the engine did not report its operating system")
	default:
		report.set(CheckKeyEngineOS, StateUnavailable, KindEnvironment, SourceEngineInfo, "these capabilities need a Linux engine", "select a Linux engine; on Docker Desktop for Windows, switch to Linux containers")
	}
	return nil
}
