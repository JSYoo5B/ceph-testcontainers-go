package preflight

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/cpulimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/dockerbridge"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/hookreg"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
	"github.com/google/uuid"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
)

// runChecks are the checks of ceph.Run that ceph registers for this package
// (ceph/preflight_hooks.go): the operation's own code, not a copy.
//
//testdouble:dependency-port
type runChecks interface {
	HostAddress(address string) (string, error)
	ReserveHostPort(ctx context.Context, image, address, banner string, timeout time.Duration, opts ...testcontainers.ContainerCustomizer) (int, string, func(context.Context) error, error)
	ProbeHostBanner(ctx context.Context, address string, port int, banner string) error
	ForeignResponder(err error) bool
	AddressArgv(family string) ([]string, error)
	BootstrapRefusal(output []byte) (kind error, refused bool)
	BootstrapToolsArgv() ([]string, error)
	ZoneRouter() testcontainers.ContainerCustomizer
	ZoneAgent(networkMode string) testcontainers.ContainerCustomizer
}

func (c checker) runChecks() runChecks {
	if c.run != nil {
		return c.run()
	}
	return hookreg.Preflight.(runChecks)
}

// prober starts the temporary containers and the bridge of the helper level
// checks.
//
//testdouble:dependency-port
type prober interface {
	// Provide makes image present on the engine, pulling it when needed.
	Provide(ctx context.Context, image string) error
	// Start creates and starts a container of image with opts. It returns
	// the container once the engine created one, also with an error.
	Start(ctx context.Context, image string, opts ...testcontainers.ContainerCustomizer) (probeContainer, error)
	// Bridge creates a dual-stack bridge as Run does. It returns the bridge
	// once the engine created one, also with an error.
	Bridge(ctx context.Context) (probeBridge, error)
}

// probeContainer is one started temporary container.
//
//testdouble:dependency-port
type probeContainer interface {
	HasSandbox(context.Context) (bool, error)
	ID() string
	// Run runs argv under the supervisor of internal/supervised, as the
	// operations run their commands; it needs python3 in the image.
	Run(ctx context.Context, label string, argv ...string) (supervised.Report, error)
	// Exec runs argv directly, for an image without python3.
	Exec(ctx context.Context, argv ...string) (supervised.Report, error)
	// CPUFiles reads the cgroup files with cpulimit.Read.
	CPUFiles(ctx context.Context) ([]byte, error)
	Terminate(ctx context.Context) error
}

// probeBridge is the temporary bridge of CapabilityIPv6.
//
//testdouble:dependency-port
type probeBridge interface {
	ID() string
	// Attach attaches a container to the bridge.
	Attach() testcontainers.ContainerCustomizer
	Remove(ctx context.Context) error
}

func (c checker) prober() prober {
	if c.probes != nil {
		return c.probes()
	}
	return dockerProber{}
}

// probeTimeout bounds one probe command.
const probeTimeout = 30 * time.Second

type dockerProber struct{}

func (dockerProber) Provide(ctx context.Context, image string) error { return provide(ctx, image) }

// Start separates image provisioning from container creation and startup.
func (dockerProber) Start(ctx context.Context, image string, opts ...testcontainers.ContainerCustomizer) (probeContainer, error) {
	if err := provide(ctx, image); err != nil {
		return nil, err
	}
	ctr, err := testcontainers.Run(ctx, image, opts...)
	if ctr == nil {
		return nil, err
	}
	return dockerContainer{ctr}, err
}

func (dockerProber) Bridge(ctx context.Context) (probeBridge, error) {
	bridge, err := dockerbridge.NewFamily(ctx, dockerbridge.DualStack)
	if bridge == nil {
		return nil, err
	}
	return dockerBridge{bridge}, err
}

type dockerContainer struct{ ctr testcontainers.Container }

func (d dockerContainer) HasSandbox(ctx context.Context) (bool, error) {
	info, err := d.ctr.Inspect(ctx)
	if err != nil {
		return false, err
	}
	if info.State == nil || !info.State.Running || info.State.Restarting {
		return false, errors.New("network helper is not running")
	}
	return info.NetworkSettings != nil && info.NetworkSettings.SandboxID != "", nil
}

func (d dockerContainer) ID() string { return d.ctr.GetContainerID() }

func (d dockerContainer) Run(ctx context.Context, label string, argv ...string) (supervised.Report, error) {
	return supervised.Run(ctx, d.ctr, label, probeTimeout, 1<<20, 64<<10, argv...)
}

func (d dockerContainer) Exec(ctx context.Context, argv ...string) (supervised.Report, error) {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	code, reader, err := d.ctr.Exec(ctx, argv)
	if err != nil {
		return supervised.Report{}, err
	}
	var stdout, stderr bytes.Buffer
	if _, err := stdcopy.StdCopy(&stdout, &stderr, io.LimitReader(reader, 1<<20)); err != nil {
		return supervised.Report{}, err
	}
	return supervised.Report{ExitCode: code, Stdout: stdout.Bytes(), Stderr: stderr.Bytes()}, nil
}

func (d dockerContainer) CPUFiles(ctx context.Context) ([]byte, error) {
	return cpulimit.Read(ctx, d.ctr)
}

func (d dockerContainer) Terminate(ctx context.Context) error {
	return d.ctr.Terminate(ctx, testcontainers.StopTimeout(0))
}

type dockerBridge struct{ bridge *testcontainers.DockerNetwork }

func (d dockerBridge) ID() string { return d.bridge.ID }

func (d dockerBridge) Attach() testcontainers.ContainerCustomizer {
	return network.WithNetwork(nil, d.bridge)
}

func (d dockerBridge) Remove(ctx context.Context) error { return d.bridge.Remove(ctx) }

// provide makes image present on the selected engine with pullImage,
// through the testcontainers provider that a fixture's start uses.
func provide(ctx context.Context, image string) error {
	provider, err := testcontainers.NewDockerProvider()
	if err != nil {
		return &imageEngineError{err}
	}
	defer func() { _ = provider.Close() }()
	return pullImage(ctx, providerImages{provider}, image)
}

// resources records the temporary resources of one capability's checks in
// the report and removes them, newest first.
type resources struct {
	report *Report
	owned  []owned
}

type owned struct {
	index  int
	remove func(context.Context) error
}

// add records a resource named name and returns its index in
// Report.Helpers.
func (r *resources) add(name string) int {
	r.report.Helpers = append(r.report.Helpers, HelperRun{Name: name})
	return len(r.report.Helpers) - 1
}

// ownerLabels label a resource as one of Observe's.
func ownerLabels() testcontainers.ContainerCustomizer {
	return testcontainers.WithLabels(map[string]string{ownerLabel: "tcpre-" + uuid.NewString()})
}

// container starts a container named name of image with opts and records
// it.
func (r *resources) container(ctx context.Context, probes prober, name, image string, opts ...testcontainers.ContainerCustomizer) (probeContainer, error) {
	i := r.add(name)
	ctr, err := probes.Start(ctx, image, append(slices.Clone(opts), ownerLabels())...)
	if ctr != nil {
		r.report.Helpers[i].ContainerID = ctr.ID()
		r.owned = append(r.owned, owned{i, ctr.Terminate})
	}
	r.report.Helpers[i].Started = err == nil
	return ctr, err
}

// bridge creates the dual-stack bridge and records it.
func (r *resources) bridge(ctx context.Context, probes prober) (probeBridge, error) {
	i := r.add("ipv6.bridge")
	bridge, err := probes.Bridge(ctx)
	if bridge != nil {
		r.report.Helpers[i].NetworkID = bridge.ID()
		r.owned = append(r.owned, owned{i, bridge.Remove})
	}
	r.report.Helpers[i].Started = err == nil
	return bridge, err
}

// release removes the recorded resources, newest first, with a fresh
// bounded context when ctx has ended, and records each removal.
func (r *resources) release(ctx context.Context, from int) []error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	var errs []error
	removed := map[int]bool{}
	for k := len(r.owned) - 1; k >= 0; k-- {
		o := r.owned[k]
		run := &r.report.Helpers[o.index]
		removed[o.index] = true
		if err := o.remove(ctx); err != nil && !errdefs.IsNotFound(err) {
			run.Cleanup = "the removal of the helper resource was not confirmed"
			if run.Name == blockIOHelper {
				run.Cleanup = "the removal of the helper container was not confirmed"
			}
			errs = append(errs, failure(ceph.ErrEnvironmentUnavailable, "remove %s %s: removal was not confirmed", run.Name, run.ContainerID+run.NetworkID))
			continue
		}
		run.Released = true
	}
	for i := from; i < len(r.report.Helpers); i++ {
		if !removed[i] {
			// Nothing was created.
			r.report.Helpers[i].Released = true
		}
	}
	r.owned = nil
	return errs
}

// refused reports whether a helper's start failed because the engine
// refused its configuration.
func refused(err error) bool {
	return errdefs.IsPermissionDenied(err) || errdefs.IsUnauthorized(err)
}

// missingInit recognizes an engine-side init lookup, distinct from a
// missing image entrypoint or an init process that failed after launch.
func missingInit(err error) bool {
	msg := strings.ToLower(err.Error())
	return (strings.Contains(msg, "init binary") || strings.Contains(msg, "catatonit")) &&
		(strings.Contains(msg, "not found") || strings.Contains(msg, "no such file or directory"))
}

const initGuidance = "install the engine's container init binary (such as catatonit for Podman) on the engine host"

// startFailed records the helper of key that did not start. A refusal of its
// configuration, which the operation's helper would meet too, is unavailable;
// anything else, an image that the engine could not provide or run included,
// is unknown with imageGuidance. A pull is a stage of its own: no refusal in
// it, a registry's included, is taken for a refusal of the configuration.
func startFailed(ctx context.Context, err error, report *Report, key CheckKey, isRefusal func(error) bool, refusedGuidance, imageGuidance string) error {
	var pull *pullError
	switch {
	case interrupted(ctx, err):
		report.set(key, StateUnknown, "", SourceHelperStart, "the helper start was interrupted", "")
		return cause(ctx, err, ceph.ErrEnvironmentUnavailable, "start the helper")
	case errors.As(err, &pull):
		report.set(key, StateUnknown, "", SourceHelperStart, "the engine could not provide the helper image", imageGuidance)
		return failure(ceph.ErrImageCapability, "provide the helper image of %s: the engine could not provide it", key)
	case errors.As(err, new(*imageEngineError)):
		report.set(key, StateUnknown, "", SourceHelperStart, "the engine could not access the helper image", "check access to the engine and its image store")
		return failure(ceph.ErrEnvironmentUnavailable, "access the helper image of %s", key)
	case missingInit(err):
		report.set(key, StateUnavailable, KindEnvironment, SourceHelperStart, "the engine could not find its container init binary", initGuidance)
		return nil
	case isRefusal(err):
		report.set(key, StateUnavailable, KindEnvironment, SourceHelperStart, "the engine refused the helper's configuration", refusedGuidance)
		return nil
	}
	// Block IO recommends changing the image only for a failed pull.
	if key == CheckKeyBlockIOHelperStart {
		imageGuidance = ""
	}
	report.set(key, StateUnknown, "", SourceHelperStart, "the helper did not start", imageGuidance)
	return failure(ceph.ErrEnvironmentUnavailable, "start the helper of %s: the helper did not start", key)
}

// probeFailed records a probe of key that returned no report.
func probeFailed(ctx context.Context, err error, report *Report, key CheckKey, imageGuidance string) error {
	report.set(key, StateUnknown, "", SourceHelperProbe, "the helper probe did not complete", imageGuidance)
	return cause(ctx, err, ceph.ErrNativeFailure, "probe the helper of "+string(key))
}

// imageFailed records the check of key that an image which does not meet
// its contract left unknown. The engine is not judged; the image is the
// subject of a later check.
func imageFailed(report *Report, key CheckKey, guidance string) error {
	report.set(key, StateUnknown, "", SourceHelperProbe, "the helper image cannot run the probe", guidance)
	return failure(ceph.ErrImageCapability, "the helper image of %s cannot run the probe", key)
}

// helperLevel runs the helper level checks of each requested capability
// whose gates were observed.
func (c checker) helperLevel(ctx context.Context, hooks runChecks, request Request, report *Report, fs filesystemChecks) []error {
	var errs []error
	linux := report.state(CheckKeyEngineOS) == StateObserved
	has := func(of ...Capability) bool { return len(pick(request.Capabilities, of...)) > 0 }
	probes := c.prober()
	if linux && has(CapabilityBlockIODelay, CapabilityBlockIOEIO) {
		errs = append(errs, observeBlockIO(ctx, probes, request.Images.BlockIO, report)...)
	}
	if linux && has(networkCapabilities...) {
		errs = append(errs, observeNetwork(ctx, probes, request, report)...)
	}
	if linux && has(CapabilityZoneBoundary) {
		errs = append(errs, observeZone(ctx, probes, hooks, request.Images.Zone, report)...)
	}
	if has(CapabilityCPULimit) && report.state(CheckKeyCPUCgroupV2) == StateObserved && report.state(CheckKeyCPUCFSQuota) == StateObserved {
		errs = append(errs, observeCPU(ctx, probes, request.Images.Ceph, report)...)
	}
	if linux && has(CapabilityHostNetwork) {
		errs = append(errs, observeHostNetwork(ctx, hooks, request, report)...)
	}
	if linux && has(CapabilityMemoryLimit) {
		errs = append(errs, observeMemoryLimit(ctx, probes, request.Images.Ceph, report)...)
	}
	if linux && has(CapabilityIOLimit) {
		errs = append(errs, observeIOLimit(ctx, probes, request.Images.Ceph, report)...)
	}
	if linux && has(CapabilityPacketCapture) {
		errs = append(errs, observeCapture(ctx, probes, request.Images.Capture, report)...)
	}
	if linux && has(CapabilityIPv6) {
		errs = append(errs, observeIPv6(ctx, probes, hooks, request.Images.Ceph, report)...)
	}
	if linux && has(CapabilityImmutableObjectCache) {
		errs = append(errs, observeImmutableObjectCache(ctx, probes, request.Images.Ceph, report)...)
	}
	for _, client := range []kernelClient{kernelRBD, kernelCephFS} {
		if linux && has(client.capability) {
			if client.capability == CapabilityKernelRBD {
				client.fs = fs
			}
			errs = append(errs, observeKernelClient(ctx, probes, request.Images.Ceph, report, client)...)
		}
	}
	return errs
}

// commandFailed reports whether a probe command's report ended without a
// complete result.
func commandFailed(result supervised.Report) bool {
	return result.TimedOut || result.StdoutTruncated || result.StderrTruncated
}

// contains reports whether text holds needle, ignoring case.
func contains(text []byte, needle string) bool {
	return strings.Contains(strings.ToLower(string(text)), strings.ToLower(needle))
}
