package preflight

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
	"github.com/testcontainers/testcontainers-go"
)

// SchemaVersion is the Report.SchemaVersion of this package's reports. It
// changes when a field or check key changes its meaning.
const SchemaVersion = 1

const operationTimeout = 2 * time.Minute

// Capability names one fixture capability that Observe checks the
// prerequisites of. A capability answers one question a test has, such as
// "can I apply a network profile with a Rate on this engine?": Observe
// plans the shared checks as well as those specific to the operation.
type Capability string

const (
	// CapabilityEngine is the Docker engine that testcontainers selects for
	// this process, which every fixture uses. Observe always observes it.
	CapabilityEngine Capability = "engine"
	// CapabilityBlockIODelay is a blockio.Profile with a Delay: the
	// prerequisites of blockio.Run and of applying the device-mapper delay
	// target.
	CapabilityBlockIODelay Capability = "blockio.delay"
	// CapabilityBlockIOEIO is a blockio.Profile with EIO: the prerequisites of
	// blockio.Run and of applying the device-mapper error target.
	CapabilityBlockIOEIO Capability = "blockio.eio"
	// CapabilityNetworkNetem is any fault.NetworkProfile, as
	// fault.ApplyNetworkProfile, ApplyLinkProfile and ApplyZoneProfile apply
	// it: NET_ADMIN and a netem qdisc, which a Delay, Jitter or Loss needs.
	CapabilityNetworkNetem Capability = "network.netem"
	// CapabilityNetworkRate is a fault.NetworkProfile with a Rate: netem's
	// rate and queue limit in addition to CapabilityNetworkNetem.
	CapabilityNetworkRate Capability = "network.rate"
	// CapabilityNetworkPacketFaults is a fault.NetworkProfile with Reorder,
	// Duplicate or Corrupt: those netem packet faults in addition to
	// CapabilityNetworkNetem.
	CapabilityNetworkPacketFaults Capability = "network.packet-faults"
	// CapabilityNetworkPeers is a fault.NetworkProfile with a Peer or Peers:
	// the prio qdisc and the u32 classifier in addition to
	// CapabilityNetworkNetem.
	CapabilityNetworkPeers Capability = "network.peers"
	// CapabilityZoneBoundary is ceph.WithZoneConfig: the zone routers, which
	// run with namespaced forwarding sysctls, and the route agents, which run
	// ip with NET_ADMIN.
	CapabilityZoneBoundary Capability = "zone.boundary"
	// CapabilityCPULimit is fault.ApplyCPULimit: cgroup v2, CFS bandwidth
	// control and a cgroup namespace of the container's own with the cpu
	// controller.
	CapabilityCPULimit Capability = "cpu.limit"
	// CapabilityIOLimit is fault.ApplyIOLimit: a privileged helper can resolve
	// a backing block device and apply/read/restore cgroup v2 io.max.
	// Actual workload attribution remains the consumer's native test.
	CapabilityIOLimit Capability = "io.limit"
	// CapabilityMemoryLimit checks the guarded helper access and round-trip
	// writes used by fault.ApplyMemoryLimit for memory.high and memory.max.
	// It does not establish a workload effect or OOM attribution.
	CapabilityMemoryLimit Capability = "memory.limit"
	// CapabilityHostNetwork is ceph.WithHostNetwork: an address
	// on the Docker host that a host-network container binds and that this
	// process reaches.
	CapabilityHostNetwork Capability = "host-network"
	// CapabilityPacketCapture is capture.Start: a bridge sandbox
	// identity and a helper that opens a capture with NET_RAW as the
	// image's non-root user.
	CapabilityPacketCapture Capability = "capture"
	// CapabilityIPv6 is ceph.AddressIPv6 and ceph.AddressDualStack: a
	// dual-stack bridge whose containers get a global IPv6 address.
	// ceph.AddressIPv4MappedIPv6 keeps an IPv4 bridge and does not need it.
	CapabilityIPv6 Capability = "ipv6"
	// CapabilityImmutableObjectCache is rbd.StartImmutableObjectCache with its
	// default paths: an atomic RENAME_NOREPLACE on the container filesystem
	// at the cache path and at the socket directory.
	CapabilityImmutableObjectCache Capability = "immutable-object-cache"
	// CapabilityVolumeSubpath checks the Linux Docker API prerequisite for
	// offline OSD attachments and shared MON workspaces. A whole MON volume
	// needs no subpath. This does not mount a volume or inspect an image.
	CapabilityVolumeSubpath Capability = "volume.subpath"
	// CapabilityKernelRBD is a kernel RBD mapping (rbd device map with the
	// noudev option) from a privileged client container that binds the
	// engine's /dev: the engine kernel's registered rbd driver and its
	// control file, a devtmpfs where the kernel creates the device node, and
	// CAP_SYS_ADMIN in the initial user namespace. It does not establish
	// that a map succeeds, that an image's features suit krbd or that Ceph
	// authentication works. Request.Filesystem adds the preparation checks.
	CapabilityKernelRBD Capability = "kernel.rbd"
	// CapabilityKernelCephFS is a CephFS kernel mount (mount(2) of type ceph)
	// from a privileged client container: the engine kernel's registered
	// ceph filesystem type and CAP_SYS_ADMIN in the initial user namespace.
	// It does not establish that a mount succeeds or that Ceph
	// authentication works.
	CapabilityKernelCephFS Capability = "kernel.cephfs"
)

// capabilities are the capabilities of a Request other than
// CapabilityEngine, in report order.
var capabilities = []Capability{
	CapabilityBlockIODelay, CapabilityBlockIOEIO,
	CapabilityNetworkNetem, CapabilityNetworkRate, CapabilityNetworkPacketFaults, CapabilityNetworkPeers,
	CapabilityZoneBoundary, CapabilityCPULimit, CapabilityIOLimit, CapabilityMemoryLimit, CapabilityHostNetwork, CapabilityPacketCapture,
	CapabilityIPv6, CapabilityImmutableObjectCache, CapabilityVolumeSubpath, CapabilityKernelRBD, CapabilityKernelCephFS,
}

// Level selects how far Observe looks.
type Level string

const (
	// LevelInspect reads the engine's metadata only. It starts no container,
	// pulls no image and changes nothing; the checks that need a helper
	// container are StateNotRun. The zero Level is LevelInspect.
	LevelInspect Level = "inspect"
	// LevelHelper also starts owned temporary containers, and for
	// CapabilityIPv6 a bridge, from the images of Request.Images, pulling
	// them when the engine lacks them, with the configuration of the
	// operation each checks, runs a probe in them and removes them.
	LevelHelper Level = "helper"
)

// Images are the images that a LevelHelper call runs. Each field is the
// image that the checked operation itself takes, and is used as given. A
// LevelHelper call needs the field of every requested capability that has
// one, and Observe refuses a field that no requested capability uses or
// that a LevelInspect call passes.
type Images struct {
	// BlockIO is the image of blockio.Run, such as blockio.HelperImage, for
	// CapabilityBlockIODelay and CapabilityBlockIOEIO.
	BlockIO string
	// Netem is fault.NetworkProfile.HelperImage, such as
	// fault.NetemHelperImage, for the network capabilities.
	Netem string
	// Zone is the image of ceph.ZoneConfig.WithHelperImage, for
	// CapabilityZoneBoundary. fault.NetemHelperImage qualifies.
	Zone string
	// Capture is capture.Request.HelperImage, an image that meets contract 1
	// of the packet-capture extension, for CapabilityPacketCapture.
	Capture string
	// Ceph is the caller-selected Ceph image of the fixture, such as an aggregate or a
	// role image that carries python3, for CapabilityCPULimit, CapabilityIOLimit,
	// CapabilityMemoryLimit, CapabilityHostNetwork, CapabilityIPv6,
	// CapabilityImmutableObjectCache, CapabilityKernelRBD and
	// CapabilityKernelCephFS, whose operations run in a Ceph container. For
	// the kernel clients it is the client image that maps or mounts.
	Ceph string
}

// imageFields are the fields of Images, in order.
var imageFields = []string{"BlockIO", "Netem", "Zone", "Capture", "Ceph"}

// imageField names the field of Images that capability runs, or "" for a
// capability without a helper image.
func imageField(capability Capability) string {
	switch capability {
	case CapabilityBlockIODelay, CapabilityBlockIOEIO:
		return "BlockIO"
	case CapabilityNetworkNetem, CapabilityNetworkRate, CapabilityNetworkPacketFaults, CapabilityNetworkPeers:
		return "Netem"
	case CapabilityZoneBoundary:
		return "Zone"
	case CapabilityPacketCapture:
		return "Capture"
	case CapabilityCPULimit, CapabilityIOLimit, CapabilityMemoryLimit, CapabilityHostNetwork, CapabilityIPv6, CapabilityImmutableObjectCache,
		CapabilityKernelRBD, CapabilityKernelCephFS:
		return "Ceph"
	}
	return ""
}

// field returns the field of images named name.
func (images Images) field(name string) string {
	return map[string]string{"BlockIO": images.BlockIO, "Netem": images.Netem, "Zone": images.Zone,
		"Capture": images.Capture, "Ceph": images.Ceph}[name]
}

// DefaultHostAddress is the Request.HostAddress that an empty one means, the
// default of ceph.NetworkConfig.WithHostAddress.
const DefaultHostAddress = "127.0.0.1"

// Request selects what Observe checks. Capabilities lists the capabilities
// to check, each at most once; CapabilityEngine is always checked. Images
// are the images of a LevelHelper call. HostAddress is the address of
// ceph.NetworkConfig.WithHostAddress that CapabilityHostNetwork checks,
// validated by the same rule; empty means DefaultHostAddress, and it is
// refused without CapabilityHostNetwork. The report never holds it.
type Request struct {
	Capabilities []Capability
	Level        Level
	Images       Images
	HostAddress  string
	// Filesystem selects the same preparation as krbd.Config.Filesystem for
	// CapabilityKernelRBD. Nil checks raw mapping alone. A fresh volume adds
	// filesystem registration and formatter lookup, a clone only registration.
	Filesystem krbd.Filesystem
}

// State is the conclusion of one check or one capability.
type State string

const (
	// StateObserved means that the prerequisite was observed. It does not
	// certify that the fixture's operation, its effect or a recovery will
	// succeed.
	StateObserved State = "observed"
	// StateUnavailable means that an observation proved the prerequisite
	// missing.
	StateUnavailable State = "unavailable"
	// StateUnknown means that the observation failed or was inconclusive: it
	// proves neither presence nor absence.
	StateUnknown State = "unknown"
	// StateNotRun means that the check was not run, at this Level or because
	// a gate it depends on was not observed.
	StateNotRun State = "not-run"
)

// Kind is the error category of a StateUnavailable check.
type Kind string

const (
	// KindEnvironment is a missing engine, kernel or privilege prerequisite,
	// which an operation reports as ceph.ErrEnvironmentUnavailable.
	KindEnvironment Kind = "environment"
	// KindImage is a missing image prerequisite, which an operation reports
	// as ceph.ErrImageCapability. ObserveImages judges its requested image
	// contracts. Observe checks the block I/O image and the formatter of
	// a fresh kernel RBD volume. An image that cannot run an engine probe
	// leaves that check StateUnknown.
	KindImage Kind = "image"
)

// CheckKey names one check. A key is stable across releases of the same
// SchemaVersion. The engine check belongs to every capability, the engine
// operating system to every capability but CapabilityEngine and
// CapabilityCPULimit, and each other check to the capabilities that its
// constant names.
type CheckKey string

// The checks of a report, in report order.
const (
	// CheckKeyEngineInfo is the selection of the engine and the read of its
	// information.
	CheckKeyEngineInfo CheckKey = "engine.info"
	// CheckKeyEngineOS is a Linux engine.
	CheckKeyEngineOS CheckKey = "engine.os"

	// CheckKeyBlockIOHelperStart is the start of the block I/O helper with
	// the keeper's privileged configuration.
	CheckKeyBlockIOHelperStart CheckKey = "blockio.helper-start"
	// CheckKeyBlockIOImageTools is the tools of the block I/O helper image.
	CheckKeyBlockIOImageTools CheckKey = "blockio.image-tools"
	// CheckKeyBlockIODrivers is the device-mapper and loop drivers of the
	// engine kernel.
	CheckKeyBlockIODrivers CheckKey = "blockio.drivers"
	// CheckKeyBlockIOControlAccess is read and write access to the
	// device-mapper and loop control devices.
	CheckKeyBlockIOControlAccess CheckKey = "blockio.control-access"
	// CheckKeyBlockIOTargetLinear is the registered device-mapper linear
	// target.
	CheckKeyBlockIOTargetLinear CheckKey = "blockio.target.linear"
	// CheckKeyBlockIOTargetDelay is the registered device-mapper delay
	// target, of CapabilityBlockIODelay only.
	CheckKeyBlockIOTargetDelay CheckKey = "blockio.target.delay"
	// CheckKeyBlockIOTargetError is the registered device-mapper error
	// target, of CapabilityBlockIOEIO only.
	CheckKeyBlockIOTargetError CheckKey = "blockio.target.error"

	// CheckKeyNetworkHelperStart is the start of the netem helper in a
	// network namespace of its own with NET_ADMIN as its only capability, of
	// every network capability.
	CheckKeyNetworkHelperStart CheckKey = "network.helper-start"
	// CheckKeyNetworkNetAdmin is NET_ADMIN in the helper, of every network
	// capability.
	CheckKeyNetworkNetAdmin CheckKey = "network.net-admin"
	// CheckKeyNetworkNetem checks the bridge helper's sandbox identity and
	// a netem qdisc on its loopback for every network capability.
	CheckKeyNetworkNetem CheckKey = "network.netem"
	// CheckKeyNetworkRate is netem's rate and limit, of
	// CapabilityNetworkRate.
	CheckKeyNetworkRate CheckKey = "network.rate"
	// CheckKeyNetworkPacketFaults is netem's reorder, duplicate and corrupt
	// with their correlations, of CapabilityNetworkPacketFaults.
	CheckKeyNetworkPacketFaults CheckKey = "network.packet-faults"
	// CheckKeyNetworkPeers is the prio qdisc and a u32 filter, of
	// CapabilityNetworkPeers.
	CheckKeyNetworkPeers CheckKey = "network.peers"

	// CheckKeyZoneRouterStart is the start of a router-shaped helper with
	// the zone router's sysctls and no capability.
	CheckKeyZoneRouterStart CheckKey = "zone.router-start"
	// CheckKeyZoneRouteAgent is a route agent with NET_ADMIN only that runs
	// ip and changes a route in the router's namespace.
	CheckKeyZoneRouteAgent CheckKey = "zone.route-agent"

	// CheckKeyVolumeSubpath checks the effective Docker API against 1.45.
	CheckKeyVolumeSubpath CheckKey = "volume.subpath"
	// CheckKeyCPUCgroupV2 is the engine's cgroup v2.
	CheckKeyCPUCgroupV2 CheckKey = "cpu.cgroup-v2"
	// CheckKeyCPUCFSQuota is the engine's CFS bandwidth control.
	CheckKeyCPUCFSQuota CheckKey = "cpu.cfs-quota"
	// CheckKeyCPUController is a CPU-limited container's own cgroup v2
	// namespace with the cpu controller, its cpu.max and cpu.stat.
	CheckKeyCPUController CheckKey = "cpu.controller"
	// CheckKeyIOLimitController is the shared backing-device resolver and
	// live apply/readback/restoration of the helper's io.max keys.
	CheckKeyIOLimitController CheckKey = "io.controller"
	// CheckKeyMemoryController is the shared memory.high/max write/read/restore probe.
	CheckKeyMemoryController CheckKey = "memory.controller"

	// CheckKeyHostNetworkAddress is a host-network container's bind of the
	// host address on the Docker host.
	CheckKeyHostNetworkAddress CheckKey = "host-network.address"
	// CheckKeyHostNetworkReach is this process's connection to that
	// listener.
	CheckKeyHostNetworkReach CheckKey = "host-network.reach"

	// CheckKeyCaptureHelperStart is the start of the capture helper in a
	// network namespace of its own, as the image's user with NET_RAW only.
	CheckKeyCaptureHelperStart CheckKey = "capture.helper-start"
	// CheckKeyCaptureSandbox checks whether the engine reports a sandbox
	// identity for the running capture helper on a bridge.
	CheckKeyCaptureSandbox CheckKey = "capture.sandbox"
	// CheckKeyCaptureNetRaw is a capture that tcpdump opens on the helper's
	// loopback with NET_RAW.
	CheckKeyCaptureNetRaw CheckKey = "capture.net-raw"

	// CheckKeyIPv6Bridge is the creation of a dual-stack bridge.
	CheckKeyIPv6Bridge CheckKey = "ipv6.bridge"
	// CheckKeyIPv6Address is a global IPv6 address of a container on that
	// bridge, by the rule of the MON bootstrap.
	CheckKeyIPv6Address CheckKey = "ipv6.address"

	// CheckKeyImmutableObjectCacheHelperStart is the start of the helper
	// that probes the container filesystem.
	CheckKeyImmutableObjectCacheHelperStart CheckKey = "immutable-object-cache.helper-start"
	// CheckKeyImmutableObjectCacheCachePath is RENAME_NOREPLACE at the
	// default cache path.
	CheckKeyImmutableObjectCacheCachePath CheckKey = "immutable-object-cache.cache-path"
	// CheckKeyImmutableObjectCacheSocketDirectory is RENAME_NOREPLACE in the
	// directory of the default socket.
	CheckKeyImmutableObjectCacheSocketDirectory CheckKey = "immutable-object-cache.socket-directory"

	// CheckKeyKernelRBDHelperStart is the start of the helper with the
	// privileged configuration of a mapping's client container, which binds
	// the engine's /dev.
	CheckKeyKernelRBDHelperStart CheckKey = "kernel.rbd.helper-start"
	// CheckKeyKernelRBDDriver is the rbd driver that the engine kernel
	// registers, as a module or built in: its bus in sysfs. A fixture that
	// cannot confirm it fails with a kernelclient.GateError whose Key is
	// kernelclient.GateRBDDriver, this check's key; so do the other kernel
	// prerequisite checks below with their kernelclient.GateKey.
	CheckKeyKernelRBDDriver CheckKey = CheckKey(kernelclient.GateRBDDriver)
	// CheckKeyKernelRBDControl is write access to the bus control file that
	// rbd device map writes. The probe checks it and never writes it. Its
	// fixture key is kernelclient.GateRBDControl.
	CheckKeyKernelRBDControl CheckKey = CheckKey(kernelclient.GateRBDControl)
	// CheckKeyKernelRBDDevices is a devtmpfs at the helper's /dev, where
	// the kernel creates the device node of a mapping without udev. Its
	// fixture key is kernelclient.GateRBDDevices.
	CheckKeyKernelRBDDevices CheckKey = CheckKey(kernelclient.GateRBDDevices)
	// CheckKeyKernelRBDPrivileges is the helper's effective CAP_SYS_ADMIN
	// in the initial user namespace. Its fixture key is
	// kernelclient.GateRBDPrivileges.
	CheckKeyKernelRBDPrivileges CheckKey = CheckKey(kernelclient.GateRBDPrivileges)
	// CheckKeyKernelRBDFilesystem checks the selected filesystem registration.
	CheckKeyKernelRBDFilesystem CheckKey = "kernel.rbd.filesystem"
	// CheckKeyKernelRBDFormatter checks the fresh volume formatter image for its mkfs tool.
	CheckKeyKernelRBDFormatter CheckKey = "kernel.rbd.formatter"

	// CheckKeyKernelCephFSHelperStart is the start of the helper with the
	// privileged configuration of a mount's client container.
	CheckKeyKernelCephFSHelperStart CheckKey = "kernel.cephfs.helper-start"
	// CheckKeyKernelCephFSFilesystem is the ceph filesystem type that the
	// engine kernel registers, as a module or built in. Its fixture key is
	// kernelclient.GateCephFSFilesystem.
	CheckKeyKernelCephFSFilesystem CheckKey = CheckKey(kernelclient.GateCephFSFilesystem)
	// CheckKeyKernelCephFSPrivileges is the helper's effective CAP_SYS_ADMIN
	// in the initial user namespace. Its fixture key is
	// kernelclient.GateCephFSPrivileges.
	CheckKeyKernelCephFSPrivileges CheckKey = CheckKey(kernelclient.GateCephFSPrivileges)
)

// Source names the observation that concluded a check.
type Source string

const (
	// SourceEngineInfo is the engine's information.
	SourceEngineInfo Source = "engine-info"
	// SourceHelperStart is the start of a helper container or bridge.
	SourceHelperStart Source = "helper-start"
	// SourceHelperProbe is a probe run in a helper container, or from this
	// process to a helper.
	SourceHelperProbe Source = "helper-probe"
)

// Check is the result of one prerequisite check. Capabilities are the
// requested capabilities that depend on it. Reason and Guidance are fixed
// texts of this package; they hold no engine or host detail.
type Check struct {
	Key          CheckKey     `json:"key"`
	Capabilities []Capability `json:"capabilities"`
	State        State        `json:"state"`
	Kind         Kind         `json:"kind,omitempty"`
	Source       Source       `json:"source,omitempty"`
	Reason       string       `json:"reason,omitempty"`
	Guidance     string       `json:"guidance,omitempty"`
}

// Platform is an operating system and architecture.
type Platform struct {
	OS           string `json:"os"`
	Architecture string `json:"architecture"`
}

// EngineFacts are the allowlisted facts of the selected engine. An empty
// string or a nil pointer is unknown. Transport is the scheme of the engine
// endpoint (unix, npipe, tcp, ssh, http or https), never the endpoint itself.
// Desktop is set once the engine information was read: true when the engine
// reports Docker Desktop, false otherwise. Backend is wsl2 when the kernel
// reports a WSL 2 kernel. Rootless and UserNamespaces come from the engine's
// security options. CPUCFSQuota is whether the engine reports CFS bandwidth
// control, and StorageDriver the name of its storage driver.
type EngineFacts struct {
	// ClientAPI is the effective Docker API for a requested subpath check.
	ClientAPI       string `json:"client_api,omitempty"`
	Transport       string `json:"transport,omitempty"`
	ServerVersion   string `json:"server_version,omitempty"`
	OSType          string `json:"os_type,omitempty"`
	Architecture    string `json:"architecture,omitempty"`
	KernelVersion   string `json:"kernel_version,omitempty"`
	OperatingSystem string `json:"operating_system,omitempty"`
	CgroupVersion   string `json:"cgroup_version,omitempty"`
	CPUCFSQuota     *bool  `json:"cpu_cfs_quota,omitempty"`
	StorageDriver   string `json:"storage_driver,omitempty"`
	Desktop         *bool  `json:"desktop,omitempty"`
	Backend         string `json:"backend,omitempty"`
	Rootless        *bool  `json:"rootless,omitempty"`
	UserNamespaces  *bool  `json:"user_namespaces,omitempty"`
}

// HelperRun records one temporary resource of a LevelHelper call: a
// container, identified by ContainerID once the engine created it, or the
// bridge of CapabilityIPv6, identified by NetworkID. Name is the fixed name
// of the resource, such as blockio.helper or ipv6.bridge. Started means
// that it started, or for a bridge that it was created. Released means that
// its removal was confirmed; Cleanup is a fixed reason when it was not.
type HelperRun struct {
	Name        string `json:"name"`
	Started     bool   `json:"started"`
	ContainerID string `json:"container_id,omitempty"`
	NetworkID   string `json:"network_id,omitempty"`
	Released    bool   `json:"released"`
	Cleanup     string `json:"cleanup,omitempty"`
}

// Report is one JSON-serializable snapshot of an Observe call. Process is the
// platform of the calling Go process, which can differ from the engine's.
// Checks hold every check of the requested capabilities, in a stable order.
// Helpers hold the temporary resources of a LevelHelper call in the order
// they were created. A Report holds no endpoint, host name, address, port,
// path, credential, environment or raw engine or probe output, so it can be
// shared as it is.
type Report struct {
	SchemaVersion int          `json:"schema_version"`
	Level         Level        `json:"level"`
	Capabilities  []Capability `json:"capabilities"`
	Process       Platform     `json:"process"`
	Engine        EngineFacts  `json:"engine"`
	Checks        []Check      `json:"checks"`
	Helpers       []HelperRun  `json:"helpers,omitempty"`
	// RBD identifies the planned kernel RBD probe. The zero value means
	// no probe identity was recorded, including in older schema 1 reports.
	RBD RBDProbe `json:"rbd,omitzero"`
}

// Verdict folds the recorded checks for capability: StateUnavailable when a check it
// depends on is StateUnavailable, otherwise StateUnknown when one is
// StateUnknown or StateNotRun, otherwise StateObserved. A capability that was
// not requested is StateNotRun. Use Coverage to check whether a saved
// report includes the prerequisites of a particular operation.
//
//purpose:observation
func (r *Report) Verdict(capability Capability) State {
	if r == nil || !slices.Contains(r.Capabilities, capability) {
		return StateNotRun
	}
	verdict := StateObserved
	for _, check := range r.Checks {
		if !slices.Contains(check.Capabilities, capability) {
			continue
		}
		switch check.State {
		case StateUnavailable:
			return StateUnavailable
		case StateUnknown, StateNotRun:
			verdict = StateUnknown
		}
	}
	return verdict
}

// Lookup returns the check named key.
//
//purpose:observation
func (r *Report) Lookup(key CheckKey) (Check, bool) {
	if r == nil {
		return Check{}, false
	}
	for _, check := range r.Checks {
		if check.Key == key {
			return check, true
		}
	}
	return Check{}, false
}

func failure(kind error, format string, args ...any) error {
	return &ceph.OperationError{Kind: kind, Op: "preflight", Err: fmt.Errorf(format, args...)}
}

// Observe observes the prerequisites of the requested capabilities on the
// engine that testcontainers selects for this process, the one a fixture
// started next would use, before any fixture starts. It returns a report,
// also a partial one, with an error when an observation could not be made
// or a helper could not be removed. Every StateUnknown check that a failed
// observation left comes with such an error; a StateUnavailable or
// StateNotRun check does not, nor does the CheckKeyHostNetworkReach that a
// LevelInspect call leaves StateUnknown by design. A cancelled or expired
// ctx is kept in the error, which holds no engine detail. Observe gives its
// work a two-minute deadline; an earlier caller deadline takes precedence.
// Each call observes again: the effective environment can change between
// calls.
//
// The caller decides from Report.Verdict whether to fail, skip or go on, and
// owns logging, files and uploads of the report.
//
//purpose:observation
func Observe(ctx context.Context, request Request) (*Report, error) {
	return checker{}.check(ctx, request)
}

// checker holds the substitutes of Observe's engine and helpers.
type checker struct {
	// engine replaces the engine client in tests; nil uses testcontainers.
	//
	//testdouble:nil-default-hook
	engine func(context.Context) (engineClient, error)
	// probes replaces the containers and bridges of the helper level checks
	// in tests; nil uses testcontainers.
	//
	//testdouble:nil-default-hook
	probes func() prober
	// run replaces the checks of Run that ceph registers in tests; nil uses
	// ceph's.
	//
	//testdouble:nil-default-hook
	run func() runChecks
	// startDashboard replaces the cluster start of the Dashboard image check
	// in tests; nil uses startDashboardFixture.
	//
	//testdouble:nil-default-hook
	startDashboard func(ctx context.Context, request ImageRequest, hooks testcontainers.ContainerCustomizer) (dashboardFixture, error)
}

func (c checker) check(ctx context.Context, request Request) (*Report, error) {
	hooks := c.runChecks()
	if err := validate(&request, hooks); err != nil {
		return nil, err
	}
	fs, err := filesystemRequirements(request)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	report := &Report{
		SchemaVersion: SchemaVersion,
		Level:         request.Level,
		Capabilities:  append([]Capability{CapabilityEngine}, request.Capabilities...),
		Process:       Platform{OS: runtime.GOOS, Architecture: runtime.GOARCH},
	}
	report.Checks = plan(request.Capabilities)
	fs.plan(report)
	var errs []error
	engine, info, err := c.inspect(ctx, report)
	if engine != nil {
		defer func() { _ = engine.Close() }()
	}
	if err != nil {
		errs = append(errs, err)
	}
	if info {
		errs = append(errs, inspectLevel(report, request)...)
		if request.Level == LevelHelper {
			errs = append(errs, c.helperLevel(ctx, hooks, request, report, fs)...)
		}
	}
	notRun(report)
	return report, errors.Join(errs...)
}

func validate(request *Request, hooks runChecks) error {
	if request.Level == "" {
		request.Level = LevelInspect
	}
	if request.Level != LevelInspect && request.Level != LevelHelper {
		return failure(ceph.ErrInvalidRequest, "unknown level %q", request.Level)
	}
	seen := map[Capability]bool{}
	var requested []Capability
	for _, capability := range request.Capabilities {
		if capability == CapabilityEngine {
			continue
		}
		if !slices.Contains(capabilities, capability) {
			return failure(ceph.ErrInvalidRequest, "unknown capability %q", capability)
		}
		if seen[capability] {
			return failure(ceph.ErrInvalidRequest, "capability %q is requested twice", capability)
		}
		seen[capability] = true
		requested = append(requested, capability)
	}
	request.Capabilities = requested
	if err := validateImages(*request); err != nil {
		return err
	}
	if !seen[CapabilityHostNetwork] {
		if request.HostAddress != "" {
			return failure(ceph.ErrInvalidRequest, "a host address is used only by %s", CapabilityHostNetwork)
		}
		return nil
	}
	if request.HostAddress == "" {
		request.HostAddress = DefaultHostAddress
	}
	address, err := hooks.HostAddress(request.HostAddress)
	if err != nil {
		return failure(ceph.ErrInvalidRequest, "%w", err)
	}
	request.HostAddress = address
	return nil
}

// validateImages requires, at LevelHelper, the image of every requested
// capability that has one, and refuses an image that no requested
// capability uses at the request's level.
func validateImages(request Request) error {
	for _, name := range imageFields {
		used := request.Level == LevelHelper && slices.ContainsFunc(request.Capabilities, func(capability Capability) bool {
			return imageField(capability) == name
		})
		switch value := request.Images.field(name); {
		case used && value == "":
			return failure(ceph.ErrInvalidRequest, "a helper level call of these capabilities needs Images.%s", name)
		case !used && value != "":
			return failure(ceph.ErrInvalidRequest, "Images.%s is used only by a helper level call of a capability that runs it", name)
		}
	}
	return nil
}

func (r *Report) set(key CheckKey, state State, kind Kind, source Source, reason, guidance string) {
	for i := range r.Checks {
		if r.Checks[i].Key == key {
			r.Checks[i].State, r.Checks[i].Kind, r.Checks[i].Source = state, kind, source
			r.Checks[i].Reason, r.Checks[i].Guidance = reason, guidance
			return
		}
	}
}

func (r *Report) state(key CheckKey) State {
	check, _ := r.Lookup(key)
	return check.State
}

// inspectKeys are the checks that LevelInspect observes.
var inspectKeys = []CheckKey{CheckKeyEngineInfo, CheckKeyEngineOS, CheckKeyVolumeSubpath, CheckKeyCPUCgroupV2, CheckKeyCPUCFSQuota, CheckKeyHostNetworkReach}

// notRun gives every check that no observation reached its reason.
func notRun(r *Report) {
	for i := range r.Checks {
		check := &r.Checks[i]
		if check.State != "" {
			continue
		}
		check.State = StateNotRun
		switch {
		case r.Level == LevelInspect && !slices.Contains(inspectKeys, check.Key):
			check.Reason = "needs a helper level check"
		default:
			check.Reason = "a gate it depends on was not observed"
		}
	}
}

// interrupted reports whether ctx ended or err is a context error.
func interrupted(ctx context.Context, err error) bool {
	return ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// cause keeps ctx's error, or err's when it is a context error, and replaces
// any other error by a fixed text, so that no engine detail leaves Observe.
func cause(ctx context.Context, err error, kind error, text string) error {
	if !interrupted(ctx, err) {
		return failure(kind, "%s", text)
	}
	ctxErr := ctx.Err()
	switch {
	case ctxErr != nil:
	case errors.Is(err, context.Canceled):
		ctxErr = context.Canceled
	default:
		ctxErr = context.DeadlineExceeded
	}
	return fmt.Errorf("preflight: %s: %w", text, ctxErr)
}
