// Package servicehook gives the rbd, cephfs and rgw packages the parts of a
// ceph.Container that are not public API, such as its mutex and Run-time
// provisioning. Package ceph registers them in internal/hookreg when it is
// initialized.
package servicehook

import (
	"context"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/hookreg"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/testcontainers/testcontainers-go"
)

// Bootstrap is the provisioning a service adds to Run: pools created and
// validated with the initial pools, validation of its own configuration, and
// a start step after the initial pools exist. Bootstraps of one Kind replace
// each other; Order sorts the start steps (RBD pools, filesystems, gateways).
// resolve applies the cluster's pool defaults and validate checks a pool
// against the initial layout and the names already in use.
type Bootstrap = interface {
	Kind() string
	Order() int
	InitialPools() []ceph.PoolConfig
	NeedsManagers() bool
	MGRModules() []string
	Prepare(resolve func(ceph.PoolConfig) ceph.PoolConfig, validate func(ceph.PoolConfig) error) error
	Start(ctx context.Context, c *ceph.Container) error
}

type hooks interface {
	AdminSocket(ctx context.Context, c *ceph.Container, daemon string, target func(context.Context) (testcontainers.Container, error), args ...string) ([]byte, error)
	AuthCommand(ctx context.Context, c *ceph.Container, operation string, args ...string) ([]byte, error)
	BoundedClientCommand(ctx context.Context, c *ceph.Container, limit int, args ...string) ([]byte, error)
	CLI(c *ceph.Container) testcontainers.Container
	CephBefore(c *ceph.Container, major int) bool
	CephFSImage(c *ceph.Container) string
	ClassifyExec(ctx context.Context, err error) error
	ClientCommand(ctx context.Context, c *ceph.Container, args ...string) ([]byte, error)
	ClientConfirmed(client *ceph.ClientConfig, c *ceph.Container) bool
	ClientDeleted(client *ceph.ClientConfig)
	ClientKeyring(client *ceph.ClientConfig) []byte
	ClientRemoved(client *ceph.ClientConfig) bool
	ClientSuccessor(client *ceph.ClientConfig) *ceph.ClientConfig
	ClonePool(config ceph.PoolConfig) ceph.PoolConfig
	Closed(c *ceph.Container) bool
	ClusterIdentity(ctx context.Context, c *ceph.Container) (string, bool, error)
	Command(ctx context.Context, ctr testcontainers.Container, args ...string) ([]byte, error)
	Counters(ctx context.Context, ctr testcontainers.Container, daemon, group string, run func(context.Context, ...string) ([]byte, error)) (ceph.CounterSnapshot, error)
	DeleteService(c *ceph.Container, name string)
	DiagnosticHandle(ctr testcontainers.Container) testcontainers.Container
	EffectiveConfig(ctx context.Context, daemon, name string, admit func(context.Context) (testcontainers.Container, error), run func(context.Context) ([]byte, error)) (ceph.EffectiveConfig, error)
	Extension(c *ceph.Container, kind string, create func() any) any
	FenceNative(ctx context.Context, c *ceph.Container, containerID string) error
	HostPortAttempts() int
	Invalid(error) error
	IsPortConflict(ctx context.Context, ctr testcontainers.Container) bool
	Lock(c *ceph.Container)
	LockTopology(ctx context.Context, c *ceph.Container) error
	ManagerPeer(context.Context, *ceph.Container, *ceph.Container, string, bool) error
	MonitorAddresses(status ceph.QuorumStatus) (string, error)
	NativeFailure(program string, code int, stdout, stderr []byte) error
	NativeInputClaimed(input *ceph.NativeInput) bool
	NormalizePool(config ceph.PoolConfig) (ceph.PoolConfig, error)
	OnlyMissingHostResource(err error) bool
	OverrideCommand(ctx context.Context, c *ceph.Container, args ...string) error
	PerfCollection(ctx context.Context, ctr testcontainers.Container, daemon, group string, run func(context.Context, ...string) ([]byte, error)) (ceph.CounterSnapshot, error)
	PoolMissing(err error) bool
	PoolPlacementDomains(c *ceph.Container, config ceph.PoolConfig) int
	PoolPolicyReady(c *ceph.Container) error
	PoolStates(ctx context.Context, c *ceph.Container) ([]ceph.PoolState, error)
	RGWImage(c *ceph.Container) string
	RemovePool(ctx context.Context, c *ceph.Container, pool *ceph.Pool) error
	Replication(*ceph.Container, *ceph.Container, bool) testcontainers.CustomizeRequestOption
	ReserveHostPorts(ctx context.Context, c *ceph.Container, count int) ([]int, func(context.Context) error, error)
	ResolvePool(c *ceph.Container, config ceph.PoolConfig) ceph.PoolConfig
	RunOwnedRoleCommand(ctx context.Context, c *ceph.Container, target testcontainers.Container, label string, limit, stdoutLimit int, argv ...string) (supervised.Report, error)
	ScriptFile(name string) testcontainers.ContainerFile
	Service(c *ceph.Container, name string) testcontainers.Container
	ServiceBootstrap(kind string, fallback bool, build func() (Bootstrap, error)) ceph.Option
	SettleClient(ctx context.Context, c *ceph.Container, client *ceph.ClientConfig) error
	StartService(ctx context.Context, c *ceph.Container, name, image string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error)
	StartupContext(ctx context.Context, target string, ctr testcontainers.Container, err error) error
	StartupTimeout(c *ceph.Container) time.Duration
	Topology(string, []ceph.Option, []testcontainers.ContainerCustomizer) (testcontainers.ContainerCustomizer, error)
	Unlock(c *ceph.Container)
	UserConfig(string) ceph.Option
}

func get() hooks {
	h, ok := hookreg.Service.(hooks)
	if !ok {
		panic("servicehook: package ceph did not register its hooks")
	}
	return h
}

// AdminSocket runs in the daemon container selected by target under the cluster lock.
func AdminSocket(ctx context.Context, c *ceph.Container, daemon string, target func(context.Context) (testcontainers.Container, error), args ...string) ([]byte, error) {
	return get().AdminSocket(ctx, c, daemon, target, args...)
}

// AuthCommand runs a Cephx command with the admin identity and reports a
// failure by operation without the native output.
func AuthCommand(ctx context.Context, c *ceph.Container, operation string, args ...string) ([]byte, error) {
	return get().AuthCommand(ctx, c, operation, args...)
}

// BoundedClientCommand supervises a client command and rejects incomplete output.
func BoundedClientCommand(ctx context.Context, c *ceph.Container, limit int, args ...string) ([]byte, error) {
	return get().BoundedClientCommand(ctx, c, limit, args...)
}

// CLI returns the container that runs Ceph CLI commands, or nil.
func CLI(c *ceph.Container) testcontainers.Container { return get().CLI(c) }

// CephBefore reports whether the recorded Ceph release is older than major. A
// nil c and an unknown version keep the command forms of the default image.
func CephBefore(c *ceph.Container, major int) bool {
	return c != nil && get().CephBefore(c, major)
}

// CephFSImage returns the image that the cluster runs its MDS containers from.
func CephFSImage(c *ceph.Container) string { return get().CephFSImage(c) }

// ClassifyExec classifies a failed Docker exec of a native command as the
// module's own commands do: matching ctx's error when ctx ended, unclassified
// for a container that is gone or stopped, since the command may have run,
// and the engine's failure otherwise.
func ClassifyExec(ctx context.Context, err error) error { return get().ClassifyExec(ctx, err) }

// ClientCommand executes feature tools in the selected toolkit runtime.
func ClientCommand(ctx context.Context, c *ceph.Container, args ...string) ([]byte, error) {
	return get().ClientCommand(ctx, c, args...)
}

// ClientConfirmed reports a client identity that c created and confirmed.
func ClientConfirmed(client *ceph.ClientConfig, c *ceph.Container) bool {
	return get().ClientConfirmed(client, c)
}

// ClientDeleted records that a service deleted the client identity. The
// caller holds the cluster mutex.
func ClientDeleted(client *ceph.ClientConfig) { get().ClientDeleted(client) }

// ClientKeyring returns the keyring retrieved when the client was created.
func ClientKeyring(client *ceph.ClientConfig) []byte { return get().ClientKeyring(client) }

// ClientRemoved reports a client identity known to be deleted.
func ClientRemoved(client *ceph.ClientConfig) bool { return get().ClientRemoved(client) }

// ClientSuccessor returns the confirmed replacement, if any, under the cluster mutex.
func ClientSuccessor(client *ceph.ClientConfig) *ceph.ClientConfig {
	return get().ClientSuccessor(client)
}

// ClonePool returns a copy of config that shares no storage with it, so a
// service never aliases a pool configuration that ceph clones.
func ClonePool(config ceph.PoolConfig) ceph.PoolConfig { return get().ClonePool(config) }

// Closed reports a terminated cluster.
func Closed(c *ceph.Container) bool { return get().Closed(c) }

// ClusterIdentity returns the FSID of the bootstrap configuration and whether
// the configuration and admin keyring were confirmed. The error is only ctx's.
func ClusterIdentity(ctx context.Context, c *ceph.Container) (string, bool, error) {
	return get().ClusterIdentity(ctx, c)
}

// Command runs a CLI command in ctr and returns its standard output.
func Command(ctx context.Context, ctr testcontainers.Container, args ...string) ([]byte, error) {
	return get().Command(ctx, ctr, args...)
}

// Counters brackets the service's native schema and dump commands with process checks.
func Counters(ctx context.Context, ctr testcontainers.Container, daemon, group string, run func(context.Context, ...string) ([]byte, error)) (ceph.CounterSnapshot, error) {
	return get().Counters(ctx, ctr, daemon, group, run)
}

// DeleteService forgets a service container. The caller holds the mutex.
func DeleteService(c *ceph.Container, name string) { get().DeleteService(c, name) }

// DiagnosticHandle returns ctr, or nil when it is a typed nil.
func DiagnosticHandle(ctr testcontainers.Container) testcontainers.Container {
	return get().DiagnosticHandle(ctr)
}

// EffectiveConfig brackets run, a config get of name on the service daemon's
// admin socket, with two calls of admit, which returns the daemon's container
// while the cluster still owns it.
func EffectiveConfig(ctx context.Context, daemon, name string, admit func(context.Context) (testcontainers.Container, error), run func(context.Context) ([]byte, error)) (ceph.EffectiveConfig, error) {
	return get().EffectiveConfig(ctx, daemon, name, admit, run)
}

// Extension returns the per-cluster state a service package keeps under
// kind, storing the result of create on first use. It takes its own lock, so
// callers may or may not hold the cluster mutex.
func Extension(c *ceph.Container, kind string, create func() any) any {
	return get().Extension(c, kind, create)
}

// FenceNative drains one instance with the cluster lock held.
func FenceNative(ctx context.Context, c *ceph.Container, containerID string) error {
	return get().FenceNative(ctx, c, containerID)
}

// HostPortAttempts bounds retries after a host port conflict.
func HostPortAttempts() int { return get().HostPortAttempts() }

// Invalid classifies a refused service request without losing its cause.
func Invalid(err error) error { return get().Invalid(err) }

// IsPortConflict reports a container that failed because its port was taken.
func IsPortConflict(ctx context.Context, ctr testcontainers.Container) bool {
	return get().IsPortConflict(ctx, ctr)
}

// Lock holds the cluster mutex that serializes fixture mutations.
func Lock(c *ceph.Container) { get().Lock(c) }

// LockTopology holds the cluster mutex unless ctx ends first.
func LockTopology(ctx context.Context, c *ceph.Container) error { return get().LockTopology(ctx, c) }

// ManagerPeer tracks the extra validation endpoint of a CephFS manager.
func ManagerPeer(ctx context.Context, home, peer *ceph.Container, id string, attach bool) error {
	return get().ManagerPeer(ctx, home, peer, id, attach)
}

// MonitorAddresses returns the bootstrap addresses of the monitors in quorum.
func MonitorAddresses(status ceph.QuorumStatus) (string, error) {
	return get().MonitorAddresses(status)
}

// NativeFailure describes a command that exited nonzero, as the module's own
// commands do: a *ceph.NativeFailure read from its error output, or from its
// standard output when stdout is not nil and it wrote no error output.
func NativeFailure(program string, code int, stdout, stderr []byte) error {
	return get().NativeFailure(program, code, stdout, stderr)
}

// NativeInputClaimed reports whether command admission took a fresh input.
// A claim allows dispatch but does not establish that the command ran.
func NativeInputClaimed(input *ceph.NativeInput) bool { return get().NativeInputClaimed(input) }

// NormalizePool validates a pool configuration and fills its defaults.
func NormalizePool(config ceph.PoolConfig) (ceph.PoolConfig, error) {
	return get().NormalizePool(config)
}

// OnlyMissingHostResource reports an error that only says a container or
// network is already gone.
func OnlyMissingHostResource(err error) bool { return get().OnlyMissingHostResource(err) }

// OverrideCommand runs a reversible Ceph write under its own completion
// bound. The caller records the result in the resource's mutation fence.
func OverrideCommand(ctx context.Context, c *ceph.Container, args ...string) error {
	return get().OverrideCommand(ctx, c, args...)
}

// PerfCollection reads one exact named perf collection on the receiver.
func PerfCollection(ctx context.Context, ctr testcontainers.Container, daemon, group string, run func(context.Context, ...string) ([]byte, error)) (ceph.CounterSnapshot, error) {
	return get().PerfCollection(ctx, ctr, daemon, group, run)
}

// PoolMissing reports a RemovePool error for a name with nothing to remove.
func PoolMissing(err error) bool { return get().PoolMissing(err) }

// PoolPlacementDomains counts the owned OSD placement domains that config
// can use. The caller holds the cluster mutex.
func PoolPlacementDomains(c *ceph.Container, config ceph.PoolConfig) int {
	return get().PoolPlacementDomains(c, config)
}

// PoolPolicyReady reports whether the cluster's pool policy accepts changes.
// The caller holds the cluster mutex.
func PoolPolicyReady(c *ceph.Container) error { return get().PoolPolicyReady(c) }

// PoolStates reads the native pool map. The caller holds the cluster mutex.
func PoolStates(ctx context.Context, c *ceph.Container) ([]ceph.PoolState, error) {
	return get().PoolStates(ctx, c)
}

// RGWImage returns the image that the cluster runs its RGW containers from.
func RGWImage(c *ceph.Container) string { return get().RGWImage(c) }

// RemovePool removes the resources of a CreatePool result under the cluster mutex.
func RemovePool(ctx context.Context, c *ceph.Container, pool *ceph.Pool) error {
	return get().RemovePool(ctx, c, pool)
}

// Replication places an internal client or a resident mirror daemon.
func Replication(home, peer *ceph.Container, daemon bool) testcontainers.CustomizeRequestOption {
	return get().Replication(home, peer, daemon)
}

// ReserveHostPorts reserves count host ports that the cluster tracks until
// release is called or the cluster terminates.
func ReserveHostPorts(ctx context.Context, c *ceph.Container, count int) ([]int, func(context.Context) error, error) {
	return get().ReserveHostPorts(ctx, c, count)
}

// ResolvePool applies the cluster's pool defaults: CRUSH root, replicas and
// minimum size.
func ResolvePool(c *ceph.Container, config ceph.PoolConfig) ceph.PoolConfig {
	return get().ResolvePool(c, config)
}

// RunOwnedRoleCommand runs argv in target, a container of c that the caller
// admitted while it held the cluster mutex, under the process supervisor with
// limit seconds (0 for none), keeping at most stdoutLimit bytes of its
// standard output (0 for all) as supervised.RunRoleCommand does, and tracks
// it until it is known to have ended: when ctx ends first the command is
// stopped before RunOwnedRoleCommand returns, and a stop that cannot be confirmed
// returns a *ceph.NativeCommandUnstoppedError. A nil c runs it in a container
// that no cluster owns: only the error's Stop retries an unconfirmed stop.
func RunOwnedRoleCommand(ctx context.Context, c *ceph.Container, target testcontainers.Container, label string, limit, stdoutLimit int, argv ...string) (supervised.Report, error) {
	return get().RunOwnedRoleCommand(ctx, c, target, label, limit, stdoutLimit, argv...)
}

// ScriptFile returns an embedded bootstrap script as a container file.
func ScriptFile(name string) testcontainers.ContainerFile { return get().ScriptFile(name) }

// Service returns the named service container the cluster owns, or nil. The
// caller holds the cluster mutex.
func Service(c *ceph.Container, name string) testcontainers.Container { return get().Service(c, name) }

// SettleClient makes sure that no earlier auth command of the module for the
// client's identity can still change it, and refuses a descriptor whose key
// was replaced or whose identity has a change that is not resolved. The
// caller holds the cluster mutex.
func SettleClient(ctx context.Context, c *ceph.Container, client *ceph.ClientConfig) error {
	return get().SettleClient(ctx, c, client)
}

// StartService starts a service container on the cluster's networks and
// records it for termination. It takes the cluster mutex itself.
func StartService(ctx context.Context, c *ceph.Container, name, image string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
	return get().StartService(ctx, c, name, image, opts...)
}

// StartupContext returns err, a failed start of the container ctr of
// target (nil when none was created), as a *ceph.StartupFailure with what
// Docker reports of the container; nil for a nil err.
func StartupContext(ctx context.Context, target string, ctr testcontainers.Container, err error) error {
	return get().StartupContext(ctx, target, ctr, err)
}

// StartupTimeout bounds one fixture operation.
func StartupTimeout(c *ceph.Container) time.Duration { return get().StartupTimeout(c) }

// Topology marks a sequence of ordinary options as document settings.
func Topology(root string, opts []ceph.Option, raw []testcontainers.ContainerCustomizer) (testcontainers.ContainerCustomizer, error) {
	return get().Topology(root, opts, raw)
}

// Unlock releases the cluster mutex.
func Unlock(c *ceph.Container) { get().Unlock(c) }

// UserConfig carries native configuration supplied as text.
func UserConfig(text string) ceph.Option { return get().UserConfig(text) }

// WithBootstrap returns the Run option that records the bootstrap build
// returns. A fallback applies only when no bootstrap of its kind was given.
func WithBootstrap(kind string, fallback bool, build func() (Bootstrap, error)) ceph.Option {
	return get().ServiceBootstrap(kind, fallback, build)
}
