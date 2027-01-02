package ceph

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidence"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/hookreg"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/testcontainers/testcontainers-go"
)

// serviceHooks gives the rbd, cephfs and rgw packages the parts of a cluster
// that are not public API. Its methods are exported only so that
// internal/servicehook can call them through an interface; the type itself is
// unexported and never appears in the public packages.
type serviceHooks struct{}

func init() {
	hookreg.Service = serviceHooks{}
	clusterutil.Quiet = quiet
}

// AdminSocket runs in the daemon container selected by target under the cluster lock.
func (serviceHooks) AdminSocket(ctx context.Context, c *Container, daemon string, target func(context.Context) (testcontainers.Container, error), args ...string) ([]byte, error) {
	out, err := c.adminSocketWith(ctx, daemon, adminSocketTarget{local: target}, args...)
	var unstopped *NativeCommandUnstoppedError
	if err != nil && !errors.As(err, &unstopped) {
		if launch := nativeLaunchError("admin socket", daemon+" container", err); launch != nil {
			return out, launch
		}
	}
	return out, err
}

// AuthCommand runs a Cephx command with the admin identity and reports a
// failure by operation without the native output.
func (serviceHooks) AuthCommand(ctx context.Context, c *Container, operation string, args ...string) ([]byte, error) {
	return authStore{c.conn()}.clientCommand(ctx, operation, args...)
}

// BoundedClientCommand bounds both streams before transport. The caller
// holds topology admission, so use the already owned client directly.
func (serviceHooks) BoundedClientCommand(ctx context.Context, c *Container, limit int, args ...string) ([]byte, error) {
	target, err := c.featureClient().startedContainer(ctx)
	if err != nil {
		return nil, err
	}
	if err := admitControl(ctx, target); err != nil {
		return nil, err
	}
	label := args[0]
	report, err := c.invokeNative(ctx, target, "", label, nil, func(runCtx context.Context) (supervised.Report, error) {
		return supervised.Run(runCtx, target, label, c.settings.startupTimeout, limit, limit, args...)
	})
	if err != nil {
		return nil, err
	}
	if _, err := nativeCommandResult(label, report); err != nil {
		return nil, err
	}
	if report.ExitCode != 0 {
		return nil, nativeFailure(label, report.ExitCode, report.Stdout, report.Stderr)
	}
	return report.Stdout, nil
}

// CLI returns the container that runs Ceph CLI commands, or nil.
func (serviceHooks) CLI(c *Container) testcontainers.Container { return c.conn().cliContainer() }

// CephBefore reports whether the recorded Ceph release is older than major.
func (serviceHooks) CephBefore(c *Container, major int) bool { return c.cephBefore(major) }

// ClassifyExec classifies a failed Docker exec of a native command.
func (serviceHooks) ClassifyExec(ctx context.Context, err error) error {
	return classifyDispatched(ctx, err)
}

// ClientCommand runs a command in the cluster's started client container.
func (serviceHooks) ClientCommand(ctx context.Context, c *Container, args ...string) ([]byte, error) {
	target, err := c.featureClient().startedContainer(ctx)
	if err != nil {
		return nil, err
	}
	return command(ctx, target, args...)
}

// ClientConfirmed reports a client identity that c created and confirmed.
func (serviceHooks) ClientConfirmed(client *ClientConfig, c *Container) bool {
	return client.owner == c && client.created && client.ready
}

// ClientDeleted records through the auth ledger that a service deleted the
// client identity. The caller holds the cluster mutex.
func (serviceHooks) ClientDeleted(client *ClientConfig) {
	client.owner.authLedger().clientDeleted(client)
}

// ClientKeyring returns the keyring retrieved when the client was created.
func (serviceHooks) ClientKeyring(client *ClientConfig) []byte { return client.keyring }

// ClientRemoved reports a client identity known to be deleted.
func (serviceHooks) ClientRemoved(client *ClientConfig) bool { return client.removed }

// ClientSuccessor returns the confirmed replacement, if any, under the cluster mutex.
func (serviceHooks) ClientSuccessor(client *ClientConfig) *ClientConfig { return client.replacedBy }

// ClonePool returns a copy of config that shares no storage with it.
func (serviceHooks) ClonePool(config PoolConfig) PoolConfig { return clonePoolConfig(config) }

// Closed reports a terminated cluster.
func (serviceHooks) Closed(c *Container) bool { return c.closed }

// ClusterIdentity returns the FSID of the bootstrap configuration and whether
// the configuration and admin keyring were confirmed. The error is only ctx's.
func (serviceHooks) ClusterIdentity(ctx context.Context, c *Container) (string, bool, error) {
	identity, err := c.bootstrap.identity(ctx)
	if err != nil {
		return "", false, err
	}
	return identity.fsid, identity.err == nil && identity.confirmed, nil
}

// Command runs a CLI command in ctr and returns its standard output.
func (serviceHooks) Command(ctx context.Context, ctr testcontainers.Container, args ...string) ([]byte, error) {
	return command(ctx, ctr, args...)
}

// Counters reads the service's schema and values from one process.
func (serviceHooks) Counters(ctx context.Context, ctr testcontainers.Container, daemon, group string, run func(context.Context, ...string) ([]byte, error)) (CounterSnapshot, error) {
	return collectCounters(ctx, ctr, daemon, group, false, run)
}

// DeleteService forgets a service container. The caller holds the mutex.
func (serviceHooks) DeleteService(c *Container, name string) { c.members.roster.dropService(name) }

// DiagnosticHandle returns ctr, or nil when it is a typed nil.
func (serviceHooks) DiagnosticHandle(ctr testcontainers.Container) testcontainers.Container {
	return evidence.Handle(ctr)
}

// EffectiveConfig reads one option of the service daemon that admit returns.
// It calls admit before and after run and requires one unchanged process.
func (serviceHooks) EffectiveConfig(ctx context.Context, daemon, name string, admit func(context.Context) (testcontainers.Container, error), run func(context.Context) ([]byte, error)) (EffectiveConfig, error) {
	return readEffectiveConfig(ctx, daemon, name, func(ctx context.Context) (daemonProcess, error) {
		ctr, err := admit(ctx)
		if err != nil {
			return daemonProcess{}, err
		}
		return runningContainerProcess(ctx, ctr)
	}, run)
}

// Extension returns the per-cluster state a service package keeps under
// kind, storing the result of create on first use. It takes its own lock, so
// callers may or may not hold the cluster mutex.
func (serviceHooks) Extension(c *Container, kind string, create func() any) any {
	return c.extensions.getOrCreate(kind, create)
}

// FenceNative drains one instance with the cluster lock held.
func (serviceHooks) FenceNative(ctx context.Context, c *Container, containerID string) error {
	return c.native.fence(ctx, containerID)
}

// HostPortAttempts bounds retries after a host port conflict.
func (serviceHooks) HostPortAttempts() int { return hostPortAttempts }

// Invalid classifies a refused request from a service package.
func (serviceHooks) Invalid(err error) error { return newInvalid(err) }

// IsPortConflict reports a container that failed because its port was taken.
func (serviceHooks) IsPortConflict(ctx context.Context, ctr testcontainers.Container) bool {
	return isPortConflict(ctx, ctr)
}

// Lock and Unlock hold the cluster mutex that serializes fixture mutations.
func (serviceHooks) Lock(c *Container) { c.mu.Lock() }

// LockTopology holds the cluster mutex unless ctx ends first.
func (serviceHooks) LockTopology(ctx context.Context, c *Container) error { return c.lockTopology(ctx) }

// MonitorAddresses returns the bootstrap addresses of the monitors in quorum.
func (serviceHooks) MonitorAddresses(status QuorumStatus) (string, error) {
	return monitorBootstrapAddresses(status)
}

// NativeFailure describes a command that exited nonzero.
func (serviceHooks) NativeFailure(program string, code int, stdout, stderr []byte) error {
	return nativeFailure(program, code, stdout, stderr)
}

func (serviceHooks) NativeInputClaimed(input *NativeInput) bool { return input.claimed.Load() }

// NormalizePool validates a pool configuration and fills its defaults.
func (serviceHooks) NormalizePool(config PoolConfig) (PoolConfig, error) {
	return normalizePoolConfig(config)
}

// OnlyMissingHostResource reports an error that only says a container or
// network is already gone.
func (serviceHooks) OnlyMissingHostResource(err error) bool { return onlyMissingHostResource(err) }

// OverrideCommand runs a reversible Ceph write under its own completion
// bound. The caller records the result in the resource's mutation fence.
func (serviceHooks) OverrideCommand(ctx context.Context, c *Container, args ...string) error {
	return c.overrideCommand(ctx, args...)
}

// PerfCollection reads one exact named perf collection on the receiver.
func (serviceHooks) PerfCollection(ctx context.Context, ctr testcontainers.Container, daemon, group string, run func(context.Context, ...string) ([]byte, error)) (CounterSnapshot, error) {
	return collectCounterFormat(ctx, ctr, daemon, group, namedCounters, run)
}

// PoolMissing reports a RemovePool error for a name with nothing to remove.
func (serviceHooks) PoolMissing(err error) bool { return errors.Is(err, errPoolMissing) }

// PoolPlacementDomains counts the owned OSD placement domains that config
// can use. The caller holds the cluster mutex.
func (serviceHooks) PoolPlacementDomains(c *Container, config PoolConfig) int {
	return c.fleet.osdHandles.placementDomains(config)
}

// PoolPolicyReady reports whether the cluster's pool policy accepts changes.
// The caller holds the cluster mutex.
func (serviceHooks) PoolPolicyReady(c *Container) error { return c.poolPolicyReady() }

// PoolStates reads the native pool map. The caller holds the cluster mutex.
func (serviceHooks) PoolStates(ctx context.Context, c *Container) ([]PoolState, error) {
	return poolCatalog{c.conn()}.states(ctx)
}

// RemovePool removes the resources of a CreatePool result under the cluster
// mutex. A pool of the same name that the fixture did not create stays.
func (serviceHooks) RemovePool(ctx context.Context, c *Container, pool *Pool) error {
	return c.removeServicePool(ctx, pool)
}

// ReserveHostPorts reserves count host ports that the cluster tracks until
// release is called or the cluster terminates.
func (serviceHooks) ReserveHostPorts(ctx context.Context, c *Container, count int) ([]int, func(context.Context) error, error) {
	lease, err := c.reserveTrackedHostPorts(ctx, count)
	if err != nil {
		return nil, nil, err
	}
	return lease.Ports, lease.Release, nil
}

// ResolvePool applies the cluster's pool defaults: CRUSH root, replicas and
// minimum size.
func (serviceHooks) ResolvePool(c *Container, config PoolConfig) PoolConfig {
	return resolvePoolDefaults(c.settings, config)
}

// RunOwnedRoleCommand runs argv in target, a container of c that the caller
// admitted while it holds the cluster mutex, under the process supervisor with
// limit seconds (0 for none). The invocation is tracked like a
// RunNativeCommand's: when ctx ends first, the command is stopped before
// RunOwnedRoleCommand returns, and a stop that cannot be confirmed returns a
// NativeCommandUnstoppedError, whose Stop and Terminate retry it. Terminate
// cancels a running call. label names the command in errors. A nil c runs a
// command in a container that no cluster owns: nothing tracks it, so only the
// error's Stop retries an unconfirmed stop.
func (serviceHooks) RunOwnedRoleCommand(ctx context.Context, c *Container, target testcontainers.Container, label string, limit, stdoutLimit int, argv ...string) (supervised.Report, error) {
	return c.invokeNative(ctx, target, "", label, nil, func(runCtx context.Context) (supervised.Report, error) {
		return supervised.RunRoleCommand(runCtx, target, label, limit, stdoutLimit, argv...)
	})
}

// ScriptFile returns an embedded bootstrap script as a container file.
func (serviceHooks) ScriptFile(name string) testcontainers.ContainerFile { return scriptFile(name) }

// Service returns the named service container the cluster owns, or nil. The
// caller holds the cluster mutex.
func (serviceHooks) Service(c *Container, name string) testcontainers.Container {
	return c.members.roster.service(name)
}

// ServiceBootstrap returns the Run option that records a service bootstrap.
func (serviceHooks) ServiceBootstrap(kind string, fallback bool, build func() (serviceBootstrap, error)) Option {
	return withServiceBootstrap(kind, fallback, build)
}

// ServiceImage returns the image selected for an image role: client, rbd-aux,
// essential, rgw or cephfs.
func (serviceHooks) ServiceImage(c *Container, role string) string {
	switch role {
	case "client":
		return c.staticFacts().Images.Client
	case "rbd-aux":
		return c.staticFacts().Images.RBDAux
	case "essential":
		return c.staticFacts().Images.Essential
	case "rgw":
		return c.staticFacts().Images.RGW
	case "cephfs":
		return c.staticFacts().Images.CephFS
	}
	return ""
}

// SettleClient settles the client's identity and refuses a descriptor that is
// not its current one. A descriptor of an identity that the service deleted
// is only settled, for the service's own reconciliation. The caller holds the
// cluster mutex, so the startup timeout bounds the call.
func (serviceHooks) SettleClient(ctx context.Context, c *Container, client *ClientConfig) error {
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	if err := c.authLedger().settleClient(ctx, client.name); err != nil {
		return err
	}
	if client.removed {
		return nil
	}
	return c.authLedger().checkCurrentClient(client)
}

// StartService starts a service container on the cluster's networks and
// records it for termination. It takes the cluster mutex itself.
func (serviceHooks) StartService(ctx context.Context, c *Container, name, image string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
	return c.startService(ctx, name, image, opts...)
}

// StartupContext returns err, a failed start of the container ctr of target,
// as a *StartupFailure with what Docker reports of the container.
func (serviceHooks) StartupContext(ctx context.Context, target string, ctr testcontainers.Container, err error) error {
	return withStartupContext(ctx, "", err, startupTarget{target, ctr})
}

// StartupTimeout bounds one fixture operation.
func (serviceHooks) StartupTimeout(c *Container) time.Duration { return c.settings.startupTimeout }

// Topology preserves the origin of otherwise replaceable options during
// resolution. Only the internal document reader supplies these options.
func (serviceHooks) Topology(root string, opts []Option, raw []testcontainers.ContainerCustomizer) (testcontainers.ContainerCustomizer, error) {
	// Only top-level settings reach resolveOptions. Nesting these carriers
	// would run their Customize methods without applying their settings.
	for i, c := range raw {
		switch c.(type) {
		case Option, topologyOption:
			return nil, fmt.Errorf("%s.Customizers[%d]: expected a container customizer", root, i)
		}
	}
	return topologyOption{raw: raw, settings: func(o *options) error {
		o.readingTopology = true
		defer func() { o.readingTopology = false }()
		for _, opt := range opts {
			if err := opt(o); err != nil {
				return fmt.Errorf("cluster configuration: %w", err)
			}
		}
		return nil
	}}, nil
}

func (serviceHooks) Unlock(c *Container) { c.mu.Unlock() }

// UserConfig applies embedded ceph.conf text with the normal file checks.
func (serviceHooks) UserConfig(text string) Option {
	return func(o *options) error { return o.applyUserConfig([]byte(text)) }
}
