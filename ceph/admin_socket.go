package ceph

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"

	"github.com/containerd/errdefs"
	"github.com/google/uuid"
	"github.com/moby/moby/api/types/mount"
	"github.com/moby/moby/api/types/volume"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

const (
	runVolumeOwnerLabel = "org.testcontainers.ceph.run-owner"
	// adminSocketDir is the run directory that every MON, MGR, OSD and control
	// container shares through the run volume.
	adminSocketDir = "/var/run/ceph"
	// adminSocketSuffix ends the file name of every admin socket.
	adminSocketSuffix      = ".asok"
	adminSocketStdoutLimit = 16 << 20
	adminSocketStderrLimit = 64 << 10
)

// adminSocketPath is the admin socket of daemon (mon.a, mgr.x, osd.0) in the
// shared run directory.
func adminSocketPath(daemon string) string {
	return adminSocketDir + "/ceph-" + daemon + adminSocketSuffix
}

// runVolume is the Docker volume mounted at /var/run/ceph in every MON, MGR,
// OSD and control-plane container of one cluster. Daemons create their admin
// sockets there, so a container with the Ceph CLI can reach the socket of a
// daemon whatever its own image contains.
type runVolume struct {
	name      string
	owner     string
	removed   bool
	newClient func(context.Context) (dockerVolumeClient, error)
}

func newRunVolume() *runVolume {
	owner := uuid.NewString()
	return &runVolume{name: "tc-ceph-run-" + owner, owner: owner}
}

func (v *runVolume) client(ctx context.Context) (dockerVolumeClient, error) {
	if v.newClient != nil {
		return v.newClient(ctx)
	}
	return testcontainers.NewDockerClientWithOpts(ctx)
}

func (v *runVolume) create(ctx context.Context) (err error) {
	docker, err := v.client(ctx)
	if err != nil {
		return classifyDocker(ctx, err)
	}
	defer func() { err = errors.Join(err, classifyDocker(ctx, docker.Close())) }()
	labels := testcontainers.GenericLabels()
	labels[runVolumeOwnerLabel] = v.owner
	created, err := docker.VolumeCreate(ctx, mobycl.VolumeCreateOptions{Name: v.name, Driver: "local", Labels: labels})
	if err != nil {
		return fmt.Errorf("create Ceph run volume: %w", classifyDispatched(ctx, err))
	}
	return v.validate(created.Volume)
}

func (v *runVolume) validate(created volume.Volume) error {
	if created.Name != v.name || created.Driver != "local" || created.Labels[runVolumeOwnerLabel] != v.owner {
		return errors.New("ceph run volume identity or ownership differs")
	}
	return nil
}

// mount shares the run volume as the container's /var/run/ceph.
func (v *runVolume) mount() testcontainers.CustomizeRequestOption {
	return testcontainers.WithMounts(testcontainers.ContainerMount{
		Source: testcontainers.DockerVolumeMountSource{Name: v.name, VolumeOptions: &mount.VolumeOptions{
			Labels: maps.Clone(testcontainers.GenericLabels()),
		}},
		Target: testcontainers.ContainerMountTarget(adminSocketDir),
	})
}

// remove deletes the volume once no container uses it. A volume that is
// already gone counts as removed.
func (v *runVolume) remove(ctx context.Context) (err error) {
	if v.removed {
		return nil
	}
	docker, err := v.client(ctx)
	if err != nil {
		return classifyDocker(ctx, err)
	}
	defer func() { err = errors.Join(err, classifyDocker(ctx, docker.Close())) }()
	inspected, err := docker.VolumeInspect(ctx, v.name, mobycl.VolumeInspectOptions{})
	if errdefs.IsNotFound(err) {
		v.removed = true
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect Ceph run volume: %w", classifyDocker(ctx, err))
	}
	if err := v.validate(inspected.Volume); err != nil {
		return err
	}
	if _, err := docker.VolumeRemove(ctx, v.name, mobycl.VolumeRemoveOptions{}); err != nil && !errdefs.IsNotFound(err) {
		return fmt.Errorf("remove Ceph run volume: %w", classifyDispatched(ctx, err))
	}
	v.removed = true
	return nil
}

// adminSocket implements the AdminSocket method of the daemon handles.
// handle must be owned by c now; the checks run under the topology lock.
func (c *Container) adminSocket(ctx context.Context, handle daemonHandle, args ...string) ([]byte, error) {
	kind, id := handle.daemonRef()
	daemon := kind + "." + id
	return c.adminSocketWith(ctx, daemon, adminSocketTarget{handle: handle}, args...)
}

// adminSocketTarget selects a shared socket by handle or a local executor
// by a service ownership check. Both are resolved under c.mu.
type adminSocketTarget struct {
	handle daemonHandle
	local  func(context.Context) (testcontainers.Container, error)
}

func (c *Container) adminSocketWith(ctx context.Context, daemon string, target adminSocketTarget, args ...string) ([]byte, error) {
	if len(args) == 0 {
		return nil, invalidRequest("admin socket command is empty")
	}
	for _, arg := range args {
		if arg == "" || strings.ContainsRune(arg, 0) {
			return nil, invalidRequest("admin socket command words must be non-empty and contain no NUL")
		}
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	runCtx, cancelCommand := context.WithCancelCause(ctx)
	defer cancelCommand(nil)
	inv, err := c.admitAdminSocket(runCtx, daemon, target, cancelCommand)
	if err != nil {
		return nil, err
	}
	return c.runAdminSocketInvocation(runCtx, inv, daemon, args...)
}

// runAdminSocketInvocation settles the registered invocation or leaves its
// cleanup obligation in the cluster's registry.
func (c *Container) runAdminSocketInvocation(ctx context.Context, inv *nativeInvocation, daemon string, args ...string) ([]byte, error) {
	output, err := c.adminSocketCommand(ctx, inv.target, daemon, args...)
	marker, unconfirmed := supervised.Unconfirmed(err)
	var notStopped *supervised.NotStoppedError
	if unconfirmed && !errors.As(err, &notStopped) {
		inv.marker = marker
		if stopErr := inv.stop(context.WithoutCancel(ctx)); stopErr != nil {
			err = errors.Join(err, stopErr)
		} else {
			unconfirmed = false
		}
	}
	c.finishInvocation(inv, marker, unconfirmed)
	if unconfirmed {
		return output, &NativeCommandUnstoppedError{invocation: inv, err: safeNativeError(err)}
	}
	return output, err
}

// admitAdminSocket checks the handle and registers the invocation under the
// topology lock. Removal drains the registered invocation before it can reuse
// the daemon name. Running the command outside this lock permits concurrent
// commands and topology queries while a daemon is unresponsive.
func (c *Container) admitAdminSocket(ctx context.Context, daemon string, target adminSocketTarget, cancelCommand context.CancelCauseFunc) (*nativeInvocation, error) {
	if err := c.lockTopology(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if c.closed {
		return nil, errClusterTerminated
	}
	if target.local == nil {
		return c.admitAdminSocketLocked(ctx, target.handle, daemon, cancelCommand)
	}
	ctr, err := target.local(ctx)
	if err != nil {
		return nil, err
	}
	return c.registerAdminSocket(ctr, ctr.GetContainerID(), daemon, cancelCommand)
}

// admitAdminSocketLocked registers the command while the caller holds c.mu.
func (c *Container) admitAdminSocketLocked(ctx context.Context, handle daemonHandle, daemon string, cancelCommand context.CancelCauseFunc) (*nativeInvocation, error) {
	closed, shared, owned := c.closed, c.runDir.shared(), handle.ownedBy(c)
	switch {
	case closed:
		return nil, errClusterTerminated
	case !owned:
		return nil, invalid(fmt.Errorf("daemon %s is not owned by this cluster, or this handle is stale", daemon))
	case !shared:
		return nil, invalidRequest("this cluster has no shared run directory for admin sockets")
	}
	control, err := c.conn().controlContainer(ctx)
	if err != nil {
		return nil, fmt.Errorf("select admin socket control: %w", err)
	}
	return c.registerAdminSocket(control, handle.GetContainerID(), daemon, cancelCommand)
}

func (c *Container) registerAdminSocket(control testcontainers.Container, id, daemon string, cancelCommand context.CancelCauseFunc) (*nativeInvocation, error) {
	inv := newNativeInvocation(c, control, id, "admin socket", cancelCommand)
	if err := c.admitAdminSocketInvocation(inv, daemon); err != nil {
		return nil, err
	}
	return inv, nil
}

// admitAdminSocketInvocation registers inv, an admin socket command of
// daemon, unless Terminate closed admission or daemon's instance is fenced.
func (c *Container) admitAdminSocketInvocation(inv *nativeInvocation, daemon string) error {
	switch c.native.calls.admit(inv, nil) {
	case nativeRefusedClosed:
		return errClusterTerminated
	case nativeRefusedFenced:
		return invalidRequest("daemon %s is fenced for its removal or replacement", daemon)
	}
	return nil
}

// adminSocketCommand runs args on the admin socket of daemon, which the
// caller checked, in control: an error that supervised.Unconfirmed reports
// leaves the command possibly running there.
func (c *Container) adminSocketCommand(ctx context.Context, control testcontainers.Container, daemon string, args ...string) ([]byte, error) {
	socket := adminSocketPath(daemon)
	result, err := supervised.Command(ctx, control, "admin socket", c.settings.startupTimeout, adminSocketStdoutLimit, adminSocketStderrLimit,
		append([]string{"ceph", "--admin-daemon", socket}, args...)...)
	if err != nil {
		return nil, fmt.Errorf("admin socket of %s: %w", daemon, err)
	}
	if result.ExitCode != 0 {
		return result.Stdout, fmt.Errorf("admin socket of %s: %w", daemon, nativeFailure("ceph", result.ExitCode, nil, result.Stderr))
	}
	return result.Stdout, nil
}

func parseAdminSocketDaemon(daemon string) (kind, id string, err error) {
	refusal := invalid(fmt.Errorf("admin socket daemon %q must be mon.<name>, mgr.<name> or osd.<id>", daemon))
	kind, id, ok := strings.Cut(daemon, ".")
	if !ok {
		return "", "", refusal
	}
	switch kind {
	case "mon", "mgr":
		if validateDaemonName(kind, id) == nil {
			return kind, id, nil
		}
	case "osd":
		if n, err := strconv.Atoi(id); err == nil && n >= 0 && strconv.Itoa(n) == id {
			return kind, id, nil
		}
	}
	return "", "", refusal
}

// clearAdminSocket removes a socket file that a removed daemon of the same
// name left in the shared run directory, so the readiness check of a new
// daemon cannot pass on the old file. The caller holds c.mu.
func (c *Container) clearAdminSocket(ctx context.Context, daemon string) error {
	if !c.runDir.published() {
		return nil
	}
	control := c.conn().cliContainer()
	if control == nil {
		return errControlUnavailable
	}
	if _, err := command(ctx, control, "rm", "-f", adminSocketPath(daemon)); err != nil {
		return fmt.Errorf("clear admin socket of %s: %w", daemon, err)
	}
	return nil
}
