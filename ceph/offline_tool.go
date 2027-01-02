package ceph

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
	"github.com/google/uuid"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	mobycl "github.com/moby/moby/client"
	"github.com/moby/moby/client/pkg/versions"
	"github.com/testcontainers/testcontainers-go"
)

const (
	offlineToolOwnerLabel = "org.testcontainers.ceph.offline-tool"
	offlineToolConfig     = "/etc/ceph/ceph.conf"
	// offlineToolCloseTimeout bounds one removal of a tool container.
	offlineToolCloseTimeout = time.Minute
)

// offlineStoreTool is an attachment, including an incomplete creation. Its
// owner publishes it before start and serializes all access with Container.mu.
// Creation never starts the container: a lost create reply cannot leave an
// untracked tool writer. Only a returned handle is ever started.
type offlineStoreTool struct {
	workspace                    offlineWorkspace
	rocksDB                      []byte
	cluster                      *Container
	invocation                   *nativeInvocation
	container                    testcontainers.Container
	name, owner, started, marker string
	ready                        bool
}

func newOfflineStoreTool() *offlineStoreTool {
	owner := uuid.NewString()
	return &offlineStoreTool{name: "tc-ceph-offline-" + owner, owner: owner}
}

func checkOSDToolMount(ctx context.Context) error {
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return fmt.Errorf("connect to Docker for offline OSD mount: %w", err)
	}
	defer func() { _ = docker.Close() }()
	return checkVolumeSubpath(ctx, docker.Client)
}

func checkVolumeSubpath(ctx context.Context, docker *mobycl.Client) error {
	// Testcontainers may serve Info from its cache. Negotiate on this client
	// without overriding a fixed DOCKER_API_VERSION.
	if _, err := docker.Ping(ctx, mobycl.PingOptions{NegotiateAPIVersion: true}); err != nil {
		return fmt.Errorf("negotiate Docker API for offline OSD mount: %w", err)
	}
	if v := docker.ClientVersion(); versions.LessThan(v, "1.45") {
		return fmt.Errorf("offline OSD VolumeOptions.Subpath requires Docker API 1.45 or newer; effective client API is %s (check DOCKER_API_VERSION)", v)
	}
	return nil
}

// start runs while the caller holds c.mu.
func (t *offlineStoreTool) start(ctx context.Context, c *Container, image, volume, subpath, mountPath string) error {
	t.cluster = c
	if w := t.workspace.generation; w != nil {
		w.users[t] = true
	}
	var files []testcontainers.ContainerFile
	env := map[string]string{}
	if len(t.rocksDB) > 0 {
		files = append(files, textFile(offlineToolConfig, t.rocksDB, 0o600))
		// ceph-bluestore-tool without -i ignores the default configuration
		// path but still reads the file that CEPH_CONF names.
		env["CEPH_CONF"] = offlineToolConfig
	}
	ctr, err := runContainer(ctx, image, testcontainers.WithFiles(files...), testcontainers.WithEnv(env), WithIdleEntrypoint(), testcontainers.WithNoStart(),
		testcontainers.WithName(t.name), c.startup.ownedLabel(),
		testcontainers.WithLabels(map[string]string{offlineToolOwnerLabel: t.owner}),
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) {
			h.NetworkMode = "none"
			h.Mounts = append(h.Mounts, mount.Mount{Type: mount.TypeVolume, Source: volume, Target: mountPath,
				VolumeOptions: &mount.VolumeOptions{NoCopy: true, Subpath: subpath}})
			if t.workspace.dir != "" {
				h.Mounts = append(h.Mounts, mount.Mount{Type: mount.TypeVolume, Source: t.workspace.volume, Target: "/work", VolumeOptions: &mount.VolumeOptions{NoCopy: true, Subpath: t.workspace.dir}})
			}
		}))
	t.container = ctr
	if err != nil {
		return fmt.Errorf("create offline store tool: %w", err)
	}
	if ctr == nil {
		return errors.New("offline store tool was not returned")
	}
	if err := ctr.Start(ctx); err != nil {
		return fmt.Errorf("start offline store tool: %w", classifyDispatched(ctx, err))
	}
	state, err := ctr.State(ctx)
	if err != nil {
		return fmt.Errorf("inspect offline store tool: %w", classifyDispatched(ctx, err))
	}
	if state == nil || !state.Running || state.StartedAt == "" {
		return errors.New("offline store tool has no running identity")
	}
	t.started, t.ready = state.StartedAt, true
	return nil
}

func (t *offlineStoreTool) check(ctx context.Context) error {
	if !t.ready || t.container == nil {
		return invalidRequest("offline store tool startup is incomplete; close it before retrying")
	}
	state, err := t.container.State(ctx)
	if err != nil {
		return classifyDocker(ctx, err)
	}
	if state == nil || !state.Running || state.Paused || state.StartedAt != t.started {
		return invalidRequest("offline store tool stopped, paused or changed; close it before retrying")
	}
	if t.marker != "" {
		return invalidRequest("an offline command may still run; close the offline tool")
	}
	return ctx.Err()
}

func (t *offlineStoreTool) run(ctx context.Context, command NativeCommand) (NativeCommandResult, error) {
	label, err := validateNativeCommand(command)
	if err != nil {
		return NativeCommandResult{}, invalid(err)
	}
	if err := t.check(ctx); err != nil {
		return NativeCommandResult{}, err
	}
	runCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	inv := newNativeInvocation(t.cluster, t.container, t.container.GetContainerID(), label, cancel)
	var claim func() bool
	if command.Input != nil {
		claim = func() bool { return command.Input.claimed.CompareAndSwap(false, true) }
	}
	switch t.cluster.native.calls.admit(inv, claim) {
	case nativeRefusedClosed:
		return NativeCommandResult{}, errClusterTerminated
	case nativeRefusedFenced:
		return NativeCommandResult{}, invalidRequest("offline tool is fenced")
	case nativeRefusedClaim:
		return NativeCommandResult{}, invalidRequest("offline command input serves another command")
	}
	report, err := runSupervisedNativeCommand(runCtx, t.container, label, command)
	marker, unconfirmed := supervised.Unconfirmed(err)
	t.marker = marker
	t.cluster.finishInvocation(inv, marker, unconfirmed)
	if unconfirmed {
		t.invocation = inv
	}
	err = safeNativeError(err)
	if launchErr := nativeLaunchError(label, "the offline tool", err); launchErr != nil {
		return NativeCommandResult{}, launchErr
	}
	if err != nil {
		return NativeCommandResult{}, err
	}
	return nativeCommandResult(label, report)
}

// close removes the attachment, including any process outside the supervisor's
// group. The exact ID is inspected and removed, never a name resolved twice.
func (t *offlineStoreTool) close(ctx context.Context) error {
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return classifyDocker(ctx, err)
	}
	defer func() { _ = docker.Close() }()
	id := t.name
	if t.container != nil {
		id = t.container.GetContainerID()
	}
	inspection, err := docker.ContainerInspect(ctx, id, mobycl.ContainerInspectOptions{})
	if errdefs.IsNotFound(err) {
		t.ready = false
		t.forgetInvocation()
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect owned offline tool before removal: %w", classifyDocker(ctx, err))
	}
	ctr := inspection.Container
	if ctr.Config == nil || ctr.Config.Labels[offlineToolOwnerLabel] != t.owner {
		return errors.New("offline tool container ownership changed; refusing removal")
	}
	if _, err := docker.ContainerRemove(ctx, ctr.ID, mobycl.ContainerRemoveOptions{Force: true, RemoveVolumes: true}); !onlyMissingHostResource(err) {
		return fmt.Errorf("remove owned offline tool: %w", classifyDispatched(ctx, err))
	}
	if _, err := docker.ContainerInspect(ctx, ctr.ID, mobycl.ContainerInspectOptions{}); !errdefs.IsNotFound(err) {
		if err == nil {
			return errors.New("offline tool container still exists")
		}
		return classifyDispatched(ctx, err)
	}
	t.ready = false
	t.forgetInvocation()
	return nil
}

func (t *offlineStoreTool) forgetInvocation() {
	if w := t.workspace.generation; w != nil {
		delete(w.users, t)
	}
	if t.invocation != nil {
		t.cluster.native.calls.forget(t.invocation)
		t.invocation = nil
	}
}

func (t *offlineStoreTool) releaseWorkspace(ctx context.Context) error {
	if t == nil || t.cluster == nil || t.workspace.generation == nil {
		return invalidRequest("missing offline workspace")
	}
	c := t.cluster
	if err := c.lockTopologyStep(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	w := t.workspace.generation
	if w.storage.workspaces[w.name] != w {
		return nil
	}
	if len(w.users) != 0 {
		return invalidRequest("close every workspace attachment first")
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	if err := w.storage.check(ctx); err != nil {
		return err
	}
	w.releasing = true
	if _, err := command(ctx, w.storage.helper, "python3", "-c", workspaceScript, osdVolumeHelperPath, w.dir, w.identity, "release"); err != nil {
		return fmt.Errorf("release offline workspace: %w", err)
	}
	delete(w.storage.workspaces, w.name)
	return nil
}
