package ceph

import (
	"context"
	"errors"
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
	"github.com/google/uuid"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

const offlineToolOwnerLabel = "org.testcontainers.ceph.offline-tool"

// offlineStoreTool is an attachment, including an incomplete creation. Its
// owner publishes it before start and serializes all access with Container.mu.
// Creation never starts the container: a lost create reply cannot leave an
// untracked tool writer. Only a returned handle is ever started.
type offlineStoreTool struct {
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

func (t *offlineStoreTool) start(ctx context.Context, c *Container, image, volume, subpath, mountPath string) error {
	t.cluster = c
	ctr, err := runContainer(ctx, image, WithIdleEntrypoint(), testcontainers.WithNoStart(),
		testcontainers.WithName(t.name), c.startup.ownedLabel(),
		testcontainers.WithLabels(map[string]string{offlineToolOwnerLabel: t.owner}),
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) {
			h.NetworkMode = "none"
			h.Mounts = append(h.Mounts, mount.Mount{Type: mount.TypeVolume, Source: volume, Target: mountPath,
				VolumeOptions: &mount.VolumeOptions{NoCopy: true, Subpath: subpath}})
		}))
	t.container = ctr
	if err != nil {
		return fmt.Errorf("create offline store tool: %w", err)
	}
	if ctr == nil {
		return errors.New("offline store tool was not returned")
	}
	if err := ctr.Start(ctx); err != nil {
		return fmt.Errorf("start offline store tool: %w", err)
	}
	state, err := ctr.State(ctx)
	if err != nil {
		return fmt.Errorf("inspect offline store tool: %w", err)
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
		return err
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
	var report supervised.Report
	if in := command.Input; in != nil {
		report, err = supervised.RunInputWithExecCushion(runCtx, t.container, label, command.Timeout, nativeExecCushion, command.MaxStdout, command.MaxStderr,
			supervised.Input{Limit: int64(command.MaxInput), Writes: in.writes, Closed: in.closed, Finished: in.finished}, command.Argv...)
	} else {
		report, err = supervised.RunWithExecCushion(runCtx, t.container, label, command.Timeout, nativeExecCushion, command.MaxStdout, command.MaxStderr, command.Argv...)
	}
	marker, unconfirmed := supervised.Unconfirmed(err)
	t.marker = marker
	t.cluster.finishInvocation(inv, marker, unconfirmed)
	if unconfirmed {
		t.invocation = inv
	}
	var exit *supervised.ExitError
	switch {
	case supervised.MissingPython(err):
		return NativeCommandResult{}, &OperationError{Kind: ErrImageCapability, Op: label, Capability: "python3", Err: errors.New("offline tool image cannot run the command supervisor")}
	case errors.As(err, &exit) && exit.Code == supervised.LaunchFailedExit:
		return NativeCommandResult{}, &OperationError{Kind: ErrImageCapability, Op: label, Err: errors.New("offline tool program is missing or not executable")}
	case errors.As(err, &exit) && exit.Code == supervised.LaunchUnavailableExit:
		return NativeCommandResult{}, &OperationError{Kind: ErrEnvironmentUnavailable, Op: label, Err: errors.New("offline tool program could not start under the engine's resource or security limits")}
	case err != nil:
		return NativeCommandResult{}, safeNativeError(err)
	}
	result := NativeCommandResult{Stdout: report.Stdout, Stderr: report.Stderr, ExitCode: report.ExitCode,
		TimedOut: report.TimedOut, StdoutTruncated: report.StdoutTruncated, StderrTruncated: report.StderrTruncated,
		InputWritten: report.InputWritten, InputDelivered: report.InputDelivered, InputEOF: report.InputEOF}
	if !result.Complete() {
		return result, fmt.Errorf("%s: %w", label, ErrNativeCommandIncomplete)
	}
	return result, nil
}

// close removes the attachment, including any process outside the supervisor's
// group. The exact ID is inspected and removed, never a name resolved twice.
func (t *offlineStoreTool) close(ctx context.Context) error {
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return err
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
		return fmt.Errorf("inspect owned offline tool before removal: %w", err)
	}
	ctr := inspection.Container
	if ctr.Config == nil || ctr.Config.Labels[offlineToolOwnerLabel] != t.owner {
		return errors.New("offline tool container ownership changed; refusing removal")
	}
	if _, err := docker.ContainerRemove(ctx, ctr.ID, mobycl.ContainerRemoveOptions{Force: true, RemoveVolumes: true}); !onlyMissingHostResource(err) {
		return fmt.Errorf("remove owned offline tool: %w", err)
	}
	if _, err := docker.ContainerInspect(ctx, ctr.ID, mobycl.ContainerInspectOptions{}); !errdefs.IsNotFound(err) {
		if err == nil {
			err = errors.New("offline tool container still exists")
		}
		return err
	}
	t.ready = false
	t.forgetInvocation()
	return nil
}

func (t *offlineStoreTool) forgetInvocation() {
	if t.invocation != nil {
		t.cluster.native.calls.forget(t.invocation)
		t.invocation = nil
	}
}
