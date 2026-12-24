// Package cgrouplimit provisions and runs generation-bound cgroup controllers.
package cgrouplimit

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

//go:embed guard.py
var Guard string

// Identity pins the process and cgroup that an operation admitted.
type Identity struct {
	PID   int    `json:"pid"`
	Start string `json:"start"`
	Path  string `json:"path"`
	Inode uint64 `json:"inode"`
}

// HelperOptions are the same for preflight and an operation. The helper
// remains outside the target cgroup and has no network or Docker socket.
func HelperOptions(role string) []testcontainers.ContainerCustomizer {
	return []testcontainers.ContainerCustomizer{
		ceph.WithIdleEntrypoint(),
		testcontainers.WithConfigModifier(func(c *container.Config) { c.User = "0" }),
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) {
			h.Privileged = true
			h.PidMode = "host"
			h.CgroupnsMode = "host"
			h.NetworkMode = "none"
		}),
		testcontainers.WithLabels(map[string]string{"org.testcontainers.ceph.role": role}),
	}
}

// Start separates image provisioning from a positively denied helper
// configuration, so a registry refusal never proves an engine refusal.
func Start(ctx context.Context, image, role, name string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return nil, faulthook.ClassifyDocker(ctx, err)
	}
	_, inspectErr := docker.ImageInspect(ctx, image)
	_ = docker.Close()
	if inspectErr != nil {
		if !errdefs.IsNotFound(inspectErr) {
			return nil, faulthook.ClassifyDocker(ctx, inspectErr)
		}
		provider, err := testcontainers.NewDockerProvider()
		if err != nil {
			return nil, faulthook.ClassifyDocker(ctx, err)
		}
		defer func() { _ = provider.Close() }()
		if err := provider.PullImage(ctx, image); err != nil {
			return nil, fmt.Errorf("provide %s helper image: %w", name, faulthook.ClassifyDocker(ctx, err))
		}
	}
	created, err := testcontainers.Run(ctx, image, append(HelperOptions(role), opts...)...)
	return startResult(ctx, name, created, err)
}

func startResult(ctx context.Context, name string, created *testcontainers.DockerContainer, err error) (testcontainers.Container, error) {
	// A typed nil would reserve the fault even though there is nothing to undo.
	var helper testcontainers.Container
	if created != nil {
		helper = created
	}
	if ctx.Err() != nil && err != nil {
		return helper, ctx.Err()
	}
	if errdefs.IsPermissionDenied(err) || errdefs.IsUnauthorized(err) {
		err = errors.Join(nshelper.Category("the engine refused the "+name+" helper configuration", ceph.ErrEnvironmentUnavailable), err)
	}
	return helper, servicehook.ClassifyExec(ctx, err)
}

// Command passes a single JSON request to the isolated controller.
func Command(script string, request any) ([]string, error) {
	data, err := json.Marshal(request)
	return []string{"python3", "-I", "-c", script, string(data)}, err
}

// Failure distinguishes an observed refusal from a failed observation.
func Failure(unavailable, refused, message string) error {
	if refused != "" {
		return servicehook.Invalid(errors.New(refused))
	}
	if unavailable != "" {
		return nshelper.Category(unavailable, ceph.ErrEnvironmentUnavailable)
	}
	if message != "" {
		return errors.New(message)
	}
	return nil
}

// Run preserves stop handles on command errors and parses only successful output.
func Run[T any](ctx context.Context, helper testcontainers.Container, name string, argv []string, parse func([]byte) (T, error)) (T, error) {
	var zero T
	result, err := supervised.Command(ctx, helper, name+" controller", 15*time.Second, 64<<10, 4<<10, argv...)
	if err != nil {
		return zero, err
	}
	raw, err := result.HelperLine(name+" helper", servicehook.NativeFailure)
	if err != nil {
		return zero, err
	}
	return parse(raw)
}
