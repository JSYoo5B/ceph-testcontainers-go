// Package memorylimit shares guarded cgroup memory operations with preflight.
package memorylimit

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

//go:embed control.py
var controlScript string

// Identity pins the process and cgroup that an operation admitted.
type Identity struct {
	PID   int    `json:"pid"`
	Start string `json:"start"`
	Path  string `json:"path"`
	Inode uint64 `json:"inode"`
}

// Snapshot is one native reading of the selected cgroup.
type Snapshot struct {
	Identity    Identity          `json:"identity"`
	Limits      map[string]string `json:"limits"`
	Swap        string            `json:"swap"`
	Current     uint64            `json:"current"`
	Events      map[string]uint64 `json:"events"`
	Pressure    string            `json:"pressure"`
	Unavailable string            `json:"unavailable"`
	Error       string            `json:"error"`
}

// Request changes only selected memory controls of a frozen generation.
type Request struct {
	PID       int               `json:"pid"`
	Container string            `json:"container"`
	Identity  *Identity         `json:"identity,omitempty"`
	Baseline  map[string]string `json:"baseline,omitempty"`
	Applied   map[string]string `json:"applied,omitempty"`
	Change    map[string]string `json:"change,omitempty"`
	Swap      string            `json:"swap,omitempty"`
	Restore   bool              `json:"restore,omitempty"`
}

// HelperOptions are the same for preflight and an operation. The helper
// remains outside the target cgroup and has no network or Docker socket.
func HelperOptions() []testcontainers.ContainerCustomizer {
	return []testcontainers.ContainerCustomizer{
		ceph.WithIdleEntrypoint(),
		testcontainers.WithConfigModifier(func(c *container.Config) { c.User = "0" }),
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) {
			h.Privileged = true
			h.PidMode = "host"
			h.CgroupnsMode = "host"
			h.NetworkMode = "none"
		}),
		testcontainers.WithLabels(map[string]string{"org.testcontainers.ceph.role": "memory-limit-helper"}),
	}
}

// Start separates image provisioning from a positively denied helper
// configuration, so a registry refusal never proves an engine refusal.
func Start(ctx context.Context, image string) (testcontainers.Container, error) {
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return nil, err
	}
	_, inspectErr := docker.ImageInspect(ctx, image)
	_ = docker.Close()
	if inspectErr != nil {
		if !errdefs.IsNotFound(inspectErr) {
			return nil, inspectErr
		}
		provider, err := testcontainers.NewDockerProvider()
		if err != nil {
			return nil, err
		}
		defer func() { _ = provider.Close() }()
		if err := provider.PullImage(ctx, image); err != nil {
			return nil, fmt.Errorf("provide memory helper image: %w", err)
		}
	}
	helper, err := testcontainers.Run(ctx, image, HelperOptions()...)
	if errdefs.IsPermissionDenied(err) || errdefs.IsUnauthorized(err) {
		err = errors.Join(nshelper.Category("the engine refused the memory helper configuration", ceph.ErrEnvironmentUnavailable), err)
	}
	return helper, err
}

// Command builds the shared helper command, also used by preflight probes.
func Command(request Request) ([]string, error) {
	data, err := json.Marshal(request)
	return []string{"python3", "-I", "-c", controlScript, string(data)}, err
}

// ProbeCommand verifies both controls on a disposable helper. It never
// lowers a daemon's limit and always restores the helper's own baseline.
func ProbeCommand(id string) []string {
	return []string{"python3", "-I", "-c", `import json,os,sys
source,container=sys.argv[1:]
scope={"__name__":"probe"}
exec(source,scope)
try:
 request=dict(pid=os.getpid(),container=container)
 initial=scope["operate"](request)
 request.update(identity=initial["identity"],baseline=initial["limits"],swap=initial["swap"])
 request["applied"]={k:str(1<<40) for k in scope["KEYS"]}
 try:
  request["change"]=request["applied"]
  scope["operate"](request)
 finally:
  request.update(restore=True,change=initial["limits"])
  restored=scope["operate"](request)
 print(json.dumps(restored))
except scope["Refusal"] as e: print(json.dumps({"unavailable":str(e)}))
except PermissionError: print(json.dumps({"unavailable":"the engine denies access to the target memory cgroup"}))
except Exception as e: print(json.dumps({"error":str(e)}))
`, controlScript, id}
}

// Parse keeps positive environmental refusals distinct from failed probes.
func Parse(data []byte) (Snapshot, error) {
	var snapshot Snapshot
	if err := json.Unmarshal(data, &snapshot); err != nil {
		return snapshot, err
	}
	if snapshot.Unavailable != "" {
		return snapshot, nshelper.Category(snapshot.Unavailable, ceph.ErrEnvironmentUnavailable)
	}
	if snapshot.Error != "" {
		return snapshot, errors.New(snapshot.Error)
	}

	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return snapshot, err
	}
	for _, name := range []string{"identity", "limits", "swap", "current", "events", "pressure"} {
		if len(fields[name]) == 0 || string(fields[name]) == "null" {
			return snapshot, errors.New("incomplete memory controller observation")
		}
	}
	if snapshot.Identity.PID <= 0 || snapshot.Identity.Inode == 0 || snapshot.Identity.Start == "" || snapshot.Identity.Path == "" || len(snapshot.Limits) != 2 {
		return snapshot, errors.New("incomplete memory controller identity or limits")
	}
	for _, raw := range []string{snapshot.Limits["memory.high"], snapshot.Limits["memory.max"], snapshot.Swap} {
		if raw == "max" {
			continue
		}
		n, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || strconv.FormatUint(n, 10) != raw {
			return snapshot, errors.New("invalid memory limit reading")
		}
	}
	for _, key := range []string{"high", "max", "oom", "oom_kill"} {
		if _, ok := snapshot.Events[key]; !ok {
			return snapshot, errors.New("incomplete local memory event counters")
		}
	}

	return snapshot, nil
}

// Run sends one bounded command. Its returned error retains any supervisor
// cleanup handle, which the lease must settle before issuing another write.
func Run(ctx context.Context, helper testcontainers.Container, request Request) (Snapshot, error) {
	argv, err := Command(request)
	if err != nil {
		return Snapshot{}, err
	}
	result, err := supervised.Command(ctx, helper, "memory controller", 15*time.Second, 64<<10, 4<<10, argv...)
	if err != nil {
		return Snapshot{}, err
	}
	if result.ExitCode != 0 {
		return Snapshot{}, fmt.Errorf("memory helper exited %d: %.1024s", result.ExitCode, result.Stderr)
	}
	return Parse(result.Stdout)
}
