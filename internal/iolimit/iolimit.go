// Package iolimit shares guarded cgroup I/O operations with preflight.
package iolimit

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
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

//go:embed device.py
var deviceScript string

// Identity pins the process and cgroup that an operation admitted.
type Identity struct {
	PID   int    `json:"pid"`
	Start string `json:"start"`
	Path  string `json:"path"`
	Inode uint64 `json:"inode"`
}

// Snapshot holds native settings and the device's cumulative I/O evidence.
type Snapshot struct {
	Identity    Identity          `json:"identity"`
	Device      string            `json:"device"`
	Limits      map[string]string `json:"limits"`
	Stat        string            `json:"stat"`
	Pressure    string            `json:"pressure"`
	Unavailable string            `json:"unavailable"`
	Error       string            `json:"error"`
}

// Request addresses only the recorded generation and selected keys.
type Request struct {
	PID       int               `json:"pid"`
	Container string            `json:"container"`
	Device    string            `json:"device"`
	Upper     string            `json:"upper"`
	Resolved  string            `json:"resolved,omitempty"`
	Identity  *Identity         `json:"identity,omitempty"`
	Baseline  map[string]string `json:"baseline,omitempty"`
	Applied   map[string]string `json:"applied,omitempty"`
	Change    map[string]string `json:"change,omitempty"`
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
		testcontainers.WithLabels(map[string]string{"org.testcontainers.ceph.role": "io-limit-helper"}),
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
			return nil, fmt.Errorf("provide I/O helper image: %w", err)
		}
	}
	helper, err := testcontainers.Run(ctx, image, HelperOptions()...)
	if errdefs.IsPermissionDenied(err) || errdefs.IsUnauthorized(err) {
		err = errors.Join(nshelper.Category("the engine refused the I/O helper configuration", ceph.ErrEnvironmentUnavailable), err)
	}
	return helper, err
}

// Device resolves the target's store using the target's mount namespace.
func Device(ctx context.Context, target testcontainers.Container, path string) (Request, error) {
	result, err := supervised.Command(ctx, target, "I/O backing device", 15*time.Second, 64<<10, 4<<10, "python3", "-I", "-c", deviceScript, path)
	if err != nil {
		return Request{}, err
	}
	if result.ExitCode != 0 {
		return Request{}, fmt.Errorf("resolve I/O backing device: exit %d: %.1024s", result.ExitCode, result.Stderr)
	}
	var request Request
	if err := json.Unmarshal(result.Stdout, &request); err != nil {
		return Request{}, err
	}
	if request.Device == "" {
		return Request{}, errors.New("backing device probe returned no device")
	}
	return request, nil
}

// Command builds the shared helper command, also used by preflight probes.
func Command(request Request) ([]string, error) {
	data, err := json.Marshal(request)
	return []string{"python3", "-I", "-c", controlScript, string(data)}, err
}

// ProbeCommand applies and restores all four controls on the disposable
// helper's own cgroup. Removing that helper also removes any interrupted
// probe setting. It uses the operation's resolver and guarded write path.
func ProbeCommand(id string) []string {
	return []string{"python3", "-I", "-c", `import contextlib,io,json,os,sys
source,control,container=sys.argv[1:]
sys.argv=["device","/"]
output=io.StringIO()
with contextlib.redirect_stdout(output):
 exec(source,{"__name__":"device"})
request=json.loads(output.getvalue())
scope={"__name__":"control"}
exec(control,scope)
try:
 request.update(pid=os.getpid(),container=container)
 initial=scope["operate"](request)
 request.update(identity=initial["identity"],resolved=initial["device"],baseline=initial["limits"],applied=dict.fromkeys(scope["KEYS"],"1048576"))
 try:
  request["change"]=request["applied"]
  scope["operate"](request)
 finally:
  request.update(restore=True,change=initial["limits"])
  restored=scope["operate"](request)
 print(json.dumps(restored))
except scope["Refusal"] as e: print(json.dumps({"unavailable":str(e)}))
except PermissionError: print(json.dumps({"unavailable":"the engine denies access to the target cgroup"}))
except Exception as e: print(json.dumps({"error":str(e)}))
`, deviceScript, controlScript, id}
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
	if snapshot.Identity.PID <= 0 || snapshot.Identity.Inode == 0 || snapshot.Device == "" || len(snapshot.Limits) != 4 {
		return snapshot, errors.New("incomplete I/O controller observation")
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
	result, err := supervised.Command(ctx, helper, "I/O controller", 15*time.Second, 64<<10, 4<<10, argv...)
	if err != nil {
		return Snapshot{}, err
	}
	if result.ExitCode != 0 {
		return Snapshot{}, fmt.Errorf("I/O helper exited %d: %.1024s", result.ExitCode, result.Stderr)
	}
	return Parse(result.Stdout)
}
