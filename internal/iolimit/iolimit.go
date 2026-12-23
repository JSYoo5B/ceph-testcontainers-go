// Package iolimit shares guarded cgroup I/O operations with preflight.
package iolimit

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/cgrouplimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/testcontainers/testcontainers-go"
)

//go:embed control.py
var controller string

var controlScript = cgrouplimit.Guard + controller

//go:embed device.py
var deviceScript string

// Snapshot holds native settings and the device's cumulative I/O evidence.
type Snapshot struct {
	Identity    cgrouplimit.Identity `json:"identity"`
	Device      string               `json:"device"`
	Limits      map[string]string    `json:"limits"`
	Stat        string               `json:"stat"`
	Pressure    string               `json:"pressure"`
	Refused     string               `json:"refused"`
	Unavailable string               `json:"unavailable"`
	Error       string               `json:"error"`
}

// Request addresses only the recorded generation and selected keys.
type Request struct {
	PID       int                   `json:"pid"`
	Container string                `json:"container"`
	Device    string                `json:"device"`
	Upper     string                `json:"upper"`
	Resolved  string                `json:"resolved,omitempty"`
	Identity  *cgrouplimit.Identity `json:"identity,omitempty"`
	Baseline  map[string]string     `json:"baseline,omitempty"`
	Applied   map[string]string     `json:"applied,omitempty"`
	Change    map[string]string     `json:"change,omitempty"`
	Restore   bool                  `json:"restore,omitempty"`
}

// HelperOptions are the same for preflight and an operation. The helper
// remains outside the target cgroup and has no network or Docker socket.
func HelperOptions() []testcontainers.ContainerCustomizer {
	return cgrouplimit.HelperOptions("io-limit-helper")
}

// Start provisions the controller outside the target cgroup.
func Start(ctx context.Context, image string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
	return cgrouplimit.Start(ctx, image, "io-limit-helper", "I/O", opts...)
}

// Device resolves the target's store using the target's mount namespace.
func Device(ctx context.Context, target testcontainers.Container, path string) (Request, error) {
	result, err := supervised.Command(ctx, target, "I/O backing device", 15*time.Second, 64<<10, 4<<10, "python3", "-I", "-c", deviceScript, path)
	if err != nil {
		return Request{}, err
	}
	raw, err := result.HelperLine("resolve I/O backing device", servicehook.NativeFailure)
	if err != nil {
		return Request{}, err
	}
	var request Request
	if err := json.Unmarshal(raw, &request); err != nil {
		return Request{}, err
	}
	if request.Device == "" {
		return Request{}, errors.New("backing device probe returned no device")
	}
	return request, nil
}

// Command builds the shared helper command, also used by preflight probes.
func Command(request Request) ([]string, error) {
	return cgrouplimit.Command(controlScript, request)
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
	if err := cgrouplimit.Failure(snapshot.Unavailable, snapshot.Refused, snapshot.Error); err != nil {
		return snapshot, err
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
	return cgrouplimit.Run(ctx, helper, "I/O", argv, Parse)
}
