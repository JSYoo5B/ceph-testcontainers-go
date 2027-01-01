// Package memorylimit shares guarded cgroup memory operations with preflight.
package memorylimit

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"strconv"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/cgrouplimit"
	"github.com/testcontainers/testcontainers-go"
)

//go:embed control.py
var controller string

var controlScript = cgrouplimit.Guard + controller

// Snapshot is one native reading of the selected cgroup and the page size of
// the kernel that it ran on.
type Snapshot struct {
	Identity    cgrouplimit.Identity `json:"identity"`
	Limits      map[string]string    `json:"limits"`
	Swap        string               `json:"swap"`
	Current     uint64               `json:"current"`
	Events      map[string]uint64    `json:"events"`
	Pressure    string               `json:"pressure"`
	PageSize    uint64               `json:"page_size"`
	Refused     string               `json:"refused"`
	Unavailable string               `json:"unavailable"`
	Error       string               `json:"error"`
}

// Request changes only selected memory controls of a frozen generation.
type Request struct {
	PID       int                   `json:"pid"`
	Container string                `json:"container"`
	Identity  *cgrouplimit.Identity `json:"identity,omitempty"`
	Baseline  map[string]string     `json:"baseline,omitempty"`
	Applied   map[string]string     `json:"applied,omitempty"`
	Change    map[string]string     `json:"change,omitempty"`
	Swap      string                `json:"swap,omitempty"`
	Restore   bool                  `json:"restore,omitempty"`
}

// HelperOptions are the same for preflight and an operation. The helper
// remains outside the target cgroup and has no network or Docker socket.
func HelperOptions() []testcontainers.ContainerCustomizer {
	return cgrouplimit.HelperOptions("memory-limit-helper")
}

// Start provisions the controller outside the target cgroup.
func Start(ctx context.Context, image string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
	return cgrouplimit.Start(ctx, image, "memory-limit-helper", "memory", opts...)
}

// Command builds the shared helper command, also used by preflight probes.
func Command(request Request) ([]string, error) {
	return cgrouplimit.Command(controlScript, request)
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
	if err := cgrouplimit.Failure(snapshot.Unavailable, snapshot.Refused, snapshot.Error); err != nil {
		return snapshot, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return snapshot, err
	}
	for _, name := range []string{"identity", "limits", "swap", "current", "events", "pressure", "page_size"} {
		if len(fields[name]) == 0 || string(fields[name]) == "null" {
			return snapshot, errors.New("incomplete memory controller observation")
		}
	}
	if snapshot.Identity.PID <= 0 || snapshot.Identity.Inode == 0 || snapshot.Identity.Start == "" || snapshot.Identity.Path == "" || len(snapshot.Limits) != 2 {
		return snapshot, errors.New("incomplete memory controller identity or limits")
	}
	if snapshot.PageSize == 0 {
		return snapshot, errors.New("invalid kernel page size")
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
	return cgrouplimit.Run(ctx, helper, "memory", argv, Parse)
}
