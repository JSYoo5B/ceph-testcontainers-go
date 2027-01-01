// Package kernelowner keeps the owner records of kernel client fixtures and
// runs their native commands. The records, the engine lock and the leases
// live in EngineDir on the Docker engine host, a directory of the engine
// daemon's mount namespace: they survive the fixture's process, its helpers
// and Ryuk, and disappear with the kernel state they describe when the
// engine kernel boots again. Every command runs owner.py in a privileged
// helper container with the host PID namespace and EngineDir/state bound at
// /ctg/state. The mount points live beside it in MountDir, outside every
// helper's binds: a bind is recursive, so a helper that bound a directory
// with CephFS mounts below it would hold each of them in its own mount
// namespace.
package kernelowner

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

// The parts of owner.py, in the order in which they are joined. They share
// one namespace: a part uses names of the parts before it at load time, and
// of any part once main runs.
var (
	//go:embed owner_records.py
	recordsPart string
	//go:embed owner_rbd.py
	rbdPart string
	//go:embed owner_cephfs.py
	cephfsPart string
	//go:embed owner_filesystem.py
	filesystemPart string
	//go:embed owner_recovery.py
	recoveryPart string
)

// script is owner.py, which python3 -c gets as one argument.
var script = strings.Join([]string{recordsPart, rbdPart, cephfsPart, filesystemPart, recoveryPart}, "\n\n")

const (
	// EngineDir is the engine host directory of the records and mount points.
	EngineDir = "/run/ctg-kernel-clients"
	// MountDir is the engine host directory of the CephFS mount points.
	MountDir = EngineDir + "/mounts"
	// HelperLabel marks a helper container; its value is the record ID of a
	// fixture's helper, or "inspection".
	HelperLabel = "org.testcontainers.ceph.kernel-client"
	// outputLimit bounds a command's output.
	outputLimit = 1 << 20
)

// Status is the status of one command.
type Status string

// The statuses of a command.
const (
	// StatusOK is a command that ran to its end.
	StatusOK Status = "ok"
	// StatusRefused is a command that changed nothing in the kernel.
	StatusRefused Status = "refused"
	// StatusFailed is a map or mount that the kernel refused; nothing was
	// created and the record is retired.
	StatusFailed Status = "failed"
	// StatusUncertain is a map or mount whose outcome is not established;
	// the intent record is kept.
	StatusUncertain Status = "uncertain"
)

// Reply is the JSON object that a command prints.
type Reply struct {
	Status  Status `json:"status"`
	Kind    string `json:"kind"`
	Message string `json:"message"`
	// Raw is the whole object.
	Raw json.RawMessage `json:"-"`
}

// Decode decodes the whole reply into out.
func (r Reply) Decode(out any) error { return json.Unmarshal(r.Raw, out) }

// HelperOptions configure a helper container: root, privileged, in the host
// PID namespace, with the engine's /dev and EngineDir/state. With a record ID, its
// main process holds the record's lease for the container's life; without
// one, it idles.
func HelperOptions(record string) []testcontainers.ContainerCustomizer {
	entry := []string{"python3", "-I", "-c", script, "idle"}
	label := "inspection"
	if record != "" {
		entry = []string{"python3", "-I", "-c", script, "lease", record}
		label = record
	}
	return []testcontainers.ContainerCustomizer{
		testcontainers.WithEntrypoint(entry...),
		testcontainers.WithCmd(),
		testcontainers.WithLabels(map[string]string{HelperLabel: label}),
		testcontainers.WithConfigModifier(func(c *container.Config) { c.User = "0" }),
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) {
			h.Privileged = true
			h.PidMode = "host"
			h.Init = nil
			h.Binds = append(h.Binds, "/dev:/dev", EngineDir+"/state:/ctg/state")
		}),
	}
}

// Seconds encodes the whole seconds stored in the owner record. The
// kernel options have a one-second minimum. Keep ties-to-even rounding.
func Seconds(d time.Duration) string      { return strconv.FormatInt(recordSeconds(d), 10) }
func recordSeconds(d time.Duration) int64 { return max(1, int64(math.RoundToEven(d.Seconds()))) }

// ReleaseBound is how long owner.py lets one unmap or unmount of a resource
// made with timeout run before it kills it: the kernel client gives up on an
// unreachable cluster after timeout, once for each request the release waits
// for. It matches bound() in owner_rbd.py.
func ReleaseBound(timeout time.Duration) time.Duration {
	return 6*time.Duration(recordSeconds(timeout))*time.Second + 30*time.Second
}

// Run runs one command of owner.py in helper. limit bounds the command; the
// supervisor gets a margin over it to report.
func Run(ctx context.Context, helper testcontainers.Container, label string, limit time.Duration, args ...string) (Reply, error) {
	argv := append([]string{"python3", "-I", "-c", script}, args...)
	result, err := supervised.Command(ctx, helper, label, limit+30*time.Second, outputLimit, outputLimit, argv...)
	if err != nil {
		return Reply{}, err
	}
	raw, err := result.HelperLine(label, servicehook.NativeFailure)
	if err != nil {
		return Reply{}, err
	}
	var reply Reply
	if err := json.Unmarshal(raw, &reply); err != nil || reply.Status == "" {
		return Reply{}, errors.Join(fmt.Errorf("%s returned invalid output", label), err)
	}
	reply.Raw = append(json.RawMessage(nil), raw...)
	return reply, nil
}

// Leased waits until the helper's main process holds the lease of record.
func Leased(ctx context.Context, helper testcontainers.Container, record string) error {
	for {
		reply, err := Run(ctx, helper, "kernel client lease", 10*time.Second, "leased", record)
		if err != nil {
			return leaseFailure(ctx, helper, err)
		}
		var leased struct {
			Live bool `json:"live"`
		}
		if err := reply.Decode(&leased); err != nil {
			return err
		}
		if leased.Live {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// A failed exec can be a consequence of the lease process exiting before
// the probe. Prefer its own diagnostic only after confirming the exit.
func leaseFailure(ctx context.Context, helper testcontainers.Container, probeErr error) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	state, err := helper.State(ctx)
	if err != nil || state == nil || state.Status != "exited" {
		return probeErr
	}
	output := state.Error
	if logs, err := helper.Logs(ctx); err == nil {
		data, _ := io.ReadAll(io.LimitReader(logs, 8192))
		_ = logs.Close()
		if msg := strings.TrimSpace(string(data)); msg != "" {
			output = msg
		}
	}
	return &ceph.OperationError{Kind: ceph.ErrEnvironmentUnavailable, Op: "kernel client lease", Err: fmt.Errorf("helper exited with status %d: %s; the engine-side state directory must be writable and the helper needs privileges in the initial user namespace", state.ExitCode, output)}
}

// refusal builds the error of a refused command. ceph/kernelclient sets it
// so that a conflict carries its UnresolvedError.
var refusal func(op string, reply Reply) error

// SetRefusal sets the error builder of refused commands.
func SetRefusal(f func(op string, reply Reply) error) { refusal = f }

// Refusal is the error of a command that was refused or failed.
func Refusal(op string, reply Reply) error {
	if refusal == nil {
		return fmt.Errorf("%s: %s: %s", op, reply.Kind, reply.Message)
	}
	return refusal(op, reply)
}

// Classify classifies the failure of a helper command.
func Classify(ctx context.Context, op string, err error) error {
	switch {
	case ctx.Err() != nil:
		return fmt.Errorf("%s: %w", op, errors.Join(ctx.Err(), err))
	case supervised.MissingPython(err):
		return &ceph.OperationError{Kind: ceph.ErrImageCapability, Op: op, Capability: "python3", Err: err}
	case errors.As(err, new(*supervised.BackendError)):
		err = servicehook.ClassifyExec(ctx, err)
	}
	return fmt.Errorf("%s: %w", op, err)
}

// StartError keeps a canceled helper launch distinct from a host limitation.
func StartError(ctx context.Context, op, target string, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded} {
		if errors.Is(err, cause) {
			// Preserve the launch diagnostic without forwarding a helper's
			// environment classification for a timeout.
			if errors.Is(err, ceph.ErrEnvironmentUnavailable) {
				err = fmt.Errorf("%s: %w", err, cause)
			}
			return &ceph.OperationError{Op: op, Target: target, Err: err}
		}
	}
	var classified *ceph.OperationError
	if errors.As(err, &classified) || errors.Is(err, ceph.ErrInvalidRequest) {
		return err
	}
	return &ceph.OperationError{Kind: ceph.ErrEnvironmentUnavailable, Op: op, Target: target, Err: err}
}
