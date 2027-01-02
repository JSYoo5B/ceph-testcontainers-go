package ceph

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
)

// cephConn is the command transport to one cluster: it selects the container
// that runs native commands and runs them there. The control container is
// preferred; until it is published, and after it is removed, commands run in
// the first MON container, which is set once while Run starts the cluster and
// never changes afterwards.
//
// The transport holds no cluster state of its own and takes no lock other than
// the control-plane read lock inside controlPlaneState, so it may be used with
// or without Container.mu held (the order is mu, then the control lock). It
// does not check the cluster lifetime: callers decide whether a terminated
// cluster refuses the operation.
// Domain queries and their decoding belong to the types that hold a cephConn,
// not here.
type cephConn struct {
	control  *controlPlaneState
	fallback testcontainers.Container
}

// conn returns the cluster's transport. It is a view built on each call, so a
// Container composed in a test reaches the same control plane and first MON as
// one started by Run.
func (c *Container) conn() cephConn {
	if c == nil {
		return cephConn{}
	}
	return cephConn{control: &c.controlPlane, fallback: c.Container}
}

// cliContainer returns the command container without waiting: the control
// container when one is published, the first MON otherwise.
func (n cephConn) cliContainer() testcontainers.Container {
	if n.control == nil {
		return n.fallback
	}
	if control := n.control.current(); control != nil {
		return control
	}
	return n.fallback
}

// controlContainer is cliContainer that gives up when ctx ends while it waits
// for a concurrent control-plane publication or termination.
func (n cephConn) controlContainer(ctx context.Context) (testcontainers.Container, error) {
	if n.control == nil {
		return nil, invalid(errors.New("ceph cluster is unavailable"))
	}
	control, err := n.control.currentContext(ctx)
	if err != nil {
		return nil, err
	}
	if control != nil {
		return control, nil
	}
	return n.fallback, nil
}

// ceph runs the Ceph CLI for the module's own operations.
func (n cephConn) ceph(ctx context.Context, args ...string) ([]byte, error) {
	control, err := n.controlContainer(ctx)
	if err != nil {
		return nil, fmt.Errorf("select Ceph CLI container: %w", err)
	}
	return controlCLI(ctx, control, args...)
}

// controlCLI runs the Ceph CLI with args in control. A MON connection that
// times out before the command is sent is reconnected, as in Container.Ceph.
func controlCLI(ctx context.Context, control testcontainers.Container, args ...string) ([]byte, error) {
	return command(ctx, control, append([]string{"ceph", "--connect-timeout", "5"}, args...)...)
}

// supervisedCommand runs one native command of an auth change in the control
// container under the supervisor, which stops it inside the container before
// returning when ctx ends first, or reports a supervised.NotStoppedError. label
// names the caller's operation in the supervisor's errors. A nonzero exit is a
// *NativeFailure, which reads only standard error: the standard output of an
// auth command can hold keys. A ceph CLI that no MON answered connects again,
// as in command.
func (n cephConn) supervisedCommand(ctx context.Context, label string, argv ...string) ([]byte, error) {
	return supervisedOutput(ctx, argv, func() (supervised.Result, error) {
		return n.supervisedResult(ctx, label, 1<<20, 64<<10, argv...)
	})
}

// supervisedCommandIn is supervisedCommand in ctr, whichever control container
// the cluster selects now.
func supervisedCommandIn(ctx context.Context, ctr testcontainers.Container, label string, argv ...string) ([]byte, error) {
	return supervisedOutput(ctx, argv, func() (supervised.Result, error) {
		if err := admitControl(ctx, ctr); err != nil {
			return supervised.Result{}, err
		}
		return supervised.Command(ctx, ctr, label, supervisedCommandTimeout, 1<<20, 64<<10, argv...)
	})
}

// supervisedOutput returns the standard output of argv, which run executes,
// and reports a nonzero exit as supervisedCommand describes.
func supervisedOutput(ctx context.Context, argv []string, run func() (supervised.Result, error)) ([]byte, error) {
	return reconnectCeph(ctx, argv, func() ([]byte, error) {
		result, err := run()
		if err != nil {
			return nil, err
		}
		if result.ExitCode != 0 {
			return result.Stdout, nativeFailure(argv[0], result.ExitCode, nil, result.Stderr)
		}
		return result.Stdout, nil
	})
}

// supervisedResult runs argv like supervisedCommand and returns the bounded
// result, whatever the exit code.
func (n cephConn) supervisedResult(ctx context.Context, label string, stdoutLimit, stderrLimit int, argv ...string) (supervised.Result, error) {
	control, err := n.controlContainer(ctx)
	if err != nil {
		return supervised.Result{}, fmt.Errorf("select Ceph CLI container: %w", err)
	}
	if err := admitControl(ctx, control); err != nil {
		return supervised.Result{}, err
	}
	return supervised.Command(ctx, control, label, supervisedCommandTimeout, stdoutLimit, stderrLimit, argv...)
}

// supervisedLookup binds a supervised lookup to this transport. Each call
// selects the control container again.
func (n cephConn) supervisedLookup() supervisedLookup {
	return func(ctx context.Context) (supervisedRun, error) {
		control, err := n.controlContainer(ctx)
		if err != nil {
			return nil, err
		}
		if err := admitControl(ctx, control); err != nil {
			return nil, err
		}
		return func(ctx context.Context, label string, processLimit time.Duration, stdoutLimit, stderrLimit int, argv ...string) (supervised.Report, error) {
			return supervised.Run(ctx, control, label, processLimit, stdoutLimit, stderrLimit, argv...)
		}, nil
	}
}

func readFile(ctx context.Context, ctr testcontainers.Container, path string) ([]byte, error) {
	r, err := ctr.CopyFileFromContainer(ctx, path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, classifyDocker(ctx, err))
	}
	defer func() { _ = r.Close() }()
	data, err := io.ReadAll(r)
	if err != nil {
		return data, fmt.Errorf("read %s: %w", path, classifyDocker(ctx, err))
	}
	return data, nil
}

// command runs args in ctr and returns its standard output. A nonzero exit
// returns the output with a *NativeFailure; a program that the image lacks
// is ErrImageCapability, and a failure of Docker is ErrEnvironmentUnavailable
// unless ctx ended or the container is gone or stopped. A ceph CLI that no
// MON answered within its --connect-timeout connects again; see
// reconnectCeph.
func command(ctx context.Context, ctr testcontainers.Container, args ...string) ([]byte, error) {
	if ctr == nil {
		return nil, errControlUnavailable
	}
	return reconnectCeph(ctx, args, func() ([]byte, error) { return commandOnce(ctx, ctr, args...) })
}

func commandOnce(ctx context.Context, ctr testcontainers.Container, args ...string) ([]byte, error) {
	return commandOnceWithStderr(ctx, ctr, new(bytes.Buffer), args...)
}

// A successful ceph command can put its reply on stderr.
func commandOnceWithStderr(ctx context.Context, ctr testcontainers.Container, stderr *bytes.Buffer, args ...string) ([]byte, error) {
	exitCode, reader, err := ctr.Exec(ctx, args)
	if err != nil {
		return nil, classifyDispatched(ctx, fmt.Errorf("exec %s: %w", args[0], err))
	}
	var stdout bytes.Buffer
	if _, err := stdcopy.StdCopy(&stdout, stderr, reader); err != nil {
		return nil, classifyDispatched(ctx, fmt.Errorf("read %s output: %w", args[0], err))
	}
	if exitCode != 0 {
		if (exitCode == 126 || exitCode == 127) && strings.HasPrefix(strings.TrimSpace(stdout.String()+stderr.String()), dockerExecFailed) {
			return nil, &OperationError{Kind: ErrImageCapability, Capability: args[0],
				Err: fmt.Errorf("the container cannot run %s: it is missing or not executable", args[0])}
		}
		return stdout.Bytes(), nativeFailure(args[0], exitCode, stdout.Bytes(), stderr.Bytes())
	}
	return stdout.Bytes(), nil
}

// The ceph CLI connects again for at most cephConnectWait, pausing
// cephConnectPause between attempts; tests shorten both.
var (
	cephConnectWait  = time.Minute
	cephConnectPause = time.Second
)

// reconnectCeph runs a ceph CLI command with run, and runs it again while no
// MON answered its connection within --connect-timeout. The CLI then exits
// before it sends the command, so nothing was sent: a MON that stalls, as on
// a runner whose storage pauses for longer than that timeout, or an election
// delays the command instead of failing it. The attempts end with ctx, which
// a call that ends this way matches, or after cephConnectWait, which returns
// the last failure.
func reconnectCeph(ctx context.Context, args []string, run func() ([]byte, error)) ([]byte, error) {
	reconnect := len(args) > 0 && args[0] == "ceph" && slices.Contains(args, "--connect-timeout") &&
		!slices.Contains(args, "-h") && !slices.Contains(args, "--help")
	until := time.Now().Add(cephConnectWait)
	for {
		out, err := run()
		var failure *NativeFailure
		if !reconnect || !errors.As(err, &failure) || !cephConnectTimedOut(failure) || !time.Now().Before(until) {
			return out, err
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("%s: no MON answered the connection before the context ended: %w", args[0], ctx.Err())
		case <-time.After(cephConnectPause):
		}
	}
}

// cephConnectTimeouts are the whole error outputs of a ceph CLI whose
// connection to the MONs timed out before it sent its command: the expiry of
// --connect-timeout, which bounds only run_in_thread(cluster_handle.connect),
// a connection that librados reports as interrupted, and librados's own
// connection timeout.
var cephConnectTimeouts = []string{
	"timed out",
	"Cluster connection interrupted or timed out",
	"[errno 110] RADOS timed out (error connecting to the cluster)",
}

// cephConnectTimedOut reports a ceph CLI that gave up connecting to the MONs
// and exited 1 without sending its command. Only those exact outputs count:
// a reply to a command that the CLI sent, such as "Error EPERM: ...", names
// an errno, and another connection error, such as a missing keyring, does
// not pass by waiting.
func cephConnectTimedOut(failure *NativeFailure) bool {
	return failure.Program == "ceph" && failure.ExitCode == 1 && failure.Errno == "" &&
		slices.Contains(cephConnectTimeouts, failure.Reason)
}

// dockerExecFailed starts the output of an exec whose program the runtime
// could not start.
const dockerExecFailed = "OCI runtime exec failed"

// supervisedCommandTimeout bounds each native command that supervisedCommand,
// supervisedCommandIn and supervisedResult run.
const supervisedCommandTimeout = time.Minute

// cleanupTimeout bounds what a call still does after its work ended or failed:
// the removal of its files, containers and port leases, the restoration of what
// it changed for a while, and the settling of an auth change. It does not depend
// on the caller's context, which may be the reason for the failure. Tests
// shorten it.
var cleanupTimeout = 30 * time.Second
