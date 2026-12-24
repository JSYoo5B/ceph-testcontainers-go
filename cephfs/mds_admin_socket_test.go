package cephfs

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// socketExec answers the supervisor or holds it until removal cancels it.
type socketExec struct {
	testcontainers.Container
	started chan struct{}
	args    []string
	stopped bool
	cancels int
}

func (s *socketExec) Stop(context.Context, *time.Duration) error {
	if s.cancels == 0 {
		return errors.New("stopped before command cancellation")
	}
	return nil
}

func (s *socketExec) Exec(ctx context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	if args[2] == supervised.CancelScript {
		s.cancels++
		if s.stopped {
			return 0, nil, errors.New("container stopped")
		}
		return 0, bytes.NewReader(nil), nil
	}
	s.args = args
	if s.started != nil {
		close(s.started)
		<-ctx.Done()
		return 0, nil, ctx.Err()
	}
	return 0, bytes.NewReader(clustertest.QuorumEnvelope([]byte("ok"), nil, 0, false, false)), nil
}

func TestMDSAdminSocketRefusesBeforeRunningCommands(t *testing.T) {
	for _, name := range []string{"nil", "zero", "id", "filesystem", "container", "stopped", "paused", "replaced", "removed", "unregistered", "terminated", "unconfirmed", "copy", "display name"} {
		t.Run(name, func(t *testing.T) {
			fs, _, handle, old, other := stoppedMDSFixture(t)
			exec := &socketExec{}
			old.Container, other.Container = exec, exec
			old.state = other.state
			copied := *handle
			target := &copied
			switch name {
			case "nil":
				target = nil
			case "zero":
				target = &MDS{}
			case "id":
				target.ID = "target-1"
			case "filesystem":
				target.FilesystemName = "elsewhere"
			case "container":
				target.Container = other
			case "stopped":
				old.state.Running = false
			case "paused":
				old.state.Paused = true
			case "replaced":
				target.identity.replacement = &cephFSMDSReplacement{}
			case "removed":
				old.state.Running = false
				old.state.Status = "exited"
				old.state.Pid = 0
				if err := target.RemoveStopped(t.Context()); err != nil {
					t.Fatal(err)
				}
			case "unregistered":
				delete(filesystems(fs.base().Cluster()).byName, "target")
			case "terminated":
				if err := fs.base().Cluster().Terminate(t.Context()); err != nil {
					t.Fatal(err)
				}
			case "unconfirmed":
				target.identity.confirmed = false
			case "display name":
				target.DaemonName = "target-1"
			}
			out, err := target.AdminSocket(t.Context(), "status")
			if name == "copy" || name == "display name" {
				if err != nil || string(out) != "ok" || !slices.Contains(exec.args, "/var/run/ceph/ceph-mds.target-0.asok") {
					t.Fatalf("socket output %q, %v", out, err)
				}
			} else if !errors.Is(err, ceph.ErrInvalidRequest) || exec.args != nil {
				t.Fatalf("refusal: %v, dispatched %t", err, exec.args != nil)
			}
		})
	}
}

func TestMDSRemovalSettlesAdminSocketCommands(t *testing.T) {
	for _, path := range []string{"retire", "stopped", "retry", "all", "terminate"} {
		t.Run(path, func(t *testing.T) {
			fs, _, handle, old, other := stoppedMDSFixture(t)
			c := fs.base().Cluster()
			testhelper.TestSetStartupTimeout(c, 10*time.Second)
			stopped := old.state
			old.state = other.state
			exec := &socketExec{started: make(chan struct{})}
			old.Container = exec
			done := make(chan error, 1)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			go func() { _, err := handle.AdminSocket(ctx, "status"); done <- err }()
			select {
			case <-exec.started:
			case err := <-done:
				t.Fatalf("command returned early: %v", err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			var err error
			switch path {
			case "retire":
				err = fs.fleet().retireMDS(ctx, MDSDaemonStatus{Name: handle.ID, GID: 11, State: "up:standby", Owned: true})
			case "stopped", "retry":
				if path == "retry" {
					old.termErr = errors.New("lost termination response")
					old.removeOnError = true
				}
				old.state = stopped
				exec.stopped = true
				err = handle.RemoveStopped(ctx)
				if path == "retry" {
					if err == nil || !old.missing || testhelper.TestNativeCount(c) != 1 {
						t.Fatalf("expected a pending command after lost response: %v", err)
					}
					err = handle.RemoveStopped(ctx)
				}
			case "all":
				servicehook.Lock(c)
				err = fs.fleet().removeAll(ctx)
				servicehook.Unlock(c)
			case "terminate":
				err = c.Terminate(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}
			commandErr := <-done
			if commandErr == nil || errors.Is(commandErr, context.DeadlineExceeded) || exec.cancels == 0 || !old.missing {
				t.Fatalf("command: %v, cancellations %d, missing %t", commandErr, exec.cancels, old.missing)
			}
			if n := testhelper.TestNativeCount(c); n != 0 {
				t.Fatalf("%d commands still registered", n)
			}
			if path == "stopped" || path == "retry" {
				var pending *ceph.NativeCommandUnstoppedError
				if !errors.As(commandErr, &pending) {
					t.Fatalf("want unconfirmed stop, got %v", commandErr)
				}
				before := exec.cancels
				if err := pending.Stop(ctx); err != nil || before != exec.cancels {
					t.Fatalf("removal left the command unsettled: %v", err)
				}
			}
		})
	}
}
