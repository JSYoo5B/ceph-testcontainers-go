package integration_test

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/cgrouplimit"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// limitOrphanScript runs in a privileged container in the host PID namespace.
// orphan waits for the controller command that applies a limit to container
// argv[2], stops it with SIGSTOP and kills its supervisor with SIGKILL. It
// prints the command's PID and start time, or why it missed the command; a
// caller whose apply call returned ends the wait by removing /tmp/watching.
// state prints the state of the process argv[2] that started at argv[3], or
// "gone"; resume continues it.
//
// Every signal goes to a pidfd. The process is identified after its pidfd was
// opened: a signal that the pidfd delivers reaches the identified process,
// since its PID cannot be reused while it lives.
//
//go:embed scripts/limit_orphan.py
var limitOrphanScript string

// limitUnderSupervisorDeath is one limit kind of testLimitAfterSupervisorDeath.
type limitUnderSupervisorDeath struct {
	target testcontainers.Container
	// read reads the native limit file of the target; applied reports whether
	// it holds the limit that apply requests.
	read    func(context.Context) string
	applied func(string) bool
	// apply applies the limit; restore and status are nil without a lease.
	apply func(context.Context) (restore, status func(context.Context) error, err error)
}

// testLimitAfterSupervisorDeath kills the supervisor of the command that
// applies a limit and keeps the command itself. Status is refused while the
// command may still write, and Restore ends it, whether it is stopped before
// its write or wrote after the apply call returned, and leaves the limit at
// its baseline.
func testLimitAfterSupervisorDeath(t *testing.T, ctx context.Context, image string, limit limitUnderSupervisorDeath) {
	t.Helper()
	host, err := testcontainers.Run(ctx, image, cgrouplimit.HelperOptions("limit-test-observer")...)
	testcontainers.CleanupContainer(t, host)
	if err != nil {
		t.Fatal(err)
	}
	run := func(args ...string) (string, error) {
		code, r, err := host.Exec(ctx, append([]string{"python3", "-I", "-c", limitOrphanScript}, args...), tcexec.Multiplexed())
		if err != nil {
			return "", err
		}
		out, err := io.ReadAll(r)
		if err == nil && code != 0 {
			err = errors.New(string(out))
		}
		return string(out), err
	}
	state := func(t *testing.T, pid, start string) string {
		t.Helper()
		out, err := run("state", pid, start)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	for _, late := range []bool{false, true} {
		name := "command stopped before its write"
		if late {
			name = "command wrote late"
		}
		t.Run(name, func(t *testing.T) {
			baseline := limit.read(ctx)
			var orphan *limitOrphan
			for attempt := 1; orphan == nil; attempt++ {
				if attempt > 5 {
					t.Fatal("the command was never stopped before its write")
				}
				orphan = stopLimitCommand(t, ctx, host, limit, run, baseline)
			}
			if got := state(t, orphan.PID, orphan.Start); got != "T\n" {
				t.Fatalf("the command is %q, want stopped", got)
			}
			if err := orphan.status(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("Status beside the unconfirmed command: %v", err)
			}
			before := limit.read(ctx)
			if before != baseline {
				t.Fatalf("the limit is %q while the command is stopped, want %q", before, baseline)
			}
			if late {
				if _, err := run("resume", orphan.PID, orphan.Start); err != nil {
					t.Fatal(err)
				}
				wait, stop := context.WithTimeout(ctx, 30*time.Second)
				defer stop()
				for !limit.applied(before) {
					select {
					case <-wait.Done():
						t.Fatalf("the resumed command never wrote its limit: %q", before)
					case <-time.After(50 * time.Millisecond):
					}
					before = limit.read(ctx)
				}
			}
			restore, applyErr := orphan.restore, orphan.applyErr
			if err := restore(ctx); err != nil {
				t.Fatal(err)
			}
			if got := state(t, orphan.PID, orphan.Start); got != "gone\n" {
				t.Fatalf("the command is %q after Restore", got)
			}
			if got := limit.read(ctx); got != baseline {
				t.Fatalf("the limit is %q after Restore, want %q", got, baseline)
			}
			t.Logf("LIMIT_SUPERVISOR_DEATH late=%t apply=%v baseline=%q before_restore=%q", late, applyErr, baseline, before)
		})
	}
}

// limitOrphan is a command that is stopped before it writes its limit and
// whose supervisor was killed, and the lease of its apply call.
type limitOrphan struct {
	PID, Start      string
	Missed          string
	restore, status func(context.Context) error
	applyErr        error
}

// stopLimitCommand applies the limit while the observer waits for the command.
// It returns nil, with the limit restored, when the observer did not stop the
// command before its write.
func stopLimitCommand(t *testing.T, ctx context.Context, host testcontainers.Container, limit limitUnderSupervisorDeath, run func(...string) (string, error), baseline string) *limitOrphan {
	t.Helper()
	type reply struct {
		out string
		err error
	}
	found := make(chan reply, 1)
	go func() {
		out, err := run("orphan", limit.target.GetContainerID())
		found <- reply{out, err}
	}()
	for {
		code, _, err := host.Exec(ctx, []string{"test", "-e", "/tmp/watching"})
		if err != nil {
			t.Fatal(err)
		}
		if code == 0 {
			break
		}
		select {
		case r := <-found:
			t.Fatalf("the observer ended early: %q, %v", r.out, r.err)
		case <-time.After(50 * time.Millisecond):
		}
	}
	orphan := &limitOrphan{}
	orphan.restore, orphan.status, orphan.applyErr = limit.apply(ctx)
	if orphan.restore != nil {
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if err := orphan.restore(cleanup); err != nil {
				t.Error(err)
			}
		})
	}
	if code, _, err := host.Exec(ctx, []string{"rm", "-f", "/tmp/watching"}); err != nil || code != 0 {
		t.Fatalf("end the observer: exit %d, %v", code, err)
	}
	r := <-found
	if r.err != nil {
		t.Fatalf("observer: %v; apply: %v", r.err, orphan.applyErr)
	}
	if err := json.Unmarshal([]byte(r.out), orphan); err != nil {
		t.Fatalf("observer: %q: %v", r.out, err)
	}
	if orphan.restore == nil {
		t.Fatalf("apply returned no lease: %v", orphan.applyErr)
	}
	if orphan.Missed == "" {
		if _, unconfirmed := supervised.Unconfirmed(orphan.applyErr); !unconfirmed {
			t.Fatalf("apply with a killed supervisor returned %v", orphan.applyErr)
		}
		if limit.read(ctx) == baseline {
			return orphan
		}
		orphan.Missed = "the command stopped after its write"
	} else if orphan.applyErr != nil {
		t.Fatalf("apply without an injection (%s): %v", orphan.Missed, orphan.applyErr)
	}
	t.Logf("LIMIT_SUPERVISOR_DEATH missed: %s", orphan.Missed)
	if err := orphan.restore(ctx); err != nil {
		t.Fatal(err)
	}
	return nil
}
