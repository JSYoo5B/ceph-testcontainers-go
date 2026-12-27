//go:build all || integration

package integration_test

import (
	"context"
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
// argv[2], stops it with SIGSTOP and kills its supervisor with SIGKILL.
// state prints the state of the process argv[2] that started at argv[3], or
// "gone"; resume continues it.
const limitOrphanScript = `
import json, os, signal, sys, time

def stat(pid):
    with open("/proc/%s/stat" % pid) as f:
        fields = f.read().rsplit(")", 1)[1].split()
    return {"state": fields[0], "ppid": int(fields[1]), "start": fields[19]}

def applies(pid, target):
    with open("/proc/%s/cmdline" % pid, "rb") as f:
        argv = f.read().split(b"\0")[:-1]
    if len(argv) != 5 or argv[1:3] != [b"-I", b"-c"]:
        return False
    try:
        request = json.loads(argv[4])
    except ValueError:
        return False
    return isinstance(request, dict) and request.get("container") == target and bool(request.get("change")) and not request.get("restore")

op, target = sys.argv[1:3]
if op == "orphan":
    known = set(os.listdir("/proc"))
    open("/tmp/watching", "w").close()
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        for pid in os.listdir("/proc"):
            if not pid.isdigit() or pid in known:
                continue
            try:
                if not applies(pid, target):
                    continue
                os.kill(int(pid), signal.SIGSTOP)
                found = stat(pid)
                os.kill(found["ppid"], signal.SIGKILL)
            except (FileNotFoundError, ProcessLookupError):
                continue
            os.unlink("/tmp/watching")
            print(json.dumps({"pid": pid, "start": found["start"]}))
            sys.exit(0)
    sys.exit("no controller command applied a limit")
try:
    now = stat(target)
except (FileNotFoundError, ProcessLookupError):
    now = None
if now is None or now["start"] != sys.argv[3] or now["state"] in "ZX":
    print("gone")
elif op == "resume":
    os.kill(int(target), signal.SIGCONT)
else:
    print(now["state"])
`

// limitUnderSupervisorDeath is one limit kind of testLimitAfterSupervisorDeath.
type limitUnderSupervisorDeath struct {
	target testcontainers.Container
	// read reads the native limit file of the target.
	read func(context.Context) string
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
			restore, status, applyErr := limit.apply(ctx)
			if restore != nil {
				t.Cleanup(func() {
					cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
					defer cancel()
					if err := restore(cleanup); err != nil {
						t.Error(err)
					}
				})
			}
			r := <-found
			if r.err != nil {
				t.Fatalf("observer: %v; apply: %v", r.err, applyErr)
			}
			var orphan struct{ PID, Start string }
			if err := json.Unmarshal([]byte(r.out), &orphan); err != nil {
				t.Fatalf("observer: %q: %v", r.out, err)
			}
			if _, unconfirmed := supervised.Unconfirmed(applyErr); !unconfirmed || restore == nil {
				t.Fatalf("apply with a killed supervisor returned %v", applyErr)
			}
			if got := state(t, orphan.PID, orphan.Start); got != "T\n" {
				t.Fatalf("the command is %q, want stopped", got)
			}
			if err := status(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("Status beside the unconfirmed command: %v", err)
			}
			before := limit.read(ctx)
			if late {
				if _, err := run("resume", orphan.PID, orphan.Start); err != nil {
					t.Fatal(err)
				}
				for before == baseline {
					select {
					case <-ctx.Done():
						t.Fatal("the resumed command never wrote its limit")
					case <-time.After(50 * time.Millisecond):
					}
					before = limit.read(ctx)
				}
			}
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
