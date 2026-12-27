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
// argv[2], stops it with SIGSTOP and kills its supervisor with SIGKILL. It
// prints the command's PID and start time, or why it missed the command; a
// caller whose apply call returned ends the wait by removing /tmp/watching.
// state prints the state of the process argv[2] that started at argv[3], or
// "gone"; resume continues it.
//
// Every signal goes to a pidfd. The process is identified after its pidfd was
// opened: a signal that the pidfd delivers reaches the identified process,
// since its PID cannot be reused while it lives.
const limitOrphanScript = `
import ctypes, json, os, select, signal, sys, time

class Missed(Exception):
    pass

class Host:
    def __init__(self):
        self.libc = ctypes.CDLL(None, use_errno=True)

    def call(self, *args):
        result = self.libc.syscall(*args)
        if result < 0:
            raise OSError(ctypes.get_errno(), os.strerror(ctypes.get_errno()))
        return result

    # Python has no pidfd functions before 3.9. The numbers are the same on
    # every architecture.
    def open(self, pid):
        return self.call(434, int(pid), 0)

    def send(self, fd, sig):
        self.call(424, fd, int(sig), None, 0)

    def close(self, fd):
        os.close(fd)

    def alive(self, fd):
        return not select.select([fd], [], [], 0)[0]

    def argv(self, pid):
        with open("/proc/%s/cmdline" % pid, "rb") as f:
            return f.read().split(b"\0")[:-1]

    def cgroup(self, pid):
        with open("/proc/%s/cgroup" % pid) as f:
            return f.read()

    def stat(self, pid):
        with open("/proc/%s/stat" % pid) as f:
            fields = f.read().rsplit(")", 1)[1].split()
        return {"state": fields[0], "ppid": int(fields[1]), "start": fields[19]}

def applies(argv, target):
    if len(argv) != 5 or argv[1:3] != [b"-I", b"-c"]:
        return False
    try:
        request = json.loads(argv[4])
    except ValueError:
        return False
    return isinstance(request, dict) and request.get("container") == target and bool(request.get("change")) and not request.get("restore")

def supervises(argv, command):
    return len(argv) == len(command) + 6 and argv[1] == b"-c" and b"TC_SUPERVISED" in argv[2] and argv[6:] == command

def orphan(host, pid, target):
    """Stops the command pid and kills its supervisor. None: not the command."""
    child = host.open(pid)
    try:
        command = host.argv(pid)
        if applies(command, target):
            return stop(host, child, pid, command)
    finally:
        host.close(child)

def stop(host, child, pid, command):
    supervisor = None
    try:
        host.send(child, signal.SIGSTOP)
        deadline = time.monotonic() + 5
        while host.stat(pid)["state"] != "T":
            if not host.alive(child) or time.monotonic() > deadline:
                raise Missed("the command did not stop")
            time.sleep(0.001)
        parent = host.stat(pid)["ppid"]
        supervisor = host.open(parent)
        if not supervises(host.argv(parent), command) or host.cgroup(parent) != host.cgroup(pid):
            raise Missed("the parent of the command is not its supervisor")
        found = host.stat(pid)
        if found["ppid"] != parent or not host.alive(child):
            raise Missed("the command lost its supervisor")
        host.send(supervisor, signal.SIGKILL)
        return {"pid": str(pid), "start": found["start"]}
    except (FileNotFoundError, ProcessLookupError):
        missed = "the command or its supervisor ended"
    except Missed as e:
        missed = str(e)
    finally:
        if supervisor is not None:
            host.close(supervisor)
    try:
        host.send(child, signal.SIGCONT)
    except ProcessLookupError:
        pass
    raise Missed(missed)

def watch(host, target):
    known = set(os.listdir("/proc"))
    open("/tmp/watching", "w").close()
    while os.path.exists("/tmp/watching"):
        for pid in os.listdir("/proc"):
            if not pid.isdigit() or pid in known:
                continue
            try:
                found = orphan(host, pid, target)
            except (FileNotFoundError, ProcessLookupError):
                found = None
            if found:
                return found
    raise Missed("no command applied the limit")

def main(op, target, start=None):
    host = Host()
    if op == "orphan":
        try:
            print(json.dumps(watch(host, target)))
        except Missed as e:
            print(json.dumps({"missed": str(e)}))
        return
    now = None
    try:
        process = host.open(target)
        now = host.stat(target)
        if now["start"] == start and op == "resume":
            host.send(process, signal.SIGCONT)
    except (FileNotFoundError, ProcessLookupError):
        now = None
    print("gone" if now is None or now["start"] != start or now["state"] in "ZX" else now["state"])

if __name__ == "__main__":
    main(*sys.argv[1:])
`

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
