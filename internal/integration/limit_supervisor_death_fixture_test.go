//go:build all || (integration && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

package integration_test

import (
	"os/exec"
	"testing"
)

// limitOrphanCases runs orphan of limitOrphanScript against a process table in
// memory: it signals no real process. A pidfd is the process object itself.
const limitOrphanCases = `
import signal, sys
scope = {"__name__": "cases"}
exec(sys.argv[1], scope)

COMMAND = [b"python3", b"-I", b"-c", b"control", b'{"container":"target","change":{"memory.high":"1"}}']
SUPERVISOR = [b"python3", b"-c", b"TC_SUPERVISED", b"1", b"1", b"1"]

class Process:
    def __init__(self, argv, ppid=1, cgroup="helper"):
        self.argv, self.ppid, self.cgroup, self.state, self.dead = argv, ppid, cgroup, "S", False

class Host:
    """hook(host, step, pid) changes the table before a step."""
    def __init__(self, hook):
        self.table = {10: Process(COMMAND, 9), 9: Process(SUPERVISOR + COMMAND), 1: Process([b"runtime"])}
        self.hook, self.sent, self.open_fds, self.names = hook, [], 0, {id(p): pid for pid, p in self.table.items()}
        self.all = list(self.table.values())
    def at(self, step, pid):
        self.hook(self, step, pid)
        if pid not in self.table: raise ProcessLookupError()
        return self.table[pid]
    def open(self, pid):
        process = self.at("open", pid)
        self.open_fds += 1
        return process
    def close(self, fd): self.open_fds -= 1
    def alive(self, fd): return not fd.dead
    def argv(self, pid): return self.at("argv", pid).argv
    def cgroup(self, pid): return self.at("cgroup", pid).cgroup
    def stat(self, pid):
        p = self.at("stat", pid)
        return {"state": p.state, "ppid": p.ppid, "start": "7"}
    def send(self, fd, sig):
        self.hook(self, sig.name, None)
        if fd.dead: raise ProcessLookupError()
        self.sent.append((self.names.get(id(fd), "stranger"), sig.name))
        fd.state = {"SIGSTOP": "T", "SIGCONT": "S"}.get(sig.name, fd.state)
    def end(self, pid, successor=None):
        self.table.pop(pid).dead = True
        if successor: self.table[pid] = successor
        for p in self.table.values():
            if p.ppid == pid: p.ppid = 1

def when(step, pid, action):
    done = []
    def hook(host, at, on):
        if (at, on) == (step, pid) and not done:
            done.append(1)
            action(host)
    return hook

STOPPED = [(10, "SIGSTOP"), (10, "SIGCONT")]
stranger = lambda: Process([b"stranger"])
cases = {
    "supervised": (lambda *a: None, [(10, "SIGSTOP"), (9, "SIGKILL")], True),
    "parent ends before it is read": (when("stat", 10, lambda h: h.end(9)), STOPPED, False),
    "parent ends before its handle": (when("open", 9, lambda h: h.end(9)), STOPPED, False),
    "parent PID is reused before its handle": (when("open", 9, lambda h: h.end(9, stranger())), STOPPED, False),
    "parent PID is reused by a supervisor of the same command": (when("open", 9, lambda h: h.end(9, Process(SUPERVISOR + COMMAND))), STOPPED, False),
    "parent PID is reused after its handle": (when("argv", 9, lambda h: h.end(9, stranger())), STOPPED, False),
    "parent ends after it was identified": (when("cgroup", 10, lambda h: h.end(9)), STOPPED, False),
    "parent ends before the kill": (when("SIGKILL", None, lambda h: h.end(9)), STOPPED, False),
    "supervisor of another command": (when("open", 9, lambda h: setattr(h.table[9], "argv", SUPERVISOR + COMMAND[:4] + [b"{}"])), STOPPED, False),
    "supervisor in another container": (when("open", 9, lambda h: setattr(h.table[9], "cgroup", "other")), STOPPED, False),
    "command PID is reused before its handle": (when("open", 10, lambda h: h.end(10, stranger())), [], False),
    "command ends before the stop": (when("SIGSTOP", None, lambda h: h.end(10, stranger())), [], False),
}
failed = False
for name, (hook, want, stopped) in cases.items():
    host = Host(hook)
    try:
        found = scope["orphan"](host, 10, "target")
    except scope["Missed"]:
        found = None
    if host.sent != want or bool(found) != stopped or host.open_fds:
        failed = True
        print("%s: sent %s, want %s; found %s; %d handles open" % (name, host.sent, want, found, host.open_fds))
sys.exit(failed)
`

// TestLimitOrphanSignalsOnlyTheIdentifiedProcesses kills only the supervisor of
// the stopped command, and continues the command without a kill when the
// supervisor ends or its PID is reused at any step.
func TestLimitOrphanSignalsOnlyTheIdentifiedProcesses(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(python, "-I", "-c", limitOrphanCases, limitOrphanScript).CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
}
