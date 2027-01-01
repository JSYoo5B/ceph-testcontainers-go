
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
