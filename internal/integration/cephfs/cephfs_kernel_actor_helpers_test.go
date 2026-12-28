//go:build integration && ci_optional && (ci_batch_cephfs_kernel_mount || ci_batch_cephfs_mixed_takeover)

package cephfs_test

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/kernelmount"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

// kernelActorImage is the ordinary SUT that runs the file actors: Python
// with no Ceph tool, configuration or credential.
const kernelActorImage = "python:3.13.5-alpine3.22"

// kernelActorScript is a file worker in the SUT. It opens one file of the
// handed-off tree once, keeps that descriptor and its process for its whole
// run and performs one command at a time: the test writes cmd-<n> into the
// actor's work directory (the SUT's own /tmp, not the mount) and the actor
// answers with receipt-<n>, which carries its process, descriptor, mount and
// inode identity (the device and inode are those of the descriptor when it
// was opened, so that a receipt does not depend on a working mount). An
// operation that fails reports its errno; nothing is retried or reopened.
// Arguments: work directory, token, file.
const kernelActorScript = `
import errno, fcntl, hashlib, json, os, struct, sys, time
workdir, token, path = sys.argv[1:4]
fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o644)
opened = os.fstat(fd)
def identity():
    with open("/proc/self/stat") as f:
        stat = f.read()
    start = int(stat[stat.rfind(")")+2:].split()[19])
    with open("/proc/self/fdinfo/%d" % fd) as f:
        mount = int([line.split()[1] for line in f if line.startswith("mnt_id:")][0])
    return dict(pid=os.getpid(), start_ticks=start, fd=fd, mount_id=mount,
                dev="%d:%d" % (os.major(opened.st_dev), os.minor(opened.st_dev)), inode=opened.st_ino)
def publish(seq, **fields):
    fields.update(token=token, seq=seq, identity=identity())
    target = "%s/receipt-%d" % (workdir, seq)
    with open(target + ".tmp", "w") as out:
        json.dump(fields, out)
    os.rename(target + ".tmp", target)
def pattern(offset, size):
    return bytes((offset + i) % 251 for i in range(size))
def quota(directory, name):
    try:
        return int(os.getxattr(directory, name))
    except OSError as error:
        if error.errno == errno.ENODATA:
            return 0
        raise
# The actor can inspect a sibling thread's syscall without ptrace access
# to another process. A single write on the held descriptor separates
# waiting for write capabilities from pathname lookup and the later fsync.
def checkpoint_write(data, result):
    try:
        result["written"] = os.pwrite(fd, data, 0)
        os.fsync(fd)
        result["synced"] = True
    except OSError as error:
        result["errno"] = error.errno or -1
def run(op, a):
    global writer, result_write
    if op == "start-write":
        import threading
        result_write = {}
        writer = threading.Thread(target=checkpoint_write, args=(bytes.fromhex(a["hex"]), result_write))
        writer.start()
        return {}
    if op == "pending-write":
        # Linux pwrite64 syscall numbers in the container's native ABI.
        number = {"x86_64": 18, "aarch64": 68}[os.uname().machine]
        deadline = time.monotonic() + 5
        while writer.is_alive() and time.monotonic() < deadline:
            with open("/proc/self/task/%d/syscall" % writer.native_id) as f:
                fields = f.read().split()
            if (len(fields) >= 5 and fields[0] == str(number) and int(fields[1], 0) == fd
                    and int(fields[3], 0) == a["size"] and int(fields[4], 0) == 0):
                return dict(pending=True)
            time.sleep(.01)
        return dict(pending=False)
    if op == "finish-write":
        writer.join(30)
        return dict(timed_out=True) if writer.is_alive() else result_write
    if op in ("lock", "unlock"):
        mode = fcntl.LOCK_UN if op == "unlock" else fcntl.LOCK_EX | fcntl.LOCK_NB
        fcntl.lockf(fd, mode, a["len"], a["start"], os.SEEK_SET)
        return {}
    if op == "getlk":
        got = struct.unpack("hhqqi4x", fcntl.fcntl(fd, fcntl.F_GETLK, struct.pack("hhqqi4x", fcntl.F_WRLCK, os.SEEK_SET, a["start"], a["len"], 0)))
        return dict(lock=dict(type=got[0], start=got[2], len=got[3]))
    if op == "pwrite":
        data = bytes.fromhex(a["hex"]) if "hex" in a else pattern(a["offset"], a["size"])
        written = os.pwrite(fd, data, a["offset"])
        os.fsync(fd)
        return dict(written=written)
    if op == "pread":
        data = os.pread(fd, a["size"], a["offset"])
        return dict(size=len(data), sha256=hashlib.sha256(data).hexdigest())
    if op == "observe":
        started, samples = time.monotonic(), 0
        while True:
            value = quota(a["dir"], a["name"])
            samples += 1
            if value == a["want"]:
                return dict(value=value, samples=samples, observed_ms=int((time.monotonic()-started)*1000))
            if time.monotonic() - started > a["timeout"]:
                return dict(value=value, samples=samples, timed_out=True)
            time.sleep(0.2)
    if op == "series":
        started, acked, attempts, failure = time.monotonic(), a["offset"], 0, 0
        while acked <= a["limit"] + a["overshoot"] and time.monotonic() - started < a["timeout"]:
            attempts += 1
            try:
                if os.pwrite(fd, pattern(acked, a["chunk"]), acked) != a["chunk"]:
                    raise RuntimeError("short write")
                os.fsync(fd)
            except OSError as error:
                failure = error.errno
                break
            acked += a["chunk"]
            time.sleep(0.05)
        return dict(acked=acked, attempts=attempts, failure=failure, size=os.fstat(fd).st_size,
                    elapsed_ms=int((time.monotonic()-started)*1000))
    if op == "xattrs":
        return dict(values={name: quota(a["dir"], name) for name in a["names"]})
    if op == "create":
        created = os.open(a["path"], os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o644)
        try:
            data = bytes.fromhex(a["hex"])
            os.write(created, data)
            os.fsync(created)
            st = os.fstat(created)
            return dict(inode=st.st_ino, size=st.st_size)
        finally:
            os.close(created)
    if op == "overwrite":
        other = os.open(a["path"], os.O_RDWR)
        try:
            written = os.pwrite(other, bytes.fromhex(a["hex"]), 0)
            os.fsync(other)
            return dict(written=written)
        finally:
            os.close(other)
    if op == "stat":
        st = os.stat(a["path"])
        return dict(inode=st.st_ino, size=st.st_size)
    if op == "close":
        os.close(fd)
        return {}
    raise RuntimeError("unknown op " + op)
publish(0)
seq = 0
while True:
    seq += 1
    name = "%s/cmd-%d" % (workdir, seq)
    deadline = time.monotonic() + 1800
    while not os.path.exists(name):
        if time.monotonic() > deadline:
            sys.exit("command %d did not arrive" % seq)
        time.sleep(0.05)
    with open(name) as f:
        cmd = json.load(f)
    result, closed = dict(errno=0), False
    try:
        result.update(run(cmd["op"], cmd))
        closed = cmd["op"] == "close"
    except OSError as error:
        result["errno"] = error.errno or -1
        result["error"] = os.strerror(error.errno) if error.errno else str(error)
    if closed:
        target = "%s/receipt-%d" % (workdir, seq)
        with open(target + ".tmp", "w") as out:
            json.dump(dict(token=token, seq=seq, op="close", errno=0, closed=True, pid=os.getpid()), out)
        os.rename(target + ".tmp", target)
        break
    publish(seq, op=cmd["op"], **result)
`

// kernelActorIdentity is the process, descriptor, mount and inode of an
// actor. MountID is the bind's ID in the SUT's mount namespace; Device is the
// superblock's major:minor, which the fixture's Mount.SuperblockDevice names.
type kernelActorIdentity struct {
	PID        int    `json:"pid"`
	StartTicks int64  `json:"start_ticks"`
	FD         int    `json:"fd"`
	MountID    int    `json:"mount_id"`
	Device     string `json:"dev"`
	Inode      uint64 `json:"inode"`
}

// kernelActorReceipt is one answer of kernelActorScript.
type kernelActorReceipt struct {
	Token    string              `json:"token"`
	Seq      int                 `json:"seq"`
	Op       string              `json:"op"`
	Identity kernelActorIdentity `json:"identity"`
	Errno    int                 `json:"errno"`
	Error    string              `json:"error"`
	Closed   bool                `json:"closed"`
	PID      int                 `json:"pid"`
	Lock     *fcntlLockView      `json:"lock"`
	Written  int                 `json:"written"`
	Pending  bool                `json:"pending"`
	Synced   bool                `json:"synced"`
	Size     int64               `json:"size"`
	SHA256   string              `json:"sha256"`
	Inode    uint64              `json:"inode"`
	// Observe.
	Value      uint64 `json:"value"`
	Samples    uint64 `json:"samples"`
	ObservedMS *int64 `json:"observed_ms"`
	TimedOut   bool   `json:"timed_out"`
	// Series.
	Acked     int64  `json:"acked"`
	Attempts  uint64 `json:"attempts"`
	Failure   int    `json:"failure"`
	ElapsedMS *int64 `json:"elapsed_ms"`
	// Xattrs.
	Values map[string]uint64 `json:"values"`
}

// kernelActor drives kernelActorScript in a SUT container.
type kernelActor struct {
	ctr     testcontainers.Container
	name    string
	dir     string
	token   string
	seq     int
	closed  bool
	First   kernelActorReceipt
	stopped bool
}

// startKernelActor starts an actor in ctr that opens path, and registers a
// bounded stop: the actor is killed and its exit confirmed from /proc, and
// a process that does not exit, such as one in an uninterruptible kernel
// wait, is reported as retained instead of released.
func startKernelActor(t *testing.T, ctx context.Context, ctr testcontainers.Container, name, path string) *kernelActor {
	t.Helper()
	nonce := make([]byte, 8)
	if _, err := rand.Read(nonce); err != nil {
		t.Fatal(err)
	}
	a := &kernelActor{ctr: ctr, name: name, dir: "/tmp/ctg-actor-" + name, token: hex.EncodeToString(nonce)}
	// The copy, the launch and the first receipt share one deadline.
	deadline := time.Now().Add(2 * time.Minute)
	launchCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if err := ctr.CopyToContainer(launchCtx, []byte(kernelActorScript), "/tmp/ctg-actor.py", 0o644); err != nil {
		t.Fatal(err)
	}
	if code, out, err := harness.SessionExec(launchCtx, ctr, "sh", "-c", `mkdir -p "$1" && nohup python3 /tmp/ctg-actor.py "$1" "$2" "$3" > "$1/log" 2>&1 &`, "sh", a.dir, a.token, path); err != nil || code != 0 {
		t.Fatalf("launch actor %s: exit %d: %v: %s", name, code, err, out)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := a.stop(cleanup); err != nil {
			t.Errorf("actor %s: %v", name, err)
		}
	})
	a.First = a.receipt(t, ctx, 0, deadline)
	if a.First.Identity.PID <= 0 || a.First.Identity.Inode == 0 {
		t.Fatalf("actor %s started without identity: %+v", name, a.First)
	}
	return a
}

// do sends one command and waits up to limit for its receipt, which must
// come from the same process, descriptor, mount and inode as the first.
func (a *kernelActor) do(t *testing.T, ctx context.Context, limit time.Duration, op string, args map[string]any) kernelActorReceipt {
	t.Helper()
	r := a.send(t, ctx, limit, op, args)
	if r.Identity != a.First.Identity {
		t.Fatalf("actor %s answered %s from %+v, started as %+v", a.name, op, r.Identity, a.First.Identity)
	}
	return r
}

func (a *kernelActor) send(t *testing.T, ctx context.Context, limit time.Duration, op string, args map[string]any) kernelActorReceipt {
	t.Helper()
	if a.closed {
		t.Fatalf("actor %s is closed", a.name)
	}
	cmd := map[string]any{"op": op}
	for k, v := range args {
		cmd[k] = v
	}
	data, err := json.Marshal(cmd)
	if err != nil {
		t.Fatal(err)
	}
	a.seq++
	// The submission and the receipt share the request's deadline: a Docker
	// exec that stalls past it fails the request instead of extending it.
	deadline := time.Now().Add(limit)
	submitCtx, cancel := context.WithDeadline(ctx, deadline)
	code, out, err := harness.SessionExec(submitCtx, a.ctr, "sh", "-c", `printf %s "$1" > "$2.tmp" && mv "$2.tmp" "$2"`, "sh", string(data), a.dir+"/cmd-"+strconv.Itoa(a.seq))
	cancel()
	if err != nil || code != 0 {
		t.Fatalf("actor %s: submit %s within %s: exit %d: %v: %s; %s", a.name, op, limit, code, err, out, a.describe(context.Background()))
	}
	r := a.receipt(t, ctx, a.seq, deadline)
	if r.Op != op {
		t.Fatalf("actor %s answered %q for %q", a.name, r.Op, op)
	}
	return r
}

// close closes the actor's descriptor and ends its process.
func (a *kernelActor) close(t *testing.T, ctx context.Context) {
	t.Helper()
	if r := a.send(t, ctx, time.Minute, "close", nil); !r.Closed || r.PID != a.First.Identity.PID {
		t.Fatalf("actor %s close: %+v", a.name, r)
	}
	a.closed = true
	if err := a.stop(ctx); err != nil {
		t.Fatal(err)
	}
}

// receipt waits until deadline for receipt seq; every read of it runs under
// that deadline, and a receipt read after it is refused. When it does not
// come, the failure reports, under a separate bound, the actor's process
// state and kernel wait channel: a process blocked in the kernel keeps its
// operation and is not released by the test's deadline.
func (a *kernelActor) receipt(t *testing.T, ctx context.Context, seq int, deadline time.Time) kernelActorReceipt {
	t.Helper()
	path := fmt.Sprintf("%s/receipt-%d", a.dir, seq)
	pollCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	for {
		code, out, err := harness.SessionExec(pollCtx, a.ctr, "cat", path)
		if pollCtx.Err() != nil || !time.Now().Before(deadline) {
			t.Fatalf("actor %s gave no receipt %d by its deadline: %s", a.name, seq, a.describe(context.Background()))
		}
		if err == nil && code == 0 {
			var r kernelActorReceipt
			decoder := json.NewDecoder(strings.NewReader(out))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&r); err != nil {
				t.Fatalf("actor %s receipt %d: %v: %q", a.name, seq, err, out)
			}
			if r.Token != a.token || r.Seq != seq {
				t.Fatalf("actor %s receipt %d belongs to another run: %+v", a.name, seq, r)
			}
			return r
		}
		select {
		case <-pollCtx.Done():
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// describe reports the actor's process state, kernel wait channel and log.
func (a *kernelActor) describe(ctx context.Context) string {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	pid := a.First.Identity.PID
	_, out, err := harness.SessionExec(ctx, a.ctr, "sh", "-c", fmt.Sprintf(
		`if [ -d /proc/%[1]d ]; then echo "state=$(cut -d' ' -f3 /proc/%[1]d/stat) wchan=$(cat /proc/%[1]d/wchan)"; else echo exited; fi; tail -c 2048 %[2]s/log`, pid, a.dir))
	if err != nil {
		return fmt.Sprintf("pid %d: %v", pid, err)
	}
	return fmt.Sprintf("pid %d: %s", pid, strings.TrimSpace(out))
}

// kernelActorStopProbe checks the actor process $1 started at clock tick $2
// and kills it while it runs. Exit 3: the PID is gone; 4: the PID belongs to
// another process; 5: the process is a zombie (the SUT's sleep does not reap
// it); 0: it ran and was sent SIGKILL; 6: its state could not be read while
// its /proc entry exists.
const kernelActorStopProbe = `p=/proc/$1
[ -d "$p" ] || exit 3
s=$(cat "$p/stat" 2>/dev/null) || { [ -d "$p" ] && exit 6; exit 3; }
rest=${s##*) }
[ "$rest" != "$s" ] || exit 6
set -f
set -- $rest
[ $# -ge 20 ] || exit 6
[ "${20}" = "$ticks" ] || exit 4
[ "$1" != Z ] || exit 5
kill -9 "$pid" 2>/dev/null
exit 0`

// stop kills the actor and confirms from /proc, within 30 seconds, that
// its process is gone, a zombie or replaced by another process with its PID.
// Every probe runs under that deadline, and a probe answered after it
// confirms nothing. A process that stays, such as one in an uninterruptible
// kernel wait, one whose state cannot be read, or one whose exit cannot be
// confirmed by the deadline, is reported as retained, with its state read
// under a separate bound.
func (a *kernelActor) stop(ctx context.Context) error {
	if a.stopped || a.First.Identity.PID == 0 {
		return nil
	}
	pid := a.First.Identity.PID
	stopCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		code, out, err := harness.SessionExec(stopCtx, a.ctr, "sh", "-c", "pid=$1 ticks=$2; "+kernelActorStopProbe, "sh",
			strconv.Itoa(pid), strconv.FormatInt(a.First.Identity.StartTicks, 10))
		if stopCtx.Err() != nil || err != nil {
			return fmt.Errorf("actor process retained: its exit after SIGKILL was not confirmed within 30s (%v): %s", err, a.describe(context.Background()))
		}
		switch code {
		case 3, 4, 5:
			a.stopped = true
			return nil
		case 0, 6:
			// Killed but not yet confirmed, or its state was unreadable.
		default:
			return fmt.Errorf("stop pid %d exited %d: %s", pid, code, out)
		}
		select {
		case <-stopCtx.Done():
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// startKernelActorSUT starts the ordinary Python SUT with m's tree at /data.
func startKernelActorSUT(t *testing.T, ctx context.Context, m *kernelmount.Container) testcontainers.Container {
	t.Helper()
	sut, err := testcontainers.Run(ctx, kernelActorImage, testcontainers.WithEntrypoint("sleep", "infinity"), m.WithMount("/data"))
	testcontainers.CleanupContainer(t, sut)
	if err != nil {
		t.Fatal(err)
	}
	return sut
}

// requireActorOnMount requires the actor's descriptor to be on m's
// superblock.
func requireActorOnMount(t *testing.T, a *kernelActor, m *kernelmount.Container) {
	t.Helper()
	if a.First.Identity.Device != m.Mount.SuperblockDevice {
		t.Fatalf("actor %s's descriptor is on device %s, the mount's superblock is %s", a.name, a.First.Identity.Device, m.Mount.SuperblockDevice)
	}
}

// cephFSAdminFiles is an administrator's libcephfs client in the toolkit,
// independent of every kernel client: it reads files, or sets an xattr on a
// directory, and reports the files' inode, size and SHA-256 or errno and the
// directory's quota and recursive counts. Arguments: filesystem, mode
// ("read" or "set"), directory, xattr name, value, file paths.
const cephFSAdminFiles = `
import cephfs, errno, hashlib, json, os, sys
filesystem, mode, directory, name, value = sys.argv[1:6]
paths = sys.argv[6:]
fs = cephfs.LibCephFS(conffile="/etc/ceph/ceph.conf")
fs.conf_set("client_mount_timeout", "30")
fs.mount(filesystem_name=filesystem.encode())
def number(path, attr):
    try:
        return int(fs.getxattr(path, attr))
    except cephfs.Error as error:
        if error.errno == errno.ENODATA:
            return 0
        raise
try:
    out = dict(client=fs.get_instance_id(), files={})
    if directory:
        d = directory.encode()
        if mode == "set":
            fs.setxattr(d, name, value.encode(), 0)
        out["dir"] = {attr: number(d, attr) for attr in ("ceph.quota.max_bytes", "ceph.quota.max_files", "ceph.dir.rfiles", "ceph.dir.rsubdirs", "ceph.dir.rentries", "ceph.dir.rbytes")}
    for path in paths:
        try:
            stat = fs.stat(path.encode())
            fd = fs.open(path.encode(), os.O_RDONLY, 0)
            try:
                data = fs.read(fd, 0, stat.st_size + 1)
            finally:
                fs.close(fd)
            out["files"][path] = dict(inode=stat.st_ino, size=len(data), sha256=hashlib.sha256(data).hexdigest())
        except cephfs.Error as error:
            out["files"][path] = dict(errno=error.errno)
    print(json.dumps(out))
finally:
    fs.unmount()
    fs.shutdown()
`

type cephFSAdminFile struct {
	Inode  uint64 `json:"inode"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
	Errno  int    `json:"errno"`
}

type cephFSAdminResult struct {
	Client uint64                     `json:"client"`
	Dir    map[string]uint64          `json:"dir"`
	Files  map[string]cephFSAdminFile `json:"files"`
}

// cephFSAdmin runs cephFSAdminFiles in the cluster's toolkit and fails the
// test when it does not complete.
func cephFSAdmin(t *testing.T, ctx context.Context, cluster *ceph.Container, filesystem, mode, directory, name, value string, paths ...string) cephFSAdminResult {
	t.Helper()
	out, err := runCephFSAdmin(ctx, cluster, filesystem, mode, directory, name, value, paths...)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// runCephFSAdmin runs cephFSAdminFiles in the cluster's toolkit. The toolkit
// lookup and the command both end with ctx, so a caller's deadline bounds
// an in-flight read.
func runCephFSAdmin(ctx context.Context, cluster *ceph.Container, filesystem, mode, directory, name, value string, paths ...string) (cephFSAdminResult, error) {
	toolkit, err := cluster.ClientContainer(ctx)
	if err != nil {
		return cephFSAdminResult{}, fmt.Errorf("administrator %s: toolkit: %w", mode, err)
	}
	argv := append([]string{"python3", "-c", cephFSAdminFiles, filesystem, mode, directory, name, value}, paths...)
	result, err := cluster.RunNativeCommand(ctx, toolkit, ceph.NativeCommand{
		Argv: argv, Timeout: time.Minute, MaxStdout: 64 << 10, MaxStderr: 16 << 10, Label: "CephFS administrator reader",
	})
	if err != nil || result.ExitCode != 0 || !result.Complete() {
		return cephFSAdminResult{}, fmt.Errorf("administrator %s: exit=%d err=%v stderr=%.512s", mode, result.ExitCode, err, result.Stderr)
	}
	var out cephFSAdminResult
	if err := json.Unmarshal([]byte(harness.LastJSONLine(string(result.Stdout))), &out); err != nil || out.Client == 0 {
		return cephFSAdminResult{}, fmt.Errorf("administrator output: %v: %s", err, result.Stdout)
	}
	return out, nil
}

// patternHex is the hex of n bytes of seed repeated.
func patternHex(seed string, n int) string {
	return hex.EncodeToString([]byte(strings.Repeat(seed, n/len(seed)+1)[:n]))
}

// patternDigest is the hex SHA-256 of the n bytes of seed repeated, the
// bytes that patternHex encodes.
func patternDigest(seed string, n int) string {
	sum := sha256.Sum256([]byte(strings.Repeat(seed, n/len(seed)+1)[:n]))
	return hex.EncodeToString(sum[:])
}
