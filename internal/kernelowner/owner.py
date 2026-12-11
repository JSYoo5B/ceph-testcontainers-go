"""Owner records and native operations of kernel client fixtures.

The script runs in a privileged helper container with the host PID namespace,
the engine's /dev and the state directory /run/ctg-kernel-clients/state bound
at /ctg/state. Every command prints one JSON object and exits 0; the object's status
says what happened. It never prints a key, a secret mount option or file data.

A record is the ownership of one mapping or mount. It is written under the
engine lock before the kernel is asked for anything (phase intent) and
completed with the observed native identity afterwards (phase confirmed). It
names the lease of the helper that owns it: the helper's main process holds
an exclusive flock on the lease file for its whole life, so a free lease means
that the owner's helper is gone. A mutating command holds the engine lock, and
passes it to its children, until it ends: a lock that stays held after its
owner's helper went is a command still running in the kernel.
"""

import base64
import ctypes
import errno
import fcntl
import json
import os
import re
import signal
import subprocess
import sys
import time

ENGINE_DIR = "/run/ctg-kernel-clients"
ROOT = os.environ.get("CTG_KERNEL_ROOT", "/ctg")
PROC = os.environ.get("CTG_KERNEL_PROC", "/proc")
SYS = os.environ.get("CTG_KERNEL_SYS", "/sys")
STATE = ROOT + "/state"
RECORDS = STATE + "/records"
LEASES = STATE + "/leases"
LOCK = STATE + "/lock"
LOCK_OWNER = STATE + "/lock.owner"
MOUNTS = ENGINE_DIR + "/mounts"
BUS = SYS + "/bus/rbd"
VERSION = 1
ID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$")
ATTRS = ("cluster_fsid", "pool", "pool_ns", "name", "image_id", "current_snap", "snap_id", "client_id", "size", "major", "minor")
# Unresolved outcomes refuse a new mapping or mount until recovery.
UNRESOLVED = ("orphaned", "retained", "ambiguous", "pending", "inaccessible")
CLONE_NEWNS, CLONE_NEWNET = 0x00020000, 0x40000000
MS_RDONLY, MS_BIND, MS_PRIVATE = 1, 4096, 1 << 18


def emit(**result):
    print(json.dumps(result, sort_keys=True))
    sys.stdout.flush()
    sys.exit(0)


def refuse(kind, message, **extra):
    emit(status="refused", kind=kind, message=message, **extra)


class Unreadable(Exception):
    """Evidence that exists but cannot be read. A record whose evidence is
    unreadable is inaccessible: it is kept, never released or retired."""


def strict_read(path):
    try:
        with open(path) as f:
            return f.read().strip()
    except OSError as e:
        raise Unreadable("cannot read %s: %s" % (path, e.strerror or e)) from e


def read(path, default=""):
    try:
        with open(path) as f:
            return f.read().strip()
    except OSError:
        return default


def boot_or_empty():
    try:
        return boot_id()
    except Unreadable:
        return ""


def boot_id():
    value = strict_read(PROC + "/sys/kernel/random/boot_id")
    if not value:
        raise Unreadable("the engine kernel's boot ID is empty")
    return value


def now():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def check_id(value):
    if not ID.match(value):
        refuse("invalid", "invalid record ID")
    return value


# Engine lock and records.

def lock(seconds, record=""):
    os.makedirs(RECORDS, exist_ok=True)
    os.makedirs(LEASES, exist_ok=True)
    fd = os.open(LOCK, os.O_RDWR | os.O_CREAT, 0o600)
    deadline = time.monotonic() + seconds
    while True:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            break
        except BlockingIOError:
            if time.monotonic() >= deadline:
                holder = read(LOCK_OWNER)
                refuse("pending", "another kernel client command holds the engine lock; it may still run in the kernel", lock_holder=holder)
            time.sleep(0.2)
    write_file(LOCK_OWNER, json.dumps({"record": record, "since": now()}))
    return fd


def write_file(path, text):
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())
    os.rename(tmp, path)
    directory = os.open(os.path.dirname(path), os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def record_path(rid):
    return os.path.join(RECORDS, rid + ".json")


def save(record):
    record["updated"] = now()
    write_file(record_path(record["id"]), json.dumps(record, sort_keys=True))


def load(rid):
    try:
        with open(record_path(rid)) as f:
            return json.load(f)
    except FileNotFoundError:
        return None
    except (OSError, ValueError):
        return {"id": rid, "invalid": True}


def records():
    try:
        names = sorted(os.listdir(RECORDS))
    except FileNotFoundError:
        return []
    out = []
    for name in names:
        if name.endswith(".json") and ID.match(name[:-5]):
            record = load(name[:-5])
            if record is not None:
                out.append(record)
    return out


def retire(record):
    for path in (record_path(record["id"]), os.path.join(LEASES, record["id"])):
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass


# Leases.

def lease(rid):
    os.makedirs(LEASES, exist_ok=True)
    fd = os.open(os.path.join(LEASES, rid), os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        sys.exit(3)

    def stop(*_):
        # A lease without a record (the owner refused before it wrote one,
        # or already retired it) goes with its holder.
        if not os.path.exists(record_path(rid)):
            try:
                os.unlink(os.path.join(LEASES, rid))
            except FileNotFoundError:
                pass
        os._exit(0)

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    while True:
        signal.pause()


def prune_leases():
    """Remove the free leases that have no record: their owners are gone."""
    try:
        names = os.listdir(LEASES)
    except FileNotFoundError:
        return
    for name in names:
        if ID.match(name) and not os.path.exists(record_path(name)) and not owner_live(name):
            try:
                os.unlink(os.path.join(LEASES, name))
            except FileNotFoundError:
                pass


def idle():
    signal.signal(signal.SIGTERM, lambda *_: os._exit(0))
    signal.signal(signal.SIGINT, lambda *_: os._exit(0))
    while True:
        signal.pause()


def owner_live(rid):
    """Whether the helper that owns rid still holds its lease."""
    path = os.path.join(LEASES, rid)
    try:
        fd = os.open(path, os.O_RDWR)
    except FileNotFoundError:
        return False
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    finally:
        os.close(fd)
    return False


# The engine daemon's namespaces.

def engine_pid():
    """The dockerd process whose mount namespace resolves bind sources.

    It is the one whose view of the state directory is the directory this
    helper has bound at /ctg/state, compared by device and inode.
    """
    mine = os.stat(STATE)
    found = []
    for name in os.listdir(PROC):
        if not name.isdigit() or read("%s/%s/comm" % (PROC, name)) != "dockerd":
            continue
        try:
            st = os.stat("%s/%s/root%s/state" % (PROC, name, ENGINE_DIR))
        except OSError:
            continue
        if (st.st_dev, st.st_ino) == (mine.st_dev, mine.st_ino):
            found.append(int(name))
    if len(found) != 1:
        refuse("environment", "found %d Docker engine daemons whose namespace holds the engine directory, want 1; the helper needs the host PID namespace of a rootful dockerd" % len(found))
    return found[0]


LIBC = None


def libc():
    global LIBC
    if LIBC is None:
        LIBC = ctypes.CDLL(None, use_errno=True)
    return LIBC


def setns(pid, kind, flag):
    fd = os.open("%s/%d/ns/%s" % (PROC, pid, kind), os.O_RDONLY)
    try:
        if libc().setns(fd, flag) != 0:
            raise OSError(ctypes.get_errno(), "setns %s" % kind)
    finally:
        os.close(fd)


def exited(pid):
    """Whether process pid has exited or is a zombie, so that a failed read
    of its /proc entries is the race with its exit."""
    try:
        with open("%s/%s/stat" % (PROC, pid)) as f:
            state = f.read().rpartition(")")[2].split()
    except FileNotFoundError:
        return True
    except OSError:
        return False
    return not state or state[0] in ("Z", "X")


def ns(pid, kind):
    """The namespace of pid, or "" when the process has exited."""
    try:
        return os.readlink("%s/%s/ns/%s" % (PROC, pid, kind))
    except OSError as e:
        if exited(pid):
            return ""
        raise Unreadable("cannot read the %s namespace of process %s: %s" % (kind, pid, e.strerror or e)) from e


# Kernel RBD.

def mappings():
    """The mappings on the RBD bus. A device that disappears while it is read
    was unmapped meanwhile; any other read failure is unreadable evidence."""
    devices = BUS + "/devices"
    try:
        names = os.listdir(devices)
    except FileNotFoundError:
        return []
    except OSError as e:
        raise Unreadable("cannot list %s: %s" % (devices, e.strerror or e)) from e
    out = []
    for device in sorted(names, key=lambda d: int(d) if d.isdigit() else -1):
        try:
            m = {"id": device}
            for name in ATTRS:
                m[name] = strict_read(os.path.join(devices, device, name))
            for name in ("size", "major", "minor"):
                m[name] = int(m[name]) if m[name].isdigit() else -1
            m["read_only"] = strict_read("%s/block/rbd%s/ro" % (SYS, device)) == "1"
        except Unreadable:
            if not os.path.lexists(os.path.join(devices, device)):
                continue
            raise
        m["path"] = "/dev/rbd" + device
        out.append(m)
    return out


def same_mapping(a, b):
    return all(a.get(k) == b.get(k) for k in ("id", "cluster_fsid", "pool", "pool_ns", "name", "image_id", "current_snap", "client_id", "major", "minor"))


def matches_spec(m, spec):
    return (m["cluster_fsid"] == spec["fsid"] and m["pool"] == spec["pool"] and m["pool_ns"] == spec.get("namespace", "")
            and m["name"] == spec["image"] and m["current_snap"] == (spec.get("snapshot") or "-"))


def rbd_state(record):
    """present, absent or replaced, and the current mapping of the record."""
    native = record.get("native") or {}
    for m in mappings():
        if m["id"] == native.get("id"):
            return ("present" if same_mapping(m, native) else "replaced"), m
    return "absent", None


def rbd_candidates(record, items):
    """Mappings of an unconfirmed record: on the bus now, matching its spec,
    new since its intent and claimed by no other record. A stored mapping
    excludes a current one only when the current one has its whole recorded
    identity: device IDs are reused after an unmap, and client IDs are
    allocated per cluster, so neither alone names a mapping."""
    before = record.get("before") or []
    claimed = [r["native"] for r in items
               if r.get("kind") == "krbd" and r.get("phase") == "confirmed" and r.get("native") and r.get("id") != record.get("id")
               and r.get("boot") == record.get("boot")]
    return [m for m in mappings() if matches_spec(m, record["spec"])
            and not any(same_mapping(m, b) for b in before) and not any(same_mapping(m, n) for n in claimed)]


def child(argv, lockfd, seconds):
    """Runs argv holding the engine lock; returns (outcome, code, stdout, stderr)."""
    p = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE, pass_fds=(lockfd,))
    try:
        out, err = p.communicate(timeout=seconds)
        return "exited", p.returncode, out.decode(errors="replace"), err.decode(errors="replace")[-600:]
    except subprocess.TimeoutExpired:
        p.kill()
        try:
            p.wait(10)
        except subprocess.TimeoutExpired:
            return "pending", None, "", ""
        return "timeout", None, "", ""


REMOVE = "import os, sys\ntry:\n    fd = os.open(sys.argv[1], os.O_WRONLY)\n    os.write(fd, sys.argv[2].encode())\nexcept OSError as e:\n    sys.exit(e.errno)\n"


def unmap_device(device, lockfd, seconds):
    target = BUS + "/remove_single_major"
    if not os.path.exists(target):
        target = BUS + "/remove"
    return child([sys.executable, "-I", "-c", REMOVE, target, device], lockfd, seconds)


def bound(record):
    """How long a release of record may take: the kernel client gives up on
    an unreachable cluster after the record's timeout, once for each request
    that the release waits for."""
    return 6 * int(record.get("timeout") or 120) + 30


def rbd_release(record, lockfd):
    try:
        return rbd_release_readable(record, lockfd)
    except Unreadable as e:
        return {"outcome": "inaccessible", "detail": "the mapping's state cannot be read: %s" % e}


def rbd_release_readable(record, lockfd):
    state, current = rbd_state(record)
    if state != "present":
        return {"outcome": "released", "detail": "the mapping is absent" if state == "absent" else "the device number now maps another image; it was left alone"}
    how, code, _, _ = unmap_device(record["native"]["id"], lockfd, bound(record))
    if how == "pending":
        # The device may already be gone from the bus while the kernel is
        # still releasing it.
        return {"outcome": "pending", "detail": "the unmap did not end after it was killed; it may still run in the kernel"}
    after, _ = rbd_state(record)
    if after != "present":
        return {"outcome": "released", "detail": "unmapped" if how == "exited" and code == 0 else "absent after an interrupted unmap"}
    if how == "timeout":
        return {"outcome": "retained", "detail": "the unmap timed out and the mapping is still present"}
    if code == errno.EBUSY:
        return {"outcome": "retained", "detail": "the device is open (busy); release its consumers first"}
    return {"outcome": "retained", "detail": "the unmap failed: %s" % os.strerror(code)}


def cmd_map(rid, spec, lock_seconds, seconds):
    lockfd = lock(lock_seconds, rid)
    conflicts = [r for r in classify(records(), engine=None) if r["outcome"] in UNRESOLVED and r["id"] != rid]
    if conflicts:
        refuse("conflict", "unresolved kernel client resources of an earlier owner; recover them first", resources=conflicts)
    if not os.path.isdir(BUS):
        refuse("unregistered", "the engine kernel has no rbd driver registered; nothing was mapped, so nothing asked to load a module")
    if load(rid) is not None:
        refuse("invalid", "the record already exists")
    if not owner_live(rid):
        refuse("invalid", "the helper does not hold the lease of this record")
    with open("/etc/ceph/ceph.conf") as conf:
        fsid = re.search(r"^\s*fsid\s*=\s*(\S+)", conf.read(), re.M)
    if not fsid or fsid.group(1) != spec["fsid"]:
        refuse("invalid", "the client identity belongs to another cluster")
    engine = engine_pid()
    before = mappings()
    record = {"version": VERSION, "id": rid, "kind": "krbd", "boot": boot_id(), "phase": "intent", "created": now(), "timeout": int(seconds),
              "spec": spec, "before": before}
    save(record)
    setns(engine, "net", CLONE_NEWNET)
    image = spec["pool"] + "/" + (spec["namespace"] + "/" if spec.get("namespace") else "") + spec["image"]
    if spec.get("snapshot"):
        image += "@" + spec["snapshot"]
    options = "noudev,noshare,ms_mode=prefer-crc,mount_timeout=%d,osd_request_timeout=%d" % (max(1, int(seconds)), max(1, int(seconds)))
    if spec.get("exclusive"):
        options += ",exclusive"
    argv = ["rbd", "device", "map", "--id", spec["user"], "-o", options]
    if spec.get("read_only"):
        argv.append("--read-only")
    how, code, _, err = child(argv + [image], lockfd, seconds)
    try:
        found = rbd_candidates(record, records())
    except Unreadable as e:
        emit(status="uncertain", how=how, code=code, error=err, candidates=[],
             message="the outcome of rbd device map is not established (%s); the record is kept for recovery" % e)
    if how != "exited" or code != 0 or len(found) != 1:
        if not found and how == "exited":
            retire(record)
            emit(status="failed", code=code, error=err, message="rbd device map created no mapping")
        record["candidates"] = found
        save(record)
        emit(status="uncertain", how=how, code=code, error=err, candidates=found,
             message="the outcome of rbd device map is not established; the record is kept for recovery")
    record["native"], record["phase"] = found[0], "confirmed"
    save(record)
    emit(status="ok", native=found[0])


def cmd_unmap(rid, lock_seconds):
    lockfd = lock(lock_seconds, rid)
    try:
        unmap_record(rid, lockfd)
    except Unreadable as e:
        emit(status="ok", outcome="inaccessible", detail="the mapping's state cannot be read: %s" % e)


def unmap_record(rid, lockfd):
    record = load(rid)
    if record is None:
        emit(status="ok", outcome="released", detail="no record")
    if record.get("phase") != "confirmed":
        found = rbd_candidates(record, records())
        if found:
            emit(status="ok", outcome="ambiguous", detail="the mapping was never confirmed and a matching mapping exists", candidates=found)
        retire(record)
        emit(status="ok", outcome="released", detail="the unconfirmed mapping does not exist")
    result = rbd_release(record, lockfd)
    if result["outcome"] == "released":
        retire(record)
    emit(status="ok", **result)


# CephFS.

def mountinfo(pid):
    """The mount table of pid's mount namespace; OSError when unreadable."""
    out = []
    with open("%s/%s/mountinfo" % (PROC, pid)) as f:
        lines = f.readlines()
    for line in lines:
        left, sep, right = line.partition(" - ")
        if not sep:
            continue
        fields, rest = left.split(), right.split()
        if len(fields) < 5 or len(rest) < 3:
            continue
        options = ",".join(o for o in rest[2].split(",") if not o.startswith(("secret=", "key=")))
        # read_only is the mount's own access mode, from its per-mount
        # options; options are its superblock's, which can stay rw.
        out.append({"mount_id": fields[0], "dev": fields[2], "root": fields[3], "point": fields[4].replace("\\040", " "),
                    "read_only": "ro" in fields[5].split(",") if len(fields) > 5 else False,
                    "fstype": rest[0], "source": rest[1], "options": options})
    return out


def namespaces(skip_ns):
    """(pid, namespace, mount table) of every mount namespace but skip_ns,
    once each. A table that cannot be read is unreadable evidence unless its
    process exited meanwhile."""
    seen = set()
    try:
        names = os.listdir(PROC)
    except OSError as e:
        raise Unreadable("cannot list %s: %s" % (PROC, e.strerror or e)) from e
    for name in names:
        if not name.isdigit():
            continue
        space = ns(name, "mnt")
        if not space or space in seen or space == skip_ns:
            continue
        try:
            entries = mountinfo(name)
        except OSError as e:
            if exited(name):
                # Another process may still show this namespace.
                continue
            raise Unreadable("cannot read the mount table of process %s in %s: %s" % (name, space, e.strerror or e)) from e
        seen.add(space)
        yield name, space, entries


def holder(pid, space, points):
    cgroup = read("%s/%s/cgroup" % (PROC, pid))
    container = re.findall(r"[0-9a-f]{64}", cgroup)
    return {"namespace": space, "pid": int(pid), "command": read("%s/%s/comm" % (PROC, pid)),
            "container": container[-1] if container else "", "points": points}


def holders(native, skip_ns):
    """Mount namespaces other than skip_ns with a mount of the superblock of
    the confirmed mount native."""
    out = []
    for pid, space, entries in namespaces(skip_ns):
        points = [e["point"] for e in entries if same_superblock(e, native)]
        if points:
            out.append(holder(pid, space, points))
    return out


def engine_mounts(engine):
    try:
        return mountinfo(engine)
    except OSError as e:
        raise Unreadable("cannot read the mount table of the engine daemon (process %s): %s" % (engine, e.strerror or e)) from e


def same_mount(entry, native):
    """Whether a mountinfo entry is the confirmed mount: mount IDs and
    anonymous devices are reused, so the source and options must match too."""
    return all(entry.get(k) == native.get(k) for k in ("mount_id", "dev", "root", "fstype", "source", "options"))


def same_superblock(entry, native):
    """Whether a mountinfo entry is a mount of the confirmed mount's
    superblock: a bind or a copy in another mount namespace keeps its
    device, source and options. The anonymous device number alone is reused
    once the superblock is gone."""
    return bool(native.get("dev")) and entry["fstype"] == "ceph" and all(entry.get(k) == native.get(k) for k in ("dev", "source", "options"))


def cephfs_state(record, engine):
    """present, covered, displaced, held, replaced or absent; the record's
    engine mount; and the holders. The record's mount is searched in the
    whole engine namespace: covered is under another mount at its point,
    displaced is at another path. Every other mount of its superblock, in
    the engine namespace or in another one, is a holder."""
    native = record.get("native") or {}
    point = native.get("point")
    entries = engine_mounts(engine)
    space = ns(engine, "mnt")
    here = [e for e in entries if e["point"] == point]
    mine = [e for e in entries if same_mount(e, native)]
    held = holders(native, space) if native.get("dev") else []
    copies = [e["point"] for e in entries if same_superblock(e, native) and not same_mount(e, native)]
    if copies:
        held.insert(0, holder(engine, space, copies))
    if mine and mine[-1]["point"] != point:
        return "displaced", mine[-1], held
    if mine and here[-1] is mine[-1]:
        return "present", here[-1], held
    if mine:
        return "covered", mine[-1], held
    if held:
        return "held", None, held
    return ("replaced" if here else "absent"), None, []


def detach_stdio():
    """Points a forked child's standard streams at /dev/null: a child that
    the kernel keeps after it is killed must not keep the reply open."""
    null = os.open(os.devnull, os.O_RDWR)
    for fd in (0, 1, 2):
        os.dup2(null, fd)
    os.close(null)


def private_mounts():
    """Makes the mounts directory a private mount of the current mount
    namespace, so that a kernel mount below it does not propagate into the
    other mount namespaces of a host whose /run is shared."""
    os.makedirs(MOUNTS, mode=0o755, exist_ok=True)
    with open("/proc/self/mountinfo") as f:
        here = [line.split() for line in f if line.split()[4] == MOUNTS]
    if here and not any(o.startswith(("shared:", "master:")) for o in here[-1][6:here[-1].index("-")]):
        return
    if not here and libc().mount(MOUNTS.encode(), MOUNTS.encode(), None, MS_BIND, None) != 0:
        raise OSError(ctypes.get_errno(), "bind mount %s" % MOUNTS)
    if libc().mount(None, MOUNTS.encode(), None, MS_PRIVATE, None) != 0:
        raise OSError(ctypes.get_errno(), "make %s private" % MOUNTS)


def unmount_child(engine, point, flags, lockfd, seconds):
    r, w = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(r)
        detach_stdio()
        code = 0
        try:
            setns(engine, "mnt", CLONE_NEWNS)
            if libc().umount2(point.encode(), flags) != 0:
                code = ctypes.get_errno()
        except OSError as e:
            code = e.errno or errno.EIO
        os.write(w, str(code).encode())
        os._exit(0)
    os.close(w)
    return wait_child(pid, r, seconds)


def wait_child(pid, r, seconds):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        done, _ = os.waitpid(pid, os.WNOHANG)
        if done:
            data = os.read(r, 64).decode()
            os.close(r)
            return "exited", int(data) if data else errno.EIO
        time.sleep(0.1)
    os.kill(pid, signal.SIGKILL)
    for _ in range(100):
        done, _ = os.waitpid(pid, os.WNOHANG)
        if done:
            os.close(r)
            return "timeout", None
        time.sleep(0.1)
    return "pending", None


def remove_point(engine, point):
    """Removes the empty mount point directory; never recursive."""
    try:
        os.rmdir("%s/%d/root%s" % (PROC, engine, point))
    except OSError:
        pass


def cephfs_release(record, engine, lockfd):
    try:
        return cephfs_release_readable(record, engine, lockfd)
    except Unreadable as e:
        return {"outcome": "inaccessible", "detail": "the mount's state cannot be read: %s" % e}


def cephfs_release_readable(record, engine, lockfd):
    state, _, held = cephfs_state(record, engine)
    point = record["native"]["point"]
    if state == "covered":
        return {"outcome": "ambiguous", "detail": "another mount covers the mount at its point; unmounting the point would remove that one", "holders": held}
    if state == "displaced":
        return {"outcome": "ambiguous", "detail": "the mount was moved from its point; it is left at its new path", "holders": held}
    if state == "held":
        return {"outcome": "retained", "detail": "the engine mount is gone but other mount namespaces still use its superblock", "holders": held}
    if state != "present":
        remove_point(engine, point)
        return {"outcome": "released", "detail": "no mount of its superblock is left" if state == "absent" else "another mount sits at the point; it was left alone"}
    if held:
        return {"outcome": "retained", "detail": "consumers still hold the mount; release them first", "holders": held}
    how, code = unmount_child(engine, point, 0, lockfd, bound(record))
    if how == "pending":
        return {"outcome": "pending", "detail": "the unmount did not end after it was killed; it may still run in the kernel"}
    after, _, held = cephfs_state(record, engine)
    if after in ("absent", "replaced"):
        remove_point(engine, point)
        return {"outcome": "released", "detail": "unmounted"}
    if after == "covered":
        return {"outcome": "ambiguous", "detail": "another mount covered the mount at its point during the unmount", "holders": held}
    if after == "displaced":
        return {"outcome": "ambiguous", "detail": "the mount was moved from its point during the unmount", "holders": held}
    if after == "held":
        return {"outcome": "retained", "detail": "a consumer took a reference during the unmount", "holders": held}
    if how == "timeout":
        return {"outcome": "retained", "detail": "the unmount timed out and the mount is still present"}
    return {"outcome": "retained", "detail": "the unmount failed: %s" % os.strerror(code or errno.EIO)}


def matches_intent(e, spec):
    options = e["options"].split(",")
    return (e["fstype"] == "ceph" and e["source"].endswith(":" + spec["root"]) and "fsid=" + spec["fsid"] in options
            and "name=" + spec["user"] in options
            and ("mds_namespace=" + spec["filesystem"] in options or "fs=" + spec["filesystem"] in options))


def superblock(e):
    return e["dev"], e["source"], e["options"]


def own_mount(here, spec):
    """The mount at a record's own point that its intent made: the only one
    there, with the intent's cluster, client, filesystem and root."""
    return here[0] if len(here) == 1 and here[0]["root"] == "/" and matches_intent(here[0], spec) else None


def held_superblocks(record, items, entries):
    """The superblocks that the other records of record's boot hold now. A
    record holds one only through a mount in the engine mount namespace
    that exists now: the mount with a confirmed record's whole identity, or
    an unconfirmed record's own mount at its point. A record's stored device
    number alone holds nothing, since the kernel reuses it."""
    held = set()
    for r in items:
        if r.get("kind") != "cephfs" or r.get("id") == record.get("id") or r.get("boot") != record.get("boot") or r.get("invalid"):
            continue
        if r.get("phase") == "confirmed":
            found = [e for e in entries if same_mount(e, r.get("native") or {})]
        else:
            mount = own_mount([e for e in entries if e["point"] == "%s/%s" % (MOUNTS, r.get("id"))], r.get("spec") or {})
            found = [mount] if mount else []
        held |= {superblock(e) for e in found}
    return held


def cephfs_candidate(record, engine, items):
    """The mount an unconfirmed record made: its own mount at its point.
    Anything else at the point is ambiguous and stays mounted. An empty
    point is absent only when no mount matching the intent survives in any
    mount namespace apart from the superblocks that other records hold now
    (elsewhere): the mount may have been moved away, or copied before it
    was unmounted."""
    spec = record["spec"]
    point = "%s/%s" % (MOUNTS, record["id"])
    entries = engine_mounts(engine)
    here = [e for e in entries if e["point"] == point]
    if here:
        mount = own_mount(here, spec)
        return ("present", mount) if mount else ("ambiguous", here[-1])
    held = held_superblocks(record, items, entries)
    found = [e for e in entries if matches_intent(e, spec) and superblock(e) not in held]
    if not found:
        for _, _, table in namespaces(ns(engine, "mnt")):
            found += [e for e in table if matches_intent(e, spec) and superblock(e) not in held]
    if found:
        return "elsewhere", found[-1]
    return "absent", None


ELSEWHERE = ("the record's point is empty, but a mount matching its intent that no other record holds exists elsewhere; "
             "it may be the record's mount moved or copied away")


def cmd_mount(rid, spec, lock_seconds, seconds):
    lockfd = lock(lock_seconds, rid)
    conflicts = [r for r in classify(records(), engine=None) if r["outcome"] in UNRESOLVED and r["id"] != rid]
    if conflicts:
        refuse("conflict", "unresolved kernel client resources of an earlier owner; recover them first", resources=conflicts)
    with open(PROC + "/filesystems") as f:
        if not any(line.split() and line.split()[-1] == "ceph" for line in f):
            refuse("unregistered", "the engine kernel has no ceph filesystem type registered; nothing was mounted, so nothing asked to load a module")
    if load(rid) is not None:
        refuse("invalid", "the record already exists")
    if not owner_live(rid):
        refuse("invalid", "the helper does not hold the lease of this record")
    with open("/etc/ceph/ceph.conf") as conf:
        text = conf.read()
    hosts = re.search(r"^\s*mon[ _]host\s*=\s*(.+)$", text, re.M)
    addresses = re.findall(r"v2:([0-9.]+:[0-9]+)", hosts.group(1) if hosts else "")
    if not addresses:
        refuse("unsupported", "the client configuration has no IPv4 Messenger v2 MON address")
    fsid = re.search(r"^\s*fsid\s*=\s*(\S+)", text, re.M)
    if not fsid or fsid.group(1) != spec["fsid"]:
        refuse("invalid", "the client identity belongs to another cluster")
    with open("/etc/ceph/ceph.client.%s.keyring" % spec["user"]) as keyring:
        key = re.search(r"key\s*=\s*(\S+)", keyring.read())
    if not key:
        refuse("invalid", "the client keyring has no key")
    secret = key.group(1)
    key_type = int.from_bytes(base64.b64decode(secret)[:2], "little")
    engine = engine_pid()
    hostname = spec["hostname"]
    if libc().sethostname(hostname.encode(), len(hostname)) != 0:
        refuse("environment", "cannot set the helper's host name: %s" % os.strerror(ctypes.get_errno()))
    point = "%s/%s" % (MOUNTS, rid)
    record = {"version": VERSION, "id": rid, "kind": "cephfs", "boot": boot_id(), "phase": "intent", "created": now(), "timeout": int(seconds),
              "spec": spec, "point": point}
    save(record)
    options = "name=%s,secret=%s,mds_namespace=%s,fsid=%s,ms_mode=prefer-crc,noshare,mount_timeout=%d,osd_request_timeout=%d" % (
        spec["user"], secret, spec["filesystem"], spec["fsid"], max(1, int(seconds)), max(1, int(seconds)))
    r, w = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(r)
        detach_stdio()
        code = 0
        try:
            setns(engine, "net", CLONE_NEWNET)
            setns(engine, "mnt", CLONE_NEWNS)
            private_mounts()
            os.makedirs(point, mode=0o755, exist_ok=True)
            flags = MS_RDONLY if spec.get("read_only") else 0
            if libc().mount((",".join(addresses) + ":" + spec["root"]).encode(), point.encode(), b"ceph", flags, options.encode()) != 0:
                code = ctypes.get_errno()
        except OSError as e:
            code = e.errno or errno.EIO
        os.write(w, str(code).encode())
        os._exit(0)
    os.close(w)
    # A refused mount tears its sessions down before mount(2) returns, and
    # each wait of the teardown may last the mount timeout.
    how, code = wait_child(pid, r, bound(record))
    try:
        state, entry = cephfs_candidate(record, engine, records())
    except Unreadable as e:
        emit(status="uncertain", how=how, errno=code, key_type=key_type, candidate="inaccessible",
             message="the outcome of the mount is not established (%s); the record is kept for recovery" % e)
    if how == "exited" and code == 0 and state == "present":
        record["native"] = dict(entry, point=point, hostname=hostname)
        record["phase"] = "confirmed"
        save(record)
        emit(status="ok", native=record["native"], key_type=key_type, monitors=len(addresses))
    if how == "exited" and state == "absent":
        retire(record)
        remove_point(engine, point)
        emit(status="failed", errno=code, key_type=key_type, message="the kernel refused the mount: %s" % os.strerror(code or errno.EIO))
    emit(status="uncertain", how=how, errno=code, key_type=key_type, candidate=state,
         message="the outcome of the mount is not established; the record is kept for recovery")


def cmd_umount(rid, lock_seconds):
    lockfd = lock(lock_seconds, rid)
    try:
        umount_record(rid, lockfd)
    except Unreadable as e:
        emit(status="ok", outcome="inaccessible", detail="the mount's state cannot be read: %s" % e)


def umount_record(rid, lockfd):
    record = load(rid)
    if record is None:
        emit(status="ok", outcome="released", detail="no record")
    engine = engine_pid()
    if record.get("phase") != "confirmed":
        state, entry = cephfs_candidate(record, engine, records())
        if state == "absent":
            retire(record)
            remove_point(engine, record["point"])
            emit(status="ok", outcome="released", detail="the unconfirmed mount does not exist")
        if state == "ambiguous":
            emit(status="ok", outcome="ambiguous", detail="a different mount sits at the record's point")
        if state == "elsewhere":
            emit(status="ok", outcome="ambiguous", detail=ELSEWHERE, candidates=[entry])
        record["native"], record["phase"] = dict(entry, point=record["point"], hostname=record["spec"].get("hostname", "")), "confirmed"
        save(record)
    result = cephfs_release(record, engine, lockfd)
    if result["outcome"] == "released":
        retire(record)
    emit(status="ok", **result)


def cmd_annotate(rid, values, lock_seconds):
    lock(lock_seconds, rid)
    record = load(rid)
    if record is None or record.get("phase") != "confirmed":
        refuse("invalid", "no confirmed record")
    record.setdefault("native", {}).update({k: v for k, v in values.items() if k in ("session_id",)})
    save(record)
    emit(status="ok")


# Inspection and recovery.

def classify(items, engine):
    """The non-destructive verdict of every record. A record whose evidence
    cannot be read is inaccessible."""
    out, unreadable = [], ""
    try:
        boot = boot_id()
    except Unreadable as e:
        boot, unreadable = None, str(e)
    for record in items:
        try:
            out.append(verdict(record, boot, engine, unreadable, items))
        except Unreadable as e:
            out.append(dict(base_of(record), outcome="inaccessible", detail="its state cannot be read: %s" % e))
    return out


def base_of(record):
    return {"id": record.get("id", ""), "kind": record.get("kind", ""), "phase": record.get("phase", ""), "boot": record.get("boot", ""),
            "spec": record.get("spec", {}), "native": record.get("native", {}), "created": record.get("created", "")}


def verdict(record, boot, engine, unreadable, items):
    rid = record.get("id", "")
    base = base_of(record)
    if record.get("invalid"):
        return dict(base, outcome="inaccessible", detail="the record cannot be read")
    if owner_live(rid):
        return dict(base, outcome="owned", detail="the owner's helper holds its lease")
    if boot is None:
        return dict(base, outcome="inaccessible", detail="the engine kernel's boot cannot be read: %s" % unreadable)
    if record.get("boot") != boot:
        return dict(base, outcome="stale", detail="the record belongs to an earlier boot of the engine kernel")
    if record.get("kind") == "krbd":
        if record.get("phase") == "confirmed":
            state, current = rbd_state(record)
            if state == "present":
                return dict(base, outcome="orphaned", detail="the owner is gone and the mapping is present")
            return dict(base, outcome="released", detail="the mapping is absent" if state == "absent" else "the device number now maps another image")
        found = rbd_candidates(record, items)
        if found:
            return dict(base, outcome="ambiguous", candidates=found,
                        detail="the owner died before it confirmed its mapping; a matching mapping exists whose owner cannot be established")
        return dict(base, outcome="released", detail="the unconfirmed mapping does not exist")
    if record.get("kind") == "cephfs":
        if engine is None:
            engine = engine_pid()
        if record.get("phase") == "confirmed":
            state, _, held = cephfs_state(record, engine)
            if state == "present" and not held:
                return dict(base, outcome="orphaned", detail="the owner is gone and the mount is present")
            if state == "covered":
                return dict(base, outcome="ambiguous", holders=held, detail="another mount covers the mount at its point")
            if state == "displaced":
                return dict(base, outcome="ambiguous", holders=held, detail="the mount was moved from its point")
            if state in ("present", "held"):
                return dict(base, outcome="retained", holders=held, detail="consumers still hold the mount")
            return dict(base, outcome="released", detail="no mount of its superblock is left")
        state, entry = cephfs_candidate(record, engine, items)
        if state == "present":
            return dict(base, outcome="orphaned", native=dict(entry, point=record["point"], hostname=record["spec"].get("hostname", "")),
                        detail="the owner died before it confirmed its mount; the mount at its own point matches it")
        if state == "ambiguous":
            return dict(base, outcome="ambiguous", detail="a different mount sits at the record's point")
        if state == "elsewhere":
            return dict(base, outcome="ambiguous", candidates=[entry], detail=ELSEWHERE)
        return dict(base, outcome="released", detail="the unconfirmed mount does not exist")
    return dict(base, outcome="inaccessible", detail="unknown record kind")


def cmd_inspect(lock_seconds):
    lock(lock_seconds)
    emit(status="ok", boot=boot_or_empty(), resources=classify(records(), engine=None))


def cmd_recover(lock_seconds):
    lockfd = lock(lock_seconds)
    items = {r["id"]: r for r in records()}
    verdicts = classify(list(items.values()), engine=None)
    engine = None
    out = []
    # Mounts first, then mappings: a filesystem on a mapped device must be
    # unmounted before the device goes.
    for verdict in sorted(verdicts, key=lambda v: 0 if v["kind"] == "cephfs" else 1):
        record = items.get(verdict["id"])
        if verdict["outcome"] in ("released", "stale"):
            retire(record)
            if verdict["outcome"] == "released" and record.get("kind") == "cephfs":
                # An unconfirmed mount that never happened leaves its empty
                # point behind.
                if engine is None:
                    engine = engine_pid()
                remove_point(engine, record.get("point") or "%s/%s" % (MOUNTS, record["id"]))
            out.append(dict(verdict, action="retired"))
            continue
        if verdict["outcome"] != "orphaned":
            out.append(dict(verdict, action="none"))
            continue
        if record["kind"] == "cephfs":
            if engine is None:
                engine = engine_pid()
            if record.get("phase") != "confirmed":
                record["native"], record["phase"] = verdict["native"], "confirmed"
                save(record)
            result = cephfs_release(record, engine, lockfd)
        else:
            result = rbd_release(record, lockfd)
        if result["outcome"] == "released":
            retire(record)
        out.append(dict(verdict, action="release", **result))
    prune_leases()
    emit(status="ok", boot=boot_or_empty(), resources=out)


def main(argv):
    command, args = argv[0], argv[1:]
    if command == "lease":
        lease(check_id(args[0]))
    if command == "idle":
        idle()
    if command == "leased":
        emit(status="ok", live=owner_live(check_id(args[0])))
    if command == "map":
        cmd_map(check_id(args[0]), json.loads(args[1]), float(args[2]), float(args[3]))
    if command == "unmap":
        cmd_unmap(check_id(args[0]), float(args[1]))
    if command == "mount":
        cmd_mount(check_id(args[0]), json.loads(args[1]), float(args[2]), float(args[3]))
    if command == "umount":
        cmd_umount(check_id(args[0]), float(args[1]))
    if command == "annotate":
        cmd_annotate(check_id(args[0]), json.loads(args[1]), float(args[2]))
    if command == "observe":
        lock(float(args[1]), args[0])
        record = load(check_id(args[0]))
        if record is None:
            emit(status="ok", state="absent")
        if record.get("kind") == "krbd":
            state, current = rbd_state(record)
            emit(status="ok", state=state, current=current, record=record)
        state, entry, held = cephfs_state(record, engine_pid())
        emit(status="ok", state=state, current=entry, holders=held, record=record)
    if command == "inspect":
        cmd_inspect(float(args[0]))
    if command == "recover":
        cmd_recover(float(args[0]))
    refuse("invalid", "unknown command")


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except Unreadable as e:
        refuse("environment", "kernel client state cannot be read: %s" % e)
