"""Owner records and native operations of kernel client fixtures.

The script runs in a privileged helper container with the host PID namespace,
the engine's /dev and the state directory /run/ctg-kernel-clients/state bound
at /ctg/state. A command that ends as designed prints one JSON object and
exits 0; the object's status says what happened, and unreadable kernel client
state is refused with kind "environment". Two exits print no JSON: lease
exits 3 when another process holds the lease, and an unexpected error, such
as a missing ceph.conf or keyring, a malformed key or a failed namespace
switch, exits nonzero with a traceback. Such an error can come after the
record was saved or the kernel was asked, so the caller treats output
without a JSON status as a failed command, never as a refusal. The script
never prints a key, a secret mount option or file data.

A record is the ownership of one mapping or mount. It is written under the
engine lock before the kernel is asked for anything (phase intent) and
completed with the observed native identity afterwards (phase confirmed). It
names the lease of the helper that owns it: the helper's main process holds
an exclusive flock on the lease file for its whole life, so a free lease means
that the owner's helper is gone. A mutating command holds the engine lock, and
passes it to its kernel command children, until it ends: a lock that stays
held after its owner's helper went is a command still running in the kernel.
The child that removes an empty mount point is no kernel client command and
does not hold the lock.

The record of a kernel RBD mapping that a filesystem fixture prepared also
holds the filesystem mount of its device (key "fs", with its own intent and
confirmed phases). The mount is released before the mapping, and a consumer
that holds the mount holds the mapping too.
"""

import base64
import ctypes
import errno
import fcntl
import json
import os
import re
import select
import signal
import stat
import subprocess
import sys
import time

ENGINE_DIR = "/run/ctg-kernel-clients"
ROOT = os.environ.get("CTG_KERNEL_ROOT", "/ctg")
PROC = os.environ.get("CTG_KERNEL_PROC", "/proc")
SYS = os.environ.get("CTG_KERNEL_SYS", "/sys")
DEV = os.environ.get("CTG_KERNEL_DEV", "/dev")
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
EXT_MAGIC = 0xEF53
# A device is blank when its first and last BLANK bytes are zero: every
# filesystem and partition table signature lies there.
BLANK = 1 << 20
# POINT_SECONDS bounds the removal of an empty mount point.
POINT_SECONDS = 5
# LOCK_FD is the engine lock of this command, which lock() took.
LOCK_FD = None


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
    global LOCK_FD
    LOCK_FD = fd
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
            record = json.load(f)
            if "fs" in record and (record.get("id") != rid or record.get("kind") != "krbd" or not isinstance(record["fs"], dict)):
                return {"id": rid, "kind": "krbd", "invalid": True}
            return record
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
    path = os.path.join(LEASES, rid)
    # A liveness probe briefly takes the same lock. A concurrent prune
    # can also unlink the file between opening it and taking the lock.
    deadline = time.monotonic() + 1
    while True:
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if os.path.samestat(os.fstat(fd), os.stat(path)):
                break
        except (BlockingIOError, FileNotFoundError):
            pass
        os.close(fd)
        if time.monotonic() >= deadline:
            sys.exit(3)
        time.sleep(0.01)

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
        if not ID.match(name) or os.path.exists(record_path(name)):
            continue
        # Hold the lock through unlink so a new owner cannot validate
        # the path and then lose it to this prune.
        path = os.path.join(LEASES, name)
        try:
            with open(path, "r+b") as lease_file:
                fcntl.flock(lease_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
                if os.path.samestat(os.fstat(lease_file.fileno()), os.stat(path)):
                    os.unlink(path)
        except (BlockingIOError, FileNotFoundError):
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
