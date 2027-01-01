# Requires Python 3.8: runs in kernelActorImage, not in a Ceph image.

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
