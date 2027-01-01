import errno, fcntl, hashlib, json, os, signal, stat, sys, time

def vfs(path):
    try:
        v = os.statvfs(path)
    except OSError as e:
        return None
    return {"bsize": v.f_frsize, "blocks": v.f_blocks, "bfree": v.f_bfree, "bavail": v.f_bavail,
            "files": v.f_files, "ffree": v.f_ffree, "favail": v.f_favail}

def mountinfo(dev):
    key = "%d:%d" % (os.major(dev), os.minor(dev))
    try:
        for line in open("/proc/self/mountinfo"):
            left, _, right = line.partition(" - ")
            f = left.split()
            if len(f) > 4 and f[2] == key:
                return {"id": key, "mountpoint": f[4], "fstype": right.split()[0]}
    except OSError:
        pass
    return {"id": key, "mountpoint": "", "fstype": ""}

def fstat(fd):
    s = os.fstat(fd)
    return {"ino": s.st_ino, "dev": s.st_dev, "nlink": s.st_nlink, "size": s.st_size,
            "allocated": s.st_blocks * 512}

def err(e):
    return e.errno or 0, errno.errorcode.get(e.errno or 0, "")

def write(d, name, chunk, budget, deadline, pause):
    stop = []
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *a: stop.append(1))
    signal.signal(signal.SIGXFSZ, signal.SIG_IGN)
    r = {"version": 1, "dir": d, "name": name, "chunk": chunk, "budget": budget,
         "ops": [], "outcome": "", "exception": "", "opened": False, "closed": False,
         "close_errno": 0, "vfs_before": vfs(d), "vfs_refusal": None, "vfs_after_close": None,
         "file": None, "mount": None}
    try:
        r["mount"] = mountinfo(os.stat(d).st_dev)
    except OSError:
        pass
    fd = -1
    attempted = 0
    start = time.monotonic()
    def op(kind, requested, written, e):
        n, s = err(e) if e else (0, "")
        r["ops"].append({"op": kind, "requested": requested, "written": written, "errno": n, "errname": s})
        return n
    try:
        try:
            fd = os.open(os.path.join(d, name), os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
            r["opened"] = True
            op("create", 0, 0, None)
        except OSError as e:
            op("create", 0, 0, e)
            r["vfs_refusal"] = vfs(d)
            r["outcome"] = "errno"
        if fd >= 0:
            buf = b"\xa5" * chunk
            while not r["outcome"]:
                if stop:
                    r["outcome"] = "cancelled"
                elif attempted >= budget:
                    r["outcome"] = "budget"
                elif time.monotonic() - start >= deadline:
                    r["outcome"] = "deadline"
                else:
                    want = min(chunk, budget - attempted)
                    try:
                        got = os.write(fd, buf[:want])
                        op("write", want, got, None)
                        attempted += want
                        if pause:
                            time.sleep(pause)
                    except OSError as e:
                        op("write", want, 0, e)
                        r["vfs_refusal"] = vfs(d)
                        r["outcome"] = "errno"
            try:
                os.fsync(fd)
                op("fsync", 0, 0, None)
            except OSError as e:
                op("fsync", 0, 0, e)
                if r["outcome"] in ("budget", "deadline", "cancelled"):
                    r["outcome"] = "errno"
            r["file"] = fstat(fd)
            if r["vfs_refusal"] is None:
                r["vfs_refusal"] = vfs(d)
    except BaseException as e:
        r["exception"] = type(e).__name__
        r["outcome"] = "exception"
    finally:
        if fd >= 0:
            try:
                os.close(fd)
            except OSError as e:
                r["close_errno"] = err(e)[0]
            try:
                fcntl.fcntl(fd, fcntl.F_GETFD)
            except OSError as e:
                r["closed"] = e.errno == errno.EBADF
        else:
            r["closed"] = True
        r["vfs_after_close"] = vfs(d)
        print(json.dumps(r), flush=True)

def release(d, name, ino, dev, seed):
    r = {"version": 1, "identified": False, "unlinked": False, "path_absent": False, "errno": 0,
         "vfs_before": vfs(d), "vfs_after": None, "seed_sha256": "", "seed_len": -1}
    path = os.path.join(d, name)
    try:
        s = os.lstat(path)
        if stat.S_ISREG(s.st_mode) and s.st_ino == ino and s.st_dev == dev:
            r["identified"] = True
            os.unlink(path)
            r["unlinked"] = True
    except FileNotFoundError:
        pass
    except OSError as e:
        r["errno"] = err(e)[0]
    r["path_absent"] = not os.path.lexists(path)
    r["vfs_after"] = vfs(d)
    try:
        data = open(os.path.join(d, seed), "rb").read()
        r["seed_sha256"], r["seed_len"] = hashlib.sha256(data).hexdigest(), len(data)
    except OSError:
        pass
    print(json.dumps(r), flush=True)

def hold(d, name):
    path = os.path.join(d, name)
    data = bytes(range(256)) * 16
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
    r = {"version": 1}
    try:
        os.write(fd, data)
        os.fsync(fd)
        r["before_unlink"] = fstat(fd)
        os.unlink(path)
        r["path_absent"] = not os.path.lexists(path)
        r["held"] = fstat(fd)
        os.lseek(fd, 0, 0)
        r["readable"] = os.read(fd, len(data) + 1) == data
    finally:
        os.close(fd)
    print(json.dumps(r), flush=True)

m, a = sys.argv[1], sys.argv[2:]
if m == "write":
    write(a[0], a[1], int(a[2]), int(a[3]), float(a[4]), float(a[5]))
elif m == "release":
    release(a[0], a[1], int(a[2]), int(a[3]), a[4])
elif m == "hold":
    hold(a[0], a[1])
