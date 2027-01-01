
import threading
directory, path, created, asok = sys.argv[4].encode(), sys.argv[5].encode(), sys.argv[6].encode(), sys.argv[7]
base, tail, trigger = bytes.fromhex(sys.argv[8]), bytes.fromhex(sys.argv[9]), sys.argv[10]
assert trigger in ("gate", "thaw")
fs = cephfs.LibCephFS(conffile="/etc/ceph/ceph.conf")
fs.conf_set("client_mount_timeout", "30")
fs.conf_set("admin_socket", asok)
fs.mount(filesystem_name=name.encode())
fs.mkdir(directory, 0o755)
# The new directory is made relative to the working directory, so the
# request that goes out into the cut is the mkdir itself: an absolute path
# first looks up every component whose dentry lease ran out, and such a
# lookup is what stays pending instead.
assert os.path.dirname(created) == directory
fs.chdir(directory)
fd = fs.open(path, os.O_CREAT | os.O_RDWR | os.O_TRUNC, 0o644)
fs.write(fd, base, 0)
fs.fsync(fd, 0)
stat = fs.fstat(fd)
publish(1, client=fs.get_instance_id(), inode=stat.st_ino, size=stat.st_size)
gate("metadata")
def thawed():
    deadline = time.monotonic() + 240
    while time.monotonic() < deadline:
        before = time.monotonic()
        time.sleep(0.01)
        gap = time.monotonic() - before
        if gap >= 2:
            return int(gap * 1000)
    return 0
def metadata():
    result = {}
    if trigger == "thaw":
        result["frozen_ms"] = thawed()
        if not result["frozen_ms"]:
            publish(4, errno=-1, error="the container was not frozen")
            return
    started = time.monotonic()
    try:
        fs.mkdir(os.path.basename(created), 0o755)
        result["inode"] = fs.stat(created).st_ino
    except cephfs.Error as error:
        result.update(errno=getattr(error, "errno", None) or -1, error=str(error)[:200])
    result["elapsed_ms"] = int((time.monotonic() - started) * 1000)
    publish(4, **result)
worker = threading.Thread(target=metadata, daemon=True)
worker.start()
publish(2)
gate("data")
started = time.monotonic()
result = {}
try:
    fs.write(fd, tail, len(base))
    fs.fsync(fd, 1)
except cephfs.Error as error:
    result.update(errno=getattr(error, "errno", None) or -1, error=str(error)[:200])
result["elapsed_ms"] = int((time.monotonic() - started) * 1000)
publish(3, **result)
gate("finish")
worker.join()
closing = {}
try:
    stat = fs.fstat(fd)
    closing.update(size=stat.st_size, full=fs.read(fd, 0, stat.st_size).hex())
    fs.close(fd)
    fs.unmount()
except cephfs.Error as error:
    closing.update(close_errno=getattr(error, "errno", None) or -1)
fs.shutdown()
publish(5, closed=True, **closing)
