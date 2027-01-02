import fcntl
path, base, tail = sys.argv[4].encode(), bytes.fromhex(sys.argv[5]), bytes.fromhex(sys.argv[6])
fs = cephfs.LibCephFS(conffile="/etc/ceph/ceph.conf")
fs.conf_set("client_mount_timeout", "30")
fs.mount(filesystem_name=name.encode())
def argument(gate_name):
    gate(gate_name)
    with open(workdir + "/" + gate_name + ".path") as opened:
        return opened.read().encode()
def read_whole(target):
    opened = fs.open(target, os.O_RDONLY, 0)
    try:
        return fs.read(opened, 0, fs.fstat(opened).st_size + 1).hex()
    finally:
        fs.close(opened)
def overfill(target):
    opened = fs.open(target, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        fs.write(opened, bytes(8 << 20), 0)
        fs.fsync(opened, 0)
    finally:
        fs.close(opened)
def outcome(phase, call):
    result = {}
    try:
        result.update(call() or {})
    except cephfs.Error as error:
        result.update(errno=getattr(error, "errno", None) or -1, error=str(error)[:200])
    publish(phase, **result)
def through_fd():
    before = fs.read(fd, 0, len(base)).hex()
    fs.write(fd, tail, len(base))
    fs.fsync(fd, 0)
    stat = fs.fstat(fd)
    return {"read": before, "inode": stat.st_ino, "size": stat.st_size, "full": fs.read(fd, 0, stat.st_size + 1).hex()}
fs.mkdir(os.path.dirname(path), 0o755)
fd = fs.open(path, os.O_CREAT | os.O_RDWR | os.O_TRUNC, 0o644)
fs.write(fd, base, 0)
fs.fsync(fd, 0)
fs.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB, 1)
publish(1, client=fs.get_instance_id(), inode=fs.fstat(fd).st_ino, size=len(base))
gate("io")
outcome(2, through_fd)
peer = argument("peer")
outcome(3, lambda: {"full": read_whole(peer)})
gate("unlock")
outcome(4, lambda: fs.flock(fd, fcntl.LOCK_UN, 1))
snapshot = argument("snapshot")
outcome(5, lambda: {"full": read_whole(snapshot)})
limited = argument("quota")
outcome(6, lambda: overfill(limited))
gate("finish")
outcome(7, lambda: fs.close(fd) or fs.unmount() or {"closed": True})
fs.shutdown()
