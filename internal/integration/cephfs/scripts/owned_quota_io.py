import cephfs, errno, os, sys, time
name, root, other, phase, limit = sys.argv[1:]
fs = cephfs.LibCephFS(conffile="/etc/ceph/ceph.conf")
fs.mount(filesystem_name=name.encode())
def read(directory):
    fd = fs.open(directory + "/baseline", os.O_RDONLY)
    try:
        return fs.read(fd, 0, 64)
    finally:
        fs.close(fd)
def create(path):
    fd = fs.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        fs.write(fd, b"frozen", 0)
        fs.fsync(fd, 0)
    finally:
        fs.close(fd)
def quota(key):
    try:
        return int(fs.getxattr(root, "ceph.quota." + key))
    except cephfs.Error as e:
        if e.errno != errno.ENODATA:
            raise
        return None
try:
    if phase == "seed":
        create(root + "/baseline")
        assert quota("max_files") is None
    elif phase == "prepare":
        if limit != "0":
            fs.setxattr(root, "ceph.quota.max_bytes", b"8388608", 0)
            fs.setxattr(root, "ceph.quota.max_files", limit.encode(), 0)
    elif phase == "clone":
        assert read(root) == read(other) == b"frozen"
        fs.unlink(root + "/baseline")
        assert read(other) == b"frozen"
    else:
        def sample():
            return dict(limit=quota("max_files") or 0, files=int(fs.getxattr(root, "ceph.dir.rfiles")),
                        directories=int(fs.getxattr(root, "ceph.dir.rsubdirs")),
                        entries=int(fs.getxattr(root, "ceph.dir.rentries")))
        print(observe_quota(sample, int(limit), entries=2, timeout=45))
        assert read(root) == b"frozen"
        if phase == "deny":
            try:
                create(root + "/extra")
            except cephfs.Error as e:
                assert e.errno == errno.EDQUOT, e
            else:
                raise AssertionError("file creation escaped quota")
            create(other + "/control")
            fs.unlink(other + "/control")
        else:
            assert (quota("max_bytes") or 0) == (8388608 if limit == "5" else 0)
            create(root + "/extra")
            fs.unlink(root + "/extra")
    print(phase, quota("max_files"), quota("max_bytes"))
finally:
    fs.shutdown()
