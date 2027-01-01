
import fcntl
root = sys.argv[4].encode()
count = int(sys.argv[5])
data, source_data, victim_data, value = (bytes.fromhex(arg) for arg in sys.argv[6:10])
ops = []
def child(name):
    return root + b"/" + name
def record(label, path, call, *args):
    entry = {"op": label, "path": path.decode(), "errno": 0}
    ops.append(entry)
    try:
        return entry, call(*args)
    except cephfs.Error as error:
        entry["errno"] = getattr(error, "errno", None) or -1
        return entry, None
def described(entry, st):
    entry.update(inode=st.st_ino, mode=st.st_mode, nlink=st.st_nlink, uid=st.st_uid, gid=st.st_gid,
                 size=st.st_size, atime=int(st.st_atime.timestamp()), mtime=int(st.st_mtime.timestamp()))
def stat(label, path, call=None):
    entry, st = record(label, path, call or fs.stat, path)
    if st is not None:
        described(entry, st)
    return entry
def create(label, path, content):
    entry, fd = record(label, path, fs.open, path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
    if fd is None:
        return
    written = record("write-" + label, path, fs.write, fd, content, 0)
    written[0]["size"] = written[1]
    record("close-" + label, path, fs.close, fd)
fs = cephfs.LibCephFS(conffile="/etc/ceph/ceph.conf")
fs.conf_set("client_mount_timeout", "30")
fs.mount(filesystem_name=name.encode())
many = child(b"many")
record("mkdir", root, fs.mkdir, root, 0o755)
stat("stat-root", root)
record("mkdir-many", many, fs.mkdir, many, 0o755)
failed = 0
for index in range(count):
    try:
        fs.close(fs.open(many + b"/entry-%04d" % index, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644))
    except cephfs.Error:
        failed += 1
ops.append({"op": "populate", "path": many.decode(), "errno": 0, "count": count - failed})
stat("stat-many", many)
publish(1, client=fs.get_instance_id(), ops=ops)

gate("readdir")
ops = []
entry, handle = record("opendir", many, fs.opendir, many)
names = []
listed = {"op": "readdir", "path": many.decode(), "errno": 0}
try:
    while True:
        dirent = fs.readdir(handle)
        if dirent is None:
            break
        names.append(dirent.d_name.decode())
except cephfs.Error as error:
    listed["errno"] = getattr(error, "errno", None) or -1
listed.update(count=len(names), names=names)
ops.append(listed)
record("closedir", many, fs.closedir, handle)
publish(2, ops=ops)

gate("recipe")
ops = []
path = child(b"file")
entry, fd = record("open-create", path, fs.open, path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o644)
entry, written = record("write", path, fs.write, fd, data, 0)
entry["size"] = written
record("fsync", path, fs.fsync, fd, 0)
stat("fstat", path, lambda _: fs.fstat(fd))
record("close", path, fs.close, fd)
stat("stat", path)
stat("lstat", path, fs.lstat)
entry, fd = record("open-read", path, fs.open, path, os.O_RDONLY, 0)
entry, back = record("read", path, fs.read, fd, 0, len(data) + 1)
entry.update(size=len(back), data=back.hex())
record("close-read", path, fs.close, fd)
record("chmod", path, fs.chmod, path, 0o640)
record("chown", path, fs.chown, path, 4242, 4343)
record("truncate", path, fs.truncate, path, 600)
record("utime", path, fs.utime, path, (1700000000, 1600000000))
stat("stat-setattr", path)

hard = child(b"hard")
record("link", hard, fs.link, path, hard)
stat("stat-link-source", path)
stat("stat-link", hard)

victim, source = child(b"victim"), child(b"source")
create("create-victim", victim, victim_data)
create("create-source", source, source_data)
stat("stat-victim", victim)
stat("stat-source", source)
record("rename-over", victim, fs.rename, source, victim)
stat("stat-renamed", victim)
stat("stat-source-gone", source)

link = child(b"link")
record("symlink", link, fs.symlink, b"file", link)
entry, target = record("readlink", link, fs.readlink, link, 255)
entry["target"] = target.decode()
stat("lstat-symlink", link, fs.lstat)
stat("stat-symlink", link)

record("setxattr", path, fs.setxattr, path, "user.recipe", value, 0)
record("setxattr-temp", path, fs.setxattr, path, "user.temp", b"\x00", 0)
entry, got = record("getxattr", path, fs.getxattr, path, "user.recipe", 255)
entry.update(size=len(got), value=got.hex())
entry, keys = record("listxattr", path, fs.listxattr, path, 65536)
entry["names"] = [key.decode() for key in keys[1].split(b"\x00") if key]
record("removexattr", path, fs.removexattr, path, "user.temp")
record("getxattr-removed", path, fs.getxattr, path, "user.temp", 255)
record("getxattr-missing", path, fs.getxattr, path, "user.never", 255)

record("mkdir-existing", root, fs.mkdir, root, 0o755)
stat("stat-missing", child(b"missing"))
record("rmdir-nonempty", many, fs.rmdir, many)
record("open-dir-write", many, fs.open, many, os.O_WRONLY, 0)
record("unlink-dir", many, fs.unlink, many)
control = child(b"control")
record("mkdir-sibling", control, fs.mkdir, control, 0o755)
record("rmdir-sibling", control, fs.rmdir, control)
# Keep the original two-link inode and its timestamps intact. The independent
# reader compares both links and all bytes against the pre-mkdir state.
stat("before-mkdir", path)
record("mkdir-under-file", path + b"/sub", fs.mkdir, path + b"/sub", 0o755)
stat("after-mkdir", path)
# On Reef 18.2.8, unlinking this inode after ENOTDIR stalls unmount.
# Keep it outside the checked namespace until fixture teardown.
control = root + b"-executable"
fd = fs.open(control, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o755)
try:
    assert fs.write(fd, data[:600], 0) == 600
finally:
    fs.close(fd)
fs.chown(control, 4242, 4343)
fs.chmod(control, 0o755)
stat("executable-control", control)
record("mkdir-under-executable", control + b"/sub", fs.mkdir, control + b"/sub", 0o755)
stat("executable-after", control)
record("rmdir-file", path, fs.rmdir, path)

first = fs.open(path, os.O_RDWR, 0)
second = fs.open(path, os.O_RDWR, 0)
record("flock-exclusive", path, fs.flock, first, fcntl.LOCK_EX | fcntl.LOCK_NB, 1)
record("flock-contended", path, fs.flock, second, fcntl.LOCK_EX | fcntl.LOCK_NB, 2)
record("flock-shared-contended", path, fs.flock, second, fcntl.LOCK_SH | fcntl.LOCK_NB, 2)
record("flock-unlock", path, fs.flock, first, fcntl.LOCK_UN, 1)
record("flock-after-unlock", path, fs.flock, second, fcntl.LOCK_EX | fcntl.LOCK_NB, 2)
record("flock-unlock-second", path, fs.flock, second, fcntl.LOCK_UN, 2)
fs.close(first)
fs.close(second)
methods = [method for method in ("fcntl", "getlk", "setlk", "lockf") if hasattr(fs, method)]
ops.append({"op": "posix-lock-api", "path": "", "errno": 0, "names": methods})
publish(3, ops=ops)

gate("finish")
closing = {}
try:
    fs.unmount()
except cephfs.Error as error:
    closing.update(close_errno=getattr(error, "errno", None) or -1)
fs.shutdown()
publish(4, closed=True, **closing)
