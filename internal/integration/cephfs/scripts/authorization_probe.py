import cephfs, errno, json, os, rados, sys, threading
filesystem, user, entity, keyring, root, other, pool, namespace, other_namespace, phase = sys.argv[1:]
deadline = threading.Timer(60, lambda: os._exit(124))
deadline.daemon = True
deadline.start()
mount_refusal_errno = None
def make_fs():
    fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id=user)
    fs.conf_set('keyring', keyring)
    fs.conf_set('client_mount_timeout', '10')
    fs.conf_set('rados_osd_op_timeout', '5')
    return fs
def denied(operation, record_mount=False):
    global mount_refusal_errno
    try:
        operation()
    except cephfs.Error as error:
        actual = abs(error.args[0])
        allowed = (errno.EPERM, errno.EACCES, errno.EROFS)
        if record_mount:
            allowed = (errno.EPERM, errno.EACCES)
            mount_refusal_errno = actual
        assert actual in allowed, str(error)
        return
    raise AssertionError('unauthorized filesystem operation succeeded')
fs = make_fs()
try:
    if phase == 'revoked':
        denied(lambda: fs.mount(mount_root=root.encode(), filesystem_name=filesystem.encode()), record_mount=True)
    else:
        fs.mount(mount_root=root.encode(), filesystem_name=filesystem.encode())
        fd = fs.open('/data', os.O_RDONLY)
        try:
            assert fs.read(fd, 0, 524289) == bytes(range(256)) * 2048
        finally:
            fs.close(fd)
        if phase == 'rw':
            fd = fs.open('/own-write', os.O_CREAT | os.O_WRONLY, 0o600)
            try:
                assert fs.write(fd, b'owned write', 0) == 11
                fs.fsync(fd, 0)
            finally:
                fs.close(fd)
            denied(lambda: fs.setxattr('/', 'ceph.dir.layout.pool_namespace', other_namespace.encode(), 0))
        else:
            denied(lambda: fs.open('/denied-write', os.O_CREAT | os.O_WRONLY, 0o600))
        fs.unmount()
finally:
    fs.shutdown()
if phase != 'revoked':
    other_fs = make_fs()
    try:
        if phase == 'r-both':
            other_fs.mount(mount_root=other.encode(), filesystem_name=filesystem.encode())
            fd = other_fs.open('/data', os.O_RDONLY)
            try:
                assert other_fs.read(fd, 0, 524289) == bytes(range(256)) * 2048
            finally:
                other_fs.close(fd)
        else:
            denied(lambda: other_fs.mount(mount_root=other.encode(), filesystem_name=filesystem.encode()))
    finally:
        other_fs.shutdown()
    if phase != 'r-both':
        for outside in ('/', '/volumes', os.path.dirname(os.path.dirname(root))):
            outside_fs = make_fs()
            try:
                denied(lambda: outside_fs.mount(mount_root=outside.encode(), filesystem_name=filesystem.encode()), record_mount=True)
            finally:
                outside_fs.shutdown()
c = rados.Rados(conffile='/etc/ceph/ceph.conf', name=entity)
c.conf_set('keyring', keyring)
c.conf_set('rados_mon_op_timeout', '5')
c.conf_set('rados_osd_op_timeout', '5')
c.connect(timeout=10)
def rados_denied(operation):
    try:
        operation()
    except rados.PermissionError:
        return
    raise AssertionError('unauthorized direct RADOS operation succeeded')
try:
    if phase == 'revoked':
        def revoked_read():
            with c.open_ioctx(pool) as io:
                io.set_namespace(namespace)
                io.read('authorization-probe', 64)
        rados_denied(revoked_read)
    else:
        with c.open_ioctx(pool) as io:
            io.set_namespace(namespace)
            assert io.read('authorization-probe', 64) == b'native namespace data'
            if phase == 'rw':
                io.write_full('direct-own', b'owned direct write')
                assert io.read('direct-own', 64) == b'owned direct write'
            else:
                rados_denied(lambda: io.write_full('direct-denied', b'forbidden'))
            io.set_namespace(other_namespace)
            if phase == 'r-both':
                assert io.read('authorization-probe', 64) == b'native namespace data'
            else:
                rados_denied(lambda: io.read('authorization-probe', 64))
            io.set_namespace('')
            rados_denied(lambda: io.write_full('unscoped-denied', b'forbidden'))
finally:
    c.shutdown()
deadline.cancel()
print(json.dumps({'phase': phase, 'principal': entity, 'path': root, 'pool_namespace': namespace, 'mount_refusal_errno': mount_refusal_errno}))
