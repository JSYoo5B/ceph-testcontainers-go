import cephfs, errno, hashlib, json, os, sys, threading
filesystem, root, pool, namespace, phase, token, quota = sys.argv[1:8]
ancestor = sys.argv[8:]
assert len(ancestor) in (0, 2), 'invalid ancestor quota arguments'
deadline = threading.Timer(45, lambda: os._exit(124))
deadline.daemon = True
deadline.start()
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '25')
fs.conf_set('rados_osd_op_timeout', '15')
# Without this option (before 17.2.4) the client always enforces quotas.
# conf_get returns None for an unknown option.
if fs.conf_get('client_quota') is not None:
    fs.conf_set('client_quota', 'true')
fs.mount(filesystem_name=filesystem.encode())
seed = (token.encode() + bytes(range(256))) * 1024
seed = (seed * 2)[:256 << 10]
growth = bytes((value ^ 0x5a) for value in range(256)) * 8192
denial = {}
def read(name, expected):
    fd = fs.open(root + '/' + name, os.O_RDONLY)
    try:
        assert fs.read(fd, 0, len(expected) + 1) == expected, 'subvolume bytes changed'
    finally:
        fs.close(fd)
def write(name, data):
    fd = fs.open(root + '/' + name, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    try:
        assert fs.write(fd, data, 0) == len(data), 'short write'
        fs.fsync(fd, False)
    finally:
        fs.close(fd)
try:
    if phase == 'absent':
        try:
            fs.stat(root)
        except cephfs.ObjectNotFound:
            pass
        else:
            raise AssertionError('removed subvolume path remains')
    else:
        if phase == 'seed':
            write('baseline', seed)
        read('baseline', seed)
        if phase in ('quota-denied', 'group-quota-denied'):
            assert int(fs.getxattr(root, 'ceph.quota.max_bytes')) == int(quota), 'subvolume quota is not active'
            limit_root, limit_quota = (root, int(quota))
            if phase == 'group-quota-denied':
                assert len(ancestor) == 2, 'missing group quota evidence'
                limit_root, limit_quota = ancestor[0], int(ancestor[1])
                assert root.startswith(limit_root + '/'), 'group quota is not an ancestor'
                assert int(quota) > len(growth), 'subvolume quota could explain group denial'
            assert 0 < limit_quota < len(growth), 'write does not exceed the intended quota'
            assert int(fs.getxattr(limit_root, 'ceph.quota.max_bytes')) == limit_quota, 'limiting quota is not active'
            # Open must succeed; permission, transport and full-pool failures
            # must never be accepted as the requested quota refusal.
            target = root + '/after-resize'
            fd = fs.open(target, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            try:
                try:
                    assert fs.write(fd, growth, 0) == len(growth), 'short quota probe write'
                    fs.fsync(fd, False)
                except cephfs.DiskQuotaExceeded as exc:
                    assert exc.errno == errno.EDQUOT, 'quota refusal has unexpected errno'
                    denial = {'denial_errno': exc.errno, 'denial_type': type(exc).__name__, 'denied_bytes': len(growth), 'limit_path': limit_root, 'limit_quota': limit_quota}
                else:
                    raise AssertionError('quota admitted an oversized durable write')
                assert fs.stat(target).st_size == 0, 'rejected quota write changed file size'
            finally:
                fs.close(fd)
            fs.unlink(target)
            read('baseline', seed)
        if phase == 'grow':
            write('after-resize', growth)
        if phase in ('grow', 'verify-grown'):
            read('after-resize', growth)
        try:
            actual_quota = int(fs.getxattr(root, 'ceph.quota.max_bytes'))
        except cephfs.NoData:
            actual_quota = 0
        assert actual_quota == int(quota), 'native quota xattr mismatch'
        assert fs.getxattr(root + '/baseline', 'ceph.file.layout.pool_name').decode() == pool, 'file data pool mismatch'
        try:
            actual_namespace = fs.getxattr(root + '/baseline', 'ceph.file.layout.pool_namespace').decode()
        except cephfs.NoData:
            actual_namespace = ''
        assert actual_namespace == namespace, 'file namespace mismatch'
    print(json.dumps({'phase': phase, 'path': root, 'data_pool': pool, 'namespace': namespace, 'quota': int(quota), 'baseline_sha256': hashlib.sha256(seed).hexdigest(), 'growth_bytes': len(growth), **denial}))
finally:
    fs.shutdown()
    deadline.cancel()
