import cephfs
import os
import sys

filesystem_name, phase = sys.argv[1:]
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '30')
fs.mount(filesystem_name=filesystem_name.encode())

def expected(index):
    return b'testcontainers-cephfs-roundtrip\n' * 2048 + bytes(range(256)) + str(index).encode()

def write(path, data):
    fd = fs.open(path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
    try:
        assert fs.write(fd, data, 0) == len(data), 'short write: ' + path
        fs.fsync(fd, False)
    finally:
        fs.close(fd)

def verify(path, data):
    fd = fs.open(path, os.O_RDONLY)
    try:
        actual = fs.read(fd, 0, len(data) + 1)
        assert actual == data, 'payload mismatch: ' + path
    finally:
        fs.close(fd)

def absent(path):
    try:
        fs.stat(path)
    except cephfs.ObjectNotFound:
        return
    raise AssertionError('deleted path exists: ' + path)

try:
    if phase == 'seed':
        fs.mkdir('/tc-cephfs', 0o700)
        for i in range(16):
            path = '/tc-cephfs/file-%02d' % i
            write(path, expected(i))
            verify(path, expected(i))
            fs.rename(path, path + '.renamed')
            absent(path)
        write('/tc-cephfs/temporary', b'unlink-test')
        verify('/tc-cephfs/temporary', b'unlink-test')
        fs.unlink('/tc-cephfs/temporary')
        absent('/tc-cephfs/temporary')
    else:
        for i in range(15 if phase == 'final' else 16):
            verify('/tc-cephfs/file-%02d.renamed' % i, expected(i))
        absent('/tc-cephfs/temporary')
        if phase == 'after-topology':
            fs.mkdir('/tc-cephfs/after-topology', 0o700)
            write('/tc-cephfs/after-topology/new', b'cephfs-after-osd-replacement')
            verify('/tc-cephfs/after-topology/new', b'cephfs-after-osd-replacement')
            fs.rename('/tc-cephfs/after-topology/new', '/tc-cephfs/retained-after-topology')
            fs.rmdir('/tc-cephfs/after-topology')
            fs.unlink('/tc-cephfs/file-15.renamed')
        elif phase == 'final':
            verify('/tc-cephfs/retained-after-topology', b'cephfs-after-osd-replacement')
            absent('/tc-cephfs/file-15.renamed')
            absent('/tc-cephfs/after-topology')
    fs.sync_fs()
finally:
    fs.shutdown()
