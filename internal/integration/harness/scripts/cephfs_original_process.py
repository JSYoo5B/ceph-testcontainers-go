import hashlib
import json
import os
import sys

filesystem, phase, directory, snapshot = sys.argv[1:5]
accepted = sys.argv[5:]
assert directory in accepted, '%s is not one of the accepted directories %s' % (directory, accepted)
assert snapshot and snapshot not in ('.', '..') and '/' not in snapshot and '\x00' not in snapshot

# The arguments are checked before the import, which needs a Ceph image.
import cephfs

fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '30')
fs.mount(filesystem_name=filesystem.encode())
root = directory.encode()
path = root + b'/.snap/' + snapshot.encode()
expected = (snapshot + ':' + directory + ':').encode() * 1024 + bytes(range(256))
try:
    if phase == 'prepare':
        try:
            fs.mkdir(root, 0o755)
        except cephfs.ObjectExists:
            pass
        fs.sync_fs()
    elif phase == 'checkpoint':
        try:
            fs.mkdir(root, 0o755)
        except cephfs.ObjectExists:
            pass
        fd = fs.open(root + b'/payload', os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o640)
        try:
            assert fs.write(fd, expected, 0) == len(expected)
            fs.fsync(fd, False)
        finally:
            fs.close(fd)
        fs.sync_fs()
        fs.mkdir(path, 0o755)
    elif phase == 'snapshot-checkpoint':
        info = fs.snap_info(path)
        assert type(info['id']) is int and 1 <= info['id'] <= 18446744073709551613
        print(json.dumps({'id': info['id'], 'name': snapshot}, sort_keys=True))
    elif phase == 'verify':
        fd = fs.open(path + b'/payload', os.O_RDONLY)
        try:
            actual = fs.read(fd, 0, len(expected) + 1)
            assert actual == expected, 'original snapshot bytes changed'
            print(json.dumps({'snapshot': snapshot, 'bytes': len(actual), 'sha256': hashlib.sha256(actual).hexdigest()}, sort_keys=True))
        finally:
            fs.close(fd)
    elif phase == 'absent':
        try:
            fs.stat(path)
        except cephfs.ObjectNotFound:
            print(json.dumps({'snapshot': snapshot, 'absent': True}, sort_keys=True))
        else:
            raise AssertionError('removed authority copied a new snapshot')
    else:
        raise AssertionError('unknown phase')
finally:
    fs.shutdown()
