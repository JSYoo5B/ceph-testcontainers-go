# Reads the identity of one retained OSD store without writing it and prints
# it as JSON, with the bytes of each file in base64. A missing file, a symbolic
# link or a special file ends it with one line that names the file.
import base64
import json
import os
import stat
import sys

root = sys.argv[1]
# Every lookup below goes through this descriptor, so that a directory that is
# replaced during the read cannot mix two stores.
try:
    directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
except OSError:
    sys.exit('store directory is missing or a symbolic link')


def lstat(name):
    try:
        found = os.stat(name, dir_fd=directory, follow_symlinks=False)
    except OSError:
        found = None
    if found is None or not stat.S_ISREG(found.st_mode):
        sys.exit('store lacks a regular ' + name)
    return found


def read(name):
    try:
        # O_NONBLOCK: a file that became a FIFO after lstat must not hang.
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory)
        with os.fdopen(fd, 'rb') as source:
            return base64.b64encode(source.read()).decode('ascii')
    except OSError as error:
        sys.exit('store has an unreadable %s: %s' % (name, error.strerror))


files = {name: lstat(name) for name in ('ready', 'whoami', 'fsid', 'ceph_fsid', 'keyring', 'block')}
identity = {name: read(name) for name in ('whoami', 'fsid', 'ceph_fsid', 'keyring')}
identity['block'] = '%d:%d' % (files['block'].st_ino, files['block'].st_size)
print(json.dumps(identity))
