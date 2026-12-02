# Executed by python3, including on images whose default shell is minimal.
import errno
import fcntl
import json
import os
import stat
import sys
import time

mode, root, token, budget, seconds, ceiling = sys.argv[1:]
budget, seconds, ceiling = int(budget), float(seconds), int(ceiling)
base = '/tmp/tc-capacity'
os.makedirs(base, mode=0o700, exist_ok=True)


def vfs():
    s = os.statvfs(root)
    return dict(total_bytes=s.f_blocks*s.f_frsize,
                available_bytes=s.f_bavail*s.f_frsize,
                free_inodes=s.f_favail, device=os.stat(root).st_dev)


def validate():
    s = os.lstat(root)
    if not stat.S_ISDIR(s.st_mode):
        raise RuntimeError('store mount is not a directory')
    dev = '%d:%d' % (os.major(s.st_dev), os.minor(s.st_dev))
    mounts = [line for line in open('/proc/self/mountinfo')
              if line.split()[2] == dev and line.split()[4] == root]
    if len(mounts) != 1 or ' - tmpfs ' not in mounts[0]:
        raise RuntimeError('store is not its own tmpfs mount')
    unit = os.statvfs(root).f_frsize
    if vfs()['total_bytes'] != ((ceiling + unit-1)//unit)*unit:
        raise RuntimeError('filesystem ceiling differs')


validate()
if mode == 'probe':
    print(json.dumps(vfs()))
    sys.exit(0)
if len(token) != 36 or any(c not in '0123456789abcdef-' for c in token):
    raise RuntimeError('invalid ownership token')
path = root + '/.tc-fill-' + token
meta = base + '/' + token + '.json'
lock = os.open(base + '/' + token + '.lock', os.O_CREAT | os.O_NOFOLLOW | os.O_RDWR, 0o600)
# Never unlink this lock: delayed exec requests must observe the same inode.
fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)


def save(r):
    tmp = meta + '.new'
    with open(tmp, 'w') as f:
        json.dump(r, f)
    os.replace(tmp, meta)


try:
    with open(meta) as f:
        record = json.load(f)
except FileNotFoundError:
    record = None

if mode == 'release':
    # Tombstone before unlink also fences a fill whose exec was accepted late.
    r = record or dict(outcome='unknown', complete=False, closed=True)
    r['fenced'] = True
    save(r)
    try:
        s = os.lstat(path)
    except FileNotFoundError:
        s = None
    if s is not None:
        if record is None or not stat.S_ISREG(s.st_mode) or s.st_nlink != 1 or (s.st_dev, s.st_ino) != (r['device'], r['inode']):
            raise RuntimeError('filler identity differs; refusing removal')
        os.unlink(path)
    r['after'] = vfs()
    r['closed'] = True
    r['released'] = True
    save(r)
    print(json.dumps(r))
elif mode == 'status':
    if (record is None or not record.get('complete') or not record.get('closed')
            or record.get('outcome') not in ('unreached', 'allocation-refused', 'byte-ceiling')):
        raise RuntimeError('writer result is unknown')
    print(json.dumps(record))
elif mode == 'fill':
    if record is not None:
        raise RuntimeError('fill was already dispatched or released; no replay')
    r = dict(outcome='unknown', complete=False, written_bytes=0, closed=False,
             before=vfs(), released=False, errno=0)
    # Save dispatch before create so an interrupted writer cannot be replayed.
    save(r)
    fd = -1
    start = time.monotonic()
    finished = False
    try:
        try:
            fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
        except OSError as e:
            r['errno'] = e.errno
            r['at_refusal'] = vfs()
            r['outcome'] = 'allocation-refused'
        if fd >= 0:
            s = os.fstat(fd)
            r.update(device=s.st_dev, inode=s.st_ino)
            save(r)
            data = b'\xa5' * (64*1024)
            while True:
                if r['written_bytes'] >= budget or time.monotonic()-start >= seconds:
                    r['outcome'] = 'unreached'
                    break
                try:
                    n = os.write(fd, data[:min(len(data), budget-r['written_bytes'])])
                    r['written_bytes'] += n
                except OSError as e:
                    r['errno'] = e.errno
                    r['at_refusal'] = vfs()
                    r['outcome'] = 'allocation-refused'
                    if e.errno == errno.ENOSPC and r['at_refusal']['available_bytes'] == 0 and r['at_refusal']['free_inodes'] > 0:
                        r['outcome'] = 'byte-ceiling'
                    break
            os.fsync(fd)
        finished = True
    finally:
        if fd >= 0:
            os.close(fd)
        r['closed'] = True
        r['complete'] = finished
        r['after'] = vfs()
        save(r)
    print(json.dumps(r))
else:
    raise RuntimeError('unknown mode')
