# Requires Python 3.7: the interposer does not load on the images with Python 3.6, so no MON of theirs has a clock file.

import json, os, socket, stat, struct, sys, time

def ticks():
    with open('/proc/1/stat') as f:
        data = f.read()
    return int(data[data.rindex(')') + 2:].split()[19])

def owned(path):
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return {'present': False}
    if not stat.S_ISREG(st.st_mode):
        return {'present': True, 'regular': False}
    with open(path, 'rb') as f:
        text = f.read(4096).decode('utf-8', 'replace')
    return {'present': True, 'regular': True, 'dev': st.st_dev, 'ino': st.st_ino, 'text': text}

def environ():
    with open('/proc/1/environ', 'rb') as f:
        items = f.read().split(b'\0')
    env = {}
    for item in items:
        key, sep, value = item.partition(b'=')
        if sep:
            env[key.decode('utf-8', 'replace')] = value.decode('utf-8', 'replace')
    return env

def mapped(pid, path):
    with open('/proc/%s/maps' % pid) as f:
        return any(line.rstrip('\n').endswith(' ' + path) for line in f)

def recv(sock, n):
    data = b''
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            raise SystemExit('admin socket closed early')
        data += chunk
    return data

op = sys.argv[1]
if op == 'inspect':
    interposer, path = sys.argv[2], sys.argv[3]
    out = {'file': owned(path)}
    if interposer:
        out.update(start_ticks=ticks(), environ=environ(), mapped=mapped(1, interposer),
                   self_preload='LD_PRELOAD' in os.environ or mapped('self', interposer))
elif op == 'write':
    path, text = sys.argv[2], sys.argv[3]
    fd = os.open(path, os.O_WRONLY | os.O_TRUNC | os.O_NOFOLLOW)
    try:
        os.write(fd, text.encode())
        os.fsync(fd)
    finally:
        os.close(fd)
    out = {'file': owned(path)}
elif op == 'measure':
    path = sys.argv[2]
    if not stat.S_ISSOCK(os.stat(path).st_mode):
        raise SystemExit(path + ' is not a socket')
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    sock.settimeout(30)
    sock.connect(path)
    ticks_before = ticks()
    before = time.time_ns()
    sock.sendall(b'{"prefix": "mon_status"}\0')
    size = struct.unpack('>I', recv(sock, 4))[0]
    recv(sock, size)
    after = time.time_ns()
    sock.close()
    out = {'before': before, 'after': after, 'ticks_before': ticks_before, 'ticks_after': ticks()}
else:
    raise SystemExit('unknown operation ' + op)
json.dump(out, sys.stdout)
