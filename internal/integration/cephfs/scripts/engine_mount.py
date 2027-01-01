
import ctypes, json, os, sys
libc = ctypes.CDLL(None, use_errno=True)
op, point = sys.argv[1], sys.argv[2]
parent = os.path.dirname(point)

def table(pid):
    out = []
    with open("/proc/%s/mountinfo" % pid) as f:
        for line in f:
            v = line.split()
            sep = v.index("-")
            out.append({"mount_id": v[0], "dev": v[2], "point": v[4], "fstype": v[sep + 1], "source": v[sep + 2]})
    return out

engines = []
for p in os.listdir("/proc"):
    try:
        if p.isdigit() and open("/proc/%s/comm" % p).read().strip() == "dockerd" and os.path.isdir("/proc/%s/root%s" % (p, parent)):
            engines.append(p)
    except OSError:
        pass
if len(engines) != 1:
    sys.exit("want the one engine daemon that has %s, found %s" % (parent, engines))
engine = engines[0]
here = [e for e in table(engine) if e["point"] == point]
if op == "state":
    devs = set()
    for p in os.listdir("/proc"):
        if p.isdigit():
            try:
                devs.update(e["dev"] for e in table(p) if e["fstype"] == "ceph")
            except (OSError, ValueError):
                pass
    marker = ""
    try:
        with open("/proc/%s/root%s/ctg-cover" % (engine, point)) as f:
            marker = f.read()
    except OSError:
        pass
    exists = os.path.isdir("/proc/%s/root%s" % (engine, point))
    print(json.dumps({"here": here, "ceph": sorted(devs), "marker": marker, "exists": exists}))
    sys.exit(0)
if op == "uncover" and not (here and here[-1]["fstype"] == "tmpfs" and here[-1]["source"] == "ctg-cover"):
    sys.exit(0)
fd = os.open("/proc/%s/ns/mnt" % engine, os.O_RDONLY)
if libc.setns(fd, 0x00020000) != 0:
    sys.exit("setns: " + os.strerror(ctypes.get_errno()))
if op == "cover":
    if libc.mount(b"ctg-cover", point.encode(), b"tmpfs", 0, b"size=1m,mode=0755") != 0:
        sys.exit("mount the cover: " + os.strerror(ctypes.get_errno()))
    with open(point + "/ctg-cover", "w") as f:
        f.write(sys.argv[3])
elif op in ("umount", "uncover"):
    if libc.umount2(point.encode(), 0) != 0:
        sys.exit("umount: " + os.strerror(ctypes.get_errno()))
    if op == "uncover":
        try:
            os.rmdir(point)
        except OSError:
            pass
else:
    sys.exit("unknown op " + op)
