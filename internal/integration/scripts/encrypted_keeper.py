import errno, fcntl, hashlib, json, os, stat, struct, subprocess, sys, time

def run(*argv, data=None):
    r = subprocess.run(argv, input=data, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=120)
    return r.returncode, r.stdout.decode(errors="replace").strip(), r.stderr.decode(errors="replace").strip()[-400:]

def number(path):
    st = os.stat(path)
    return "%d:%d" % (os.major(st.st_rdev), os.minor(st.st_rdev))

def mapping(*select):
    # The mapping that select (a name, or "-u", UUID) names: its name, DM
    # UUID, number and open count, or exists False; an unreadable answer is
    # an error, never an absence.
    rc, out, err = run("dmsetup", "info", "-c", "--noheadings", "--separator", "|", "-o", "name,uuid,major,minor,open", *select)
    if rc != 0:
        return {"exists": False} if "does not exist" in err else {"exists": False, "error": "dmsetup info: " + err}
    f = out.split("|")
    if len(f) != 5:
        return {"exists": False, "error": "dmsetup info: %r" % out}
    return {"exists": True, "name": f[0], "uuid": f[1], "number": "%s:%s" % (f[2], f[3]), "open": int(f[4])}

def exists(name):
    # Only for observations: an unreadable answer counts as not present.
    return mapping(name)["exists"]

def opened(name):
    m = mapping(name)
    return m["open"] if m["exists"] else None

def holders(num):
    try:
        return sorted(os.listdir("/sys/dev/block/%s/holders" % num))
    except OSError:
        return None

def redact(table):
    # crypt: start length crypt cipher key iv_offset device offset [options]
    f = table.split()
    if len(f) >= 5 and f[2] == "crypt":
        f[4] = "<redacted>"
    return " ".join(f)

def owned(uuid, num):
    # The mapping with DM UUID uuid while it still has number num, or None
    # and why not: "gone" when its absence is confirmed, "unknown: ..." when
    # it could not be inspected (never an absence), else the identity change.
    # A UUID is unique on the host, the number tells a mapping created again
    # under the same UUID.
    m = mapping("-u", uuid)
    if m.get("error"):
        return None, "unknown: " + m["error"]
    if not m["exists"]:
        return None, "gone"
    if m["number"] != num:
        return None, "%s now has number %s, not %s" % (uuid, m["number"], num)
    return m, ""

def unowned(why):
    if why == "gone":
        return {"outcome": "gone"}
    return {"outcome": "unknown" if why.startswith("unknown: ") else "refused", "error": why}

def loopinfo(loop):
    # LOOP_GET_STATUS64: the backing file's device and inode, read at once
    # from the kernel (sysfs and losetup lag a detach).
    try:
        num = number(loop)
        fd = os.open(loop, os.O_RDONLY)
    except OSError as e:
        return {"error": "%s: %s" % (loop, e)}
    try:
        buf = fcntl.ioctl(fd, 0x4C05, bytes(232))
    except OSError as e:
        if e.errno == errno.ENXIO:
            return {"attached": False, "number": num}
        return {"error": "%s: %s" % (loop, e)}
    finally:
        os.close(fd)
    dev, ino = struct.unpack_from("=QQ", buf)
    return {"attached": True, "number": num, "back_dev": "%d:%d" % (os.major(dev), os.minor(dev)), "inode": ino,
            "holders": holders(num)}

def header(loop):
    rc, uuid, _ = run("cryptsetup", "luksUUID", loop)
    rc2, dump, _ = run("cryptsetup", "luksDump", loop)
    offset = None
    for line in dump.splitlines():
        line = line.strip()
        if line.startswith("offset:") and "[bytes]" in line and offset is None:
            offset = int(line.split()[1])
    out = {"luks_uuid": uuid if rc == 0 else None, "data_offset": offset}
    if offset:
        h = hashlib.sha256()
        with open(loop, "rb") as f:
            h.update(f.read(offset))
        out["header_sha256"] = h.hexdigest()
    return out

def key():
    return sys.stdin.buffer.read()

def seen(name, uuid):
    # The recorded mapping (by UUID) or, when none is recorded, the mapping
    # that has the name; name_uuid is whoever has the name now.
    by_name = mapping(name)
    out = mapping("-u", uuid) if uuid != "-" else dict(by_name)
    out["name_uuid"] = by_name.get("uuid", "") if by_name["exists"] else ""
    if by_name.get("error"):
        out.setdefault("error", by_name["error"])
    if out["exists"]:
        out["table"] = redact(run("dmsetup", "table", out["name"])[1])
    return out

def release_dm(uuid, num):
    if uuid == "-":
        return {"outcome": "skipped"}
    m, why = owned(uuid, num)
    if m is None:
        return unowned(why)
    if m["open"] != 0 or holders(num) != []:
        return {"outcome": "held", "error": "open %d, holders %s" % (m["open"], holders(num))}
    err = ""
    for attempt in range(10):
        rc, _, err = run("dmsetup", "remove", "--verifyudev", "-u", uuid)
        if rc == 0:
            return {"outcome": "removed"}
        after = mapping("-u", uuid)
        if after.get("error"):
            # A failed removal and a failed inspection say nothing about
            # whether the mapping still exists.
            return {"outcome": "unknown", "error": "dmsetup remove: %s; %s" % (err, after["error"])}
        if not after["exists"]:
            return {"outcome": "removed"}
        time.sleep(0.5)
    return {"outcome": "failed", "error": "dmsetup remove: " + err}

def release_loop(loop, num, dev, ino):
    if loop == "-":
        return {"outcome": "skipped"}
    li = loopinfo(loop)
    if li.get("error"):
        return {"outcome": "refused", "error": li["error"]}
    if not li["attached"]:
        return {"outcome": "gone"}
    if (li["number"], li["back_dev"], li["inode"]) != (num, dev, int(ino)):
        return {"outcome": "refused", "error": "%s is %s backing %s inode %d, not %s backing %s inode %s" % (
            loop, li["number"], li["back_dev"], li["inode"], num, dev, ino)}
    if li["holders"] != []:
        # A held loop would only be marked for a lazy detach.
        return {"outcome": "held", "error": "holders %s" % li["holders"]}
    rc, _, err = run("losetup", "-d", loop)
    for attempt in range(20):
        li = loopinfo(loop)
        if not li.get("error") and (not li["attached"] or (li["back_dev"], li["inode"]) != (dev, int(ino))):
            return {"outcome": "removed"}
        time.sleep(0.25)
    return {"outcome": "failed", "error": "losetup -d: rc %d %s" % (rc, err)}

def node_entry(name):
    path = "/dev/mapper/" + name
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return None
    except OSError as err:
        return {"name": name, "kind": "unknown", "error": str(err)}
    e = {"name": name}
    if stat.S_ISLNK(st.st_mode):
        e["kind"] = "symlink"
    elif stat.S_ISBLK(st.st_mode):
        num = "%d:%d" % (os.major(st.st_rdev), os.minor(st.st_rdev))
        e["kind"], e["number"] = "block", num
        try:
            os.stat("/sys/dev/block/" + num)
            e["live"] = True
        except FileNotFoundError:
            e["live"] = False
        except OSError as err:
            e["error"] = "/sys/dev/block/%s: %s" % (num, err)
        try:
            with open("/sys/dev/block/%s/dm/name" % num) as f:
                e["dm_name"] = f.read().strip()
        except FileNotFoundError:
            e["dm_name"] = ""
        except OSError as err:
            e["error"] = "/sys/dev/block/%s/dm/name: %s" % (num, err)
    elif stat.S_ISCHR(st.st_mode):
        e["kind"] = "char"
    else:
        e["kind"] = "other"
    return e

action, arg = sys.argv[1], sys.argv[2]
out = {"action": action}
if action == "admit":
    rc, listed, err = run("dmsetup", "targets")
    out["targets"] = [line.split()[0] for line in listed.splitlines() if line.strip()] if rc == 0 else None
    out["kernel"] = os.uname().release
    out["cryptsetup"] = run("cryptsetup", "--version")[1]
    if rc != 0:
        out["error"] = "dmsetup targets: " + err
elif action == "create":
    path, size = arg, int(sys.argv[3])
    with open(path, "xb") as f:
        f.truncate(size)
    st = os.stat(path)
    out["file"] = path
    rc, loop, err = run("losetup", "--find", "--show", path)
    if rc != 0:
        out["error"] = "losetup: " + err
    else:
        out["loop"] = loop
        li = loopinfo(loop)
        if li.get("error") or not li["attached"]:
            out["error"] = "loop identity: %s" % li
        elif (li["back_dev"], li["inode"]) != ("%d:%d" % (os.major(st.st_dev), os.minor(st.st_dev)), st.st_ino):
            out["error"] = "%s backs %s inode %d, not %s" % (loop, li["back_dev"], li["inode"], path)
        else:
            out["loop_number"], out["back_dev"], out["inode"] = li["number"], li["back_dev"], li["inode"]
elif action == "format":
    rc, _, err = run("cryptsetup", "luksFormat", "--batch-mode", "--type", "luks2", "--cipher", "aes-xts-plain64",
                     "--key-size", "512", "--hash", "sha256", "--pbkdf", "pbkdf2", "--pbkdf-force-iterations", "1000",
                     "--key-file", "-", arg, data=key())
    out["rc"] = rc
    if rc != 0:
        out["error"] = "luksFormat: " + err
    out.update(header(arg))
elif action == "open":
    name = sys.argv[3]
    before = mapping(name)
    out["existed"] = before["exists"]
    rc, _, err = run("cryptsetup", "open", "--type", "luks2", "--key-file", "-", arg, name, data=key())
    out["rc"], out["message"] = rc, err
    m = mapping(name)
    lookup = [x["error"] for x in (before, m) if x.get("error")]
    if lookup:
        out["lookup_error"] = "; ".join(lookup)
    out["mapped"] = m["exists"]
    if m["exists"]:
        out["uuid"], out["number"] = m["uuid"], m["number"]
        out["table"] = redact(run("dmsetup", "table", name)[1])
        out["bytes"] = int(run("blockdev", "--getsize64", "/dev/mapper/" + name)[1] or 0)
    out.update(header(arg))
elif action == "header":
    out.update(header(arg))
elif action == "linear":
    uuid, cuuid, cnum = sys.argv[3], sys.argv[4], sys.argv[5]
    crypt, why = owned(cuuid, cnum)
    if crypt is None:
        out["error"] = "crypt mapping: " + why
    else:
        sectors = int(run("blockdev", "--getsz", "/dev/mapper/" + crypt["name"])[1])
        rc, _, err = run("dmsetup", "create", "--verifyudev", arg, "--uuid", uuid, "--table", "0 %d linear %s 0" % (sectors, cnum))
        out["rc"] = rc
        if rc != 0:
            out["error"] = "dmsetup create: " + err
        m = mapping("-u", uuid)
        if m.get("error"):
            out["lookup_error"] = m["error"]
        elif m["exists"]:
            node = "/dev/mapper/" + m["name"]
            out["uuid"], out["path"], out["number"] = m["uuid"], node, m["number"]
            out["bytes"] = int(run("blockdev", "--getsize64", node)[1])
elif action == "retarget":
    node, why = owned(arg, sys.argv[3])
    target = sys.argv[4]
    lower = None
    if node is not None and target != "error":
        lower, why = owned(target, sys.argv[5])
    if node is None or (target != "error" and lower is None):
        out["error"] = "not the recorded mapping: " + why
    else:
        sectors = int(run("dmsetup", "table", "-u", arg)[1].split()[1])
        table = "0 %d error" % sectors if target == "error" else "0 %d linear %s 0" % (sectors, lower["number"])
        steps = []
        for argv in (("dmsetup", "suspend", "--noudevsync", node["name"]), ("dmsetup", "load", "--noudevsync", node["name"], "--table", table),
                     ("dmsetup", "resume", "--noudevsync", node["name"])):
            rc, _, err = run(*argv)
            steps.append({"step": argv[1], "rc": rc})
            if rc != 0:
                out["error"] = "dmsetup %s: %s" % (argv[1], err)
                break
        out["steps"], out["table"] = steps, run("dmsetup", "table", "-u", arg)[1]
elif action == "stack":
    crypt, loop, path = sys.argv[3], sys.argv[4], sys.argv[5]
    out["node_table"] = run("dmsetup", "table", arg)[1]
    out["node_open"] = opened(arg)
    if exists(crypt):
        num = number("/dev/mapper/" + crypt)
        out["crypt_number"], out["crypt_table"] = num, redact(run("dmsetup", "table", crypt)[1])
        out["crypt_open"], out["crypt_holders"] = opened(crypt), holders(num)
    out["loop_number"] = number(loop)
    rc, back, _ = run("losetup", "--list", "--noheadings", "--output", "BACK-FILE", loop)
    out["loop_backing"] = back.strip() if rc == 0 else None
    out["loop_holders"] = holders(out["loop_number"])
    out["file"] = path
elif action == "close":
    m, why = owned(arg, sys.argv[3])
    if m is None:
        r = unowned(why)
        out["closed"] = r["outcome"] == "gone"
        if not out["closed"]:
            out["error"] = "%s: %s" % (r["outcome"], why)
    else:
        out["open_before"], out["holders_before"] = m["open"], holders(m["number"])
        r = release_dm(arg, sys.argv[3])
        out["closed"] = r["outcome"] in ("removed", "gone")
        if not out["closed"]:
            out["error"] = "%s: %s" % (r["outcome"], r.get("error", ""))
elif action == "scan":
    marker, count, tail = bytes.fromhex(sys.argv[3]), 0, b""
    with open(arg, "rb") as f:
        while True:
            chunk = f.read(8 << 20)
            if not chunk:
                break
            data = tail + chunk
            count += data.count(marker)
            # Keep less than one marker, so a match is never counted twice.
            tail = data[-(len(marker) - 1):]
    out["path"], out["count"] = arg, count
elif action == "foreign":
    rc, _, err = run("dmsetup", "create", "--verifyudev", arg, "--uuid", sys.argv[3], "--table", "0 1 error")
    out["rc"] = rc
    if rc != 0:
        out["error"] = "dmsetup create: " + err
    m = mapping("-u", sys.argv[3])
    if m.get("error"):
        out["lookup_error"] = m["error"]
    elif m["exists"]:
        out["uuid"], out["number"] = m["uuid"], m["number"]
elif action == "observe":
    node_uuid, crypt, crypt_uuid, loop = sys.argv[3], sys.argv[4], sys.argv[5], sys.argv[6]
    out["seen_node"], out["seen_crypt"] = seen(arg, node_uuid), seen(crypt, crypt_uuid)
    out["seen_loop"] = loopinfo(loop) if loop != "-" else {"attached": False}
elif action == "remove":
    node_uuid, node_num, crypt_uuid, crypt_num, loop, loop_num, loop_dev, loop_ino, path = sys.argv[2:11]
    # Top down: a layer is removed only once nothing holds it, so a kept
    # layer keeps everything under it.
    out["release_node"] = release_dm(node_uuid, node_num)
    out["release_crypt"] = release_dm(crypt_uuid, crypt_num)
    out["release_loop"] = release_loop(loop, loop_num, loop_dev, loop_ino)
    try:
        present = path != "-" and os.lstat(path) is not None
    except FileNotFoundError:
        present = False
    except OSError as err:
        present = None
        out["release_file"] = {"outcome": "unknown", "error": str(err)}
    if path == "-":
        out["release_file"] = {"outcome": "skipped"}
    elif present is False:
        out["release_file"] = {"outcome": "gone"}
    elif present:
        rc, listed, err = run("losetup", "-j", path)
        if rc != 0 or listed != "":
            out["release_file"] = {"outcome": "held", "error": "loops %r %s" % (listed, err)}
        else:
            os.unlink(path)
            out["release_file"] = {"outcome": "removed"}
elif action == "nodes":
    out["nodes"] = [e for e in (node_entry(n) for n in sorted(os.listdir("/dev/mapper"))) if e]
elif action == "unnode":
    results = []
    for name, num in zip(sys.argv[2::2], sys.argv[3::2]):
        e = node_entry(name)
        r = {"name": name}
        if e is None:
            r["outcome"] = "gone"
        elif e.get("error") or e["kind"] != "block" or e["number"] != num or e["live"]:
            r["outcome"], r["error"] = "refused", "%s is %s" % (name, json.dumps(e))
        else:
            os.unlink("/dev/mapper/" + name)
            r["outcome"] = "removed"
        results.append(r)
    out["unnode"] = results
else:
    raise SystemExit("unknown action " + action)
print(json.dumps(out))