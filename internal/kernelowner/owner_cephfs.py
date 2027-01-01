# CephFS.

def mountinfo(pid):
    """The mount table of pid's mount namespace; OSError when unreadable."""
    out = []
    with open("%s/%s/mountinfo" % (PROC, pid)) as f:
        lines = f.readlines()
    for line in lines:
        left, sep, right = line.partition(" - ")
        if not sep:
            continue
        fields, rest = left.split(), right.split()
        if len(fields) < 5 or len(rest) < 3:
            continue
        options = ",".join(o for o in rest[2].split(",") if not o.startswith(("secret=", "key=")))
        # read_only is the mount's own access mode, from its per-mount
        # options; options are its superblock's, which can stay rw.
        out.append({"mount_id": fields[0], "dev": fields[2], "root": fields[3], "point": fields[4].replace("\\040", " "),
                    "read_only": "ro" in fields[5].split(",") if len(fields) > 5 else False,
                    "fstype": rest[0], "source": rest[1], "options": options})
    return out


def namespaces(skip_ns):
    """(pid, namespace, mount table) of every mount namespace but skip_ns,
    once each. A table that cannot be read is unreadable evidence unless its
    process exited meanwhile."""
    seen = set()
    try:
        names = os.listdir(PROC)
    except OSError as e:
        raise Unreadable("cannot list %s: %s" % (PROC, e.strerror or e)) from e
    for name in names:
        if not name.isdigit():
            continue
        space = ns(name, "mnt")
        if not space or space in seen or space == skip_ns:
            continue
        try:
            entries = mountinfo(name)
        except OSError as e:
            if exited(name):
                # Another process may still show this namespace.
                continue
            raise Unreadable("cannot read the mount table of process %s in %s: %s" % (name, space, e.strerror or e)) from e
        seen.add(space)
        yield name, space, entries


def holder(pid, space, points):
    cgroup = read("%s/%s/cgroup" % (PROC, pid))
    container = re.findall(r"[0-9a-f]{64}", cgroup)
    return {"namespace": space, "pid": int(pid), "command": read("%s/%s/comm" % (PROC, pid)),
            "container": container[-1] if container else "", "points": points}


def holders(native, skip_ns):
    """Mount namespaces other than skip_ns with a mount of the superblock of
    the confirmed mount native."""
    out = []
    for pid, space, entries in namespaces(skip_ns):
        points = [e["point"] for e in entries if same_superblock(e, native)]
        if points:
            out.append(holder(pid, space, points))
    return out


def engine_mounts(engine):
    try:
        return mountinfo(engine)
    except OSError as e:
        raise Unreadable("cannot read the mount table of the engine daemon (process %s): %s" % (engine, e.strerror or e)) from e


def superblock_keys(native):
    """The fields that name a mount's superblock. A CephFS superblock has an
    anonymous device number, which is reused, and its options name the
    cluster, client and filesystem. A block filesystem's device is the
    record's own mapping, and the filesystem changes its superblock options
    itself, as ext4 does when it grows online, so they name nothing."""
    keys = ("fstype", "dev", "source")
    return keys + ("options",) if native.get("fstype") == "ceph" else keys


def same_mount(entry, native):
    """Whether a mountinfo entry is the confirmed mount: mount IDs and
    device numbers are reused, so the superblock must match too."""
    return all(entry.get(k) == native.get(k) for k in ("mount_id", "root") + superblock_keys(native))


def same_superblock(entry, native):
    """Whether a mountinfo entry is a mount of the confirmed mount's
    superblock: a bind or a copy in another mount namespace keeps its
    superblock. The device number alone is reused once the superblock is
    gone."""
    return bool(native.get("dev")) and all(entry.get(k) == native.get(k) for k in superblock_keys(native))


def mount_state(native, engine):
    """present, covered, displaced, held, replaced or absent; the confirmed
    mount native in the engine namespace; and the holders. The mount is
    searched in the whole engine namespace: covered is under another mount
    at its point, displaced is at another path. Every other mount of its
    superblock, in the engine namespace or in another one, is a holder."""
    point = native.get("point")
    entries = engine_mounts(engine)
    space = ns(engine, "mnt")
    here = [e for e in entries if e["point"] == point]
    mine = [e for e in entries if same_mount(e, native)]
    held = holders(native, space) if native.get("dev") else []
    copies = [e["point"] for e in entries if same_superblock(e, native) and not same_mount(e, native)]
    if copies:
        held.insert(0, holder(engine, space, copies))
    if native.get("fstype") == "btrfs" and here and not mine:
        raise Unreadable("Btrfs mount identity changed")
    if mine and mine[-1]["point"] != point:
        return "displaced", mine[-1], held
    if mine and here[-1] is mine[-1]:
        if native.get("fstype") == "btrfs":
            bind_btrfs(here[-1], engine, native["member_device"], native["uuid"])
            if here[-1]["runtime_fsid"] != native["runtime_fsid"]:
                raise Unreadable("Btrfs runtime identity changed")
        return "present", here[-1], held
    if mine:
        return "covered", mine[-1], held
    if held:
        return "held", None, held
    return ("replaced" if here else "absent"), None, []


def detach_stdio():
    """Points a forked child's standard streams at /dev/null: a child that
    the kernel keeps after it is killed must not keep the reply open."""
    null = os.open(os.devnull, os.O_RDWR)
    for fd in (0, 1, 2):
        os.dup2(null, fd)
    os.close(null)


def private_mounts():
    """Makes the mounts directory a private mount of the current mount
    namespace, so that a kernel mount below it does not propagate into the
    other mount namespaces of a host whose /run is shared."""
    os.makedirs(MOUNTS, mode=0o755, exist_ok=True)
    with open("/proc/self/mountinfo") as f:
        here = [line.split() for line in f if line.split()[4] == MOUNTS]
    if here and not any(o.startswith(("shared:", "master:")) for o in here[-1][6:here[-1].index("-")]):
        return
    if not here and libc().mount(MOUNTS.encode(), MOUNTS.encode(), None, MS_BIND, None) != 0:
        raise OSError(ctypes.get_errno(), "bind mount %s" % MOUNTS)
    if libc().mount(None, MOUNTS.encode(), None, MS_PRIVATE, None) != 0:
        raise OSError(ctypes.get_errno(), "make %s private" % MOUNTS)


def unmount_child(engine, point, seconds):
    # The child keeps the engine lock: an unmount that outlives this command still runs in the kernel.
    r, w = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(r)
        detach_stdio()
        code = 0
        try:
            setns(engine, "mnt", CLONE_NEWNS)
            if libc().umount2(point.encode(), 0) != 0:
                code = ctypes.get_errno()
        except OSError as e:
            code = e.errno or errno.EIO
        os.write(w, str(code).encode())
        os._exit(0)
    os.close(w)
    return wait_child(pid, r, seconds)


def wait_child(pid, r, seconds):
    """Waits for a forked child that writes one error number to the pipe r
    and exits. Returns "exited" with that number, or EIO without one;
    "timeout" when the child had to be killed after seconds; or "pending"
    when it did not end within 10 seconds of the kill. Closes r."""
    try:
        deadline = time.monotonic() + seconds
        # The pipe is readable once the child has answered or exited.
        if select.select([r], [], [], max(0, seconds))[0]:
            data = os.read(r, 64).decode()
            if reap(pid, deadline):
                return "exited", int(data) if data else errno.EIO
        os.kill(pid, signal.SIGKILL)
        return ("timeout" if reap(pid, time.monotonic() + 10) else "pending"), None
    finally:
        os.close(r)


def reap(pid, deadline):
    """Whether the child pid ended, and was reaped, before deadline."""
    delay = 0.001
    while True:
        done, _ = os.waitpid(pid, os.WNOHANG)
        if done:
            return True
        if time.monotonic() >= deadline:
            return False
        time.sleep(delay)
        delay = min(2 * delay, 0.1)


def remove_point(engine, point):
    """Removes the empty mount point directory; never recursive. Returns ""
    or a note on a removal that did not end.

    The rmdir runs in a child in the engine daemon's mount namespace, where
    the kernel refuses it with EBUSY while a mount sits on the point. From
    the helper's own namespace it would remove the directory and detach
    such a mount, so when the engine namespace cannot be entered the point
    stays. The child closes its copy of the engine lock first, so that a
    removal that outlives this command does not keep the lock, and the wait
    for it is bounded like every other child's."""
    r, w = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(r)
        code = 0
        try:
            # The child gives the engine lock up: it is no kernel client command.
            if LOCK_FD is not None:
                os.close(LOCK_FD)
            detach_stdio()
            setns(engine, "mnt", CLONE_NEWNS)
            os.rmdir(point)
        except OSError as e:
            code = e.errno or errno.EIO
        except BaseException:
            code = errno.EIO
        os.write(w, str(code).encode())
        os._exit(0)
    os.close(w)
    how, _ = wait_child(pid, r, POINT_SECONDS)
    if how == "exited":
        return ""
    return "; the removal of its empty mount point %s did not end within %d seconds%s, and the point may stay" % (
        point, POINT_SECONDS, " and was killed" if how == "timeout" else " and may still run")


def cephfs_release(record, engine):
    try:
        return mount_release(record["native"], record, engine)
    except Unreadable as e:
        return {"outcome": "inaccessible", "detail": "the mount's state cannot be read: %s" % e}


def mount_release(native, record, engine):
    """Unmounts the confirmed mount native of record, never lazily, and
    confirms that no mount of its superblock is left."""
    state, _, held = mount_state(native, engine)
    point = native["point"]
    if state == "covered":
        return {"outcome": "ambiguous", "detail": "another mount covers the mount at its point; unmounting the point would remove that one", "holders": held}
    if state == "displaced":
        return {"outcome": "ambiguous", "detail": "the mount was moved from its point; it is left at its new path", "holders": held}
    if state == "held":
        return {"outcome": "retained", "detail": "the engine mount is gone but other mount namespaces still use its superblock", "holders": held}
    if state != "present":
        note = remove_point(engine, point)
        return {"outcome": "released", "detail": ("no mount of its superblock is left" if state == "absent" else "another mount sits at the point; it was left alone") + note}
    if held:
        return {"outcome": "retained", "detail": "consumers still hold the mount; release them first", "holders": held}
    how, code = unmount_child(engine, point, bound(record))
    if how == "pending":
        return {"outcome": "pending", "detail": "the unmount did not end after it was killed; it may still run in the kernel"}
    after, _, held = mount_state(native, engine)
    if after in ("absent", "replaced"):
        return {"outcome": "released", "detail": "unmounted" + remove_point(engine, point)}
    if after == "covered":
        return {"outcome": "ambiguous", "detail": "another mount covered the mount at its point during the unmount", "holders": held}
    if after == "displaced":
        return {"outcome": "ambiguous", "detail": "the mount was moved from its point during the unmount", "holders": held}
    if after == "held":
        return {"outcome": "retained", "detail": "a consumer took a reference during the unmount", "holders": held}
    if how == "timeout":
        return {"outcome": "retained", "detail": "the unmount timed out and the mount is still present"}
    return {"outcome": "retained", "detail": "the unmount failed: %s" % os.strerror(code or errno.EIO)}


def matches_intent(e, spec):
    options = e["options"].split(",")
    return (e["fstype"] == "ceph" and e["source"].endswith(":" + spec["root"]) and "fsid=" + spec["fsid"] in options
            and "name=" + spec["user"] in options
            and ("mds_namespace=" + spec["filesystem"] in options or "fs=" + spec["filesystem"] in options))


def superblock(e):
    return e["dev"], e["source"], e["options"]


def own_mount(here, spec):
    """The mount at a record's own point that its intent made: the only one
    there, with the intent's cluster, client, filesystem and root."""
    return here[0] if len(here) == 1 and here[0]["root"] == "/" and matches_intent(here[0], spec) else None


def held_superblocks(record, items, entries):
    """The superblocks that the other records of record's boot hold now. A
    record holds one only through a mount in the engine mount namespace
    that exists now: the mount with a confirmed record's whole identity, or
    an unconfirmed record's own mount at its point. A record's stored device
    number alone holds nothing, since the kernel reuses it."""
    held = set()
    for r in items:
        if r.get("kind") != "cephfs" or r.get("id") == record.get("id") or r.get("boot") != record.get("boot") or r.get("invalid"):
            continue
        if r.get("phase") == "confirmed":
            found = [e for e in entries if same_mount(e, r.get("native") or {})]
        else:
            mount = own_mount([e for e in entries if e["point"] == "%s/%s" % (MOUNTS, r.get("id"))], r.get("spec") or {})
            found = [mount] if mount else []
        held |= {superblock(e) for e in found}
    return held


def cephfs_candidate(record, engine, items):
    """The mount an unconfirmed record made: its own mount at its point.
    Anything else at the point is ambiguous and stays mounted. An empty
    point is absent only when no mount matching the intent survives in any
    mount namespace apart from the superblocks that other records hold now
    (elsewhere): the mount may have been moved away, or copied before it
    was unmounted."""
    spec = record["spec"]
    point = "%s/%s" % (MOUNTS, record["id"])
    entries = engine_mounts(engine)
    here = [e for e in entries if e["point"] == point]
    if here:
        mount = own_mount(here, spec)
        return ("present", mount) if mount else ("ambiguous", here[-1])
    held = held_superblocks(record, items, entries)
    found = [e for e in entries if matches_intent(e, spec) and superblock(e) not in held]
    if not found:
        for _, _, table in namespaces(ns(engine, "mnt")):
            found += [e for e in table if matches_intent(e, spec) and superblock(e) not in held]
    if found:
        return "elsewhere", found[-1]
    return "absent", None


ELSEWHERE = ("the record's point is empty, but a mount matching its intent that no other record holds exists elsewhere; "
             "it may be the record's mount moved or copied away")


def cmd_mount(rid, spec, lock_seconds, seconds):
    lock(lock_seconds, rid)
    conflicts = [r for r in classify(records(), engine=None) if r["outcome"] in UNRESOLVED and r["id"] != rid]
    if conflicts:
        refuse("conflict", "unresolved kernel client resources of an earlier owner; recover them first", resources=conflicts)
    with open(PROC + "/filesystems") as f:
        if not any(line.split() and line.split()[-1] == "ceph" for line in f):
            refuse("unregistered", "the engine kernel has no ceph filesystem type registered; nothing was mounted, so nothing asked to load a module")
    if load(rid) is not None:
        refuse("invalid", "the record already exists")
    if not owner_live(rid):
        refuse("invalid", "the helper does not hold the lease of this record")
    with open("/etc/ceph/ceph.conf") as conf:
        text = conf.read()
    hosts = re.search(r"^\s*mon[ _]host\s*=\s*(.+)$", text, re.M)
    addresses = re.findall(r"v2:([0-9.]+:[0-9]+)", hosts.group(1) if hosts else "")
    if not addresses:
        refuse("unsupported", "the client configuration has no IPv4 Messenger v2 MON address")
    fsid = re.search(r"^\s*fsid\s*=\s*(\S+)", text, re.M)
    if not fsid or fsid.group(1) != spec["fsid"]:
        refuse("invalid", "the client identity belongs to another cluster")
    secret = client_key(spec["user"])
    if secret is None:
        refuse("invalid", "the client keyring has no key")
    key_type = cephx_key_type(secret)
    engine = engine_pid()
    hostname = spec["hostname"]
    if libc().sethostname(hostname.encode(), len(hostname)) != 0:
        refuse("environment", "cannot set the helper's host name: %s" % os.strerror(ctypes.get_errno()))
    point = "%s/%s" % (MOUNTS, rid)
    record = {"version": VERSION, "id": rid, "kind": "cephfs", "boot": boot_id(), "phase": "intent", "created": now(), "timeout": int(seconds),
              "spec": spec, "point": point}
    save(record)
    options = "name=%s,secret=%s,mds_namespace=%s,fsid=%s,ms_mode=prefer-crc,noshare,mount_timeout=%d,osd_request_timeout=%d" % (
        spec["user"], secret, spec["filesystem"], spec["fsid"], max(1, int(seconds)), max(1, int(seconds)))
    if spec.get("recover_session") in ("no", "clean"):
        options += ",recover_session=" + spec["recover_session"]
    # The child keeps the engine lock: a mount that outlives this command still runs in the kernel.
    r, w = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(r)
        detach_stdio()
        code = 0
        try:
            if not spec.get("helper_network"):
                setns(engine, "net", CLONE_NEWNET)
            setns(engine, "mnt", CLONE_NEWNS)
            private_mounts()
            os.makedirs(point, mode=0o755, exist_ok=True)
            flags = MS_RDONLY if spec.get("read_only") else 0
            if libc().mount((",".join(addresses) + ":" + spec["root"]).encode(), point.encode(), b"ceph", flags, options.encode()) != 0:
                code = ctypes.get_errno()
        except OSError as e:
            code = e.errno or errno.EIO
        os.write(w, str(code).encode())
        os._exit(0)
    os.close(w)
    # A refused mount tears its sessions down before mount(2) returns, and
    # each wait of the teardown may last the mount timeout.
    how, code = wait_child(pid, r, bound(record))
    try:
        state, entry = cephfs_candidate(record, engine, records())
    except Unreadable as e:
        emit(status="uncertain", how=how, errno=code, key_type=key_type, candidate="inaccessible",
             message="the outcome of the mount is not established (%s); the record is kept for recovery" % e)
    if how == "exited" and code == 0 and state == "present":
        record["native"] = dict(entry, point=point, hostname=hostname)
        record["phase"] = "confirmed"
        save(record)
        emit(status="ok", native=record["native"], key_type=key_type, monitors=len(addresses))
    if how == "exited" and state == "absent":
        retire(record)
        note = remove_point(engine, point)
        emit(status="failed", errno=code, key_type=key_type, message="the kernel refused the mount: %s%s" % (os.strerror(code or errno.EIO), note))
    emit(status="uncertain", how=how, errno=code, key_type=key_type, candidate=state,
         message="the outcome of the mount is not established; the record is kept for recovery")


def cmd_umount(rid, lock_seconds):
    lock(lock_seconds, rid)
    try:
        umount_record(rid)
    except Unreadable as e:
        emit(status="ok", outcome="inaccessible", detail="the mount's state cannot be read: %s" % e)


def umount_record(rid):
    record = load(rid)
    if record is None:
        emit(status="ok", outcome="released", detail="no record")
    if record.get("invalid"):
        emit(status="ok", outcome="inaccessible", detail="the owner record cannot be read")
    engine = engine_pid()
    if record.get("phase") != "confirmed":
        state, entry = cephfs_candidate(record, engine, records())
        if state == "absent":
            retire(record)
            note = remove_point(engine, record["point"])
            emit(status="ok", outcome="released", detail="the unconfirmed mount does not exist" + note)
        if state == "ambiguous":
            emit(status="ok", outcome="ambiguous", detail="a different mount sits at the record's point")
        if state == "elsewhere":
            emit(status="ok", outcome="ambiguous", detail=ELSEWHERE, candidates=[entry])
        record["native"], record["phase"] = dict(entry, point=record["point"], hostname=record["spec"].get("hostname", "")), "confirmed"
        save(record)
    result = cephfs_release(record, engine)
    if result["outcome"] == "released":
        retire(record)
    emit(status="ok", **result)


def cmd_annotate(rid, values, lock_seconds):
    lock(lock_seconds, rid)
    record = load(rid)
    if record is None or record.get("phase") != "confirmed":
        refuse("invalid", "no confirmed record")
    record.setdefault("native", {}).update({k: v for k, v in values.items() if k in ("session_id", "session_address")})
    save(record)
    emit(status="ok")
