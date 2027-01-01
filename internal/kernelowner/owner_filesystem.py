# Filesystems on kernel RBD mappings.

def device_path(m):
    """The path of mapping m's block device in this helper."""
    return "%s/rbd%s" % (DEV, m["id"])


def read_superblock(path, offset):
    try:
        fd = os.open(path, os.O_RDONLY)
        try:
            return os.pread(fd, 1024, offset)
        finally:
            os.close(fd)
    except OSError as e:
        raise Unreadable("cannot read %s: %s" % (path, e.strerror or e)) from e


def xfs_uuid(path):
    """Read the primary XFS UUID. Reject an external log or realtime device."""
    data = read_superblock(path, 0)
    if (len(data) < 512 or data[:4] != b"XFSB" or any(data[16:24])
            or not any(data[48:56]) or not any(data[32:48])):
        return ""
    return format_uuid(data[32:48])


def format_uuid(raw):
    u = raw.hex()
    return "%s-%s-%s-%s-%s" % (u[:8], u[8:12], u[12:16], u[16:20], u[20:])


def ext4_uuid(path):
    """The UUID of an extent-capable ext4 superblock of the device at path,
    or "" when the device has none."""
    data = read_superblock(path, 1024)
    if len(data) < 0x78 or int.from_bytes(data[0x38:0x3A], "little") != EXT_MAGIC:
        return ""
    # ext2 and ext3 share the magic. Require the ext4 extents feature.
    if not int.from_bytes(data[0x60:0x64], "little") & 0x40 or not any(data[0x68:0x78]):
        return ""
    return format_uuid(data[0x68:0x78])


def blank(path, size):
    """Whether the first and last BLANK bytes of the device are zero."""
    try:
        fd = os.open(path, os.O_RDONLY)
        try:
            head = os.pread(fd, min(BLANK, size), 0)
            tail = os.pread(fd, min(BLANK, size), max(0, size - BLANK))
        finally:
            os.close(fd)
    except OSError as e:
        raise Unreadable("cannot read %s: %s" % (path, e.strerror or e)) from e
    return len(head) == min(BLANK, size) and not any(head) and not any(tail)


def present_mapping(rid):
    """The confirmed kernel RBD record rid and its mapping, which must be
    present with the recorded identity."""
    record = load(rid)
    if record is None or record.get("kind") != "krbd" or record.get("phase") != "confirmed" or record.get("invalid"):
        refuse("invalid", "no confirmed kernel RBD record")
    state, current = rbd_state(record)
    if state != "present":
        refuse("invalid", "the record's mapping is %s" % ("absent" if state == "absent" else "replaced by another image"))
    return record, current


def held_device(pid):
    """The device numbers of the block device that process pid holds open on
    descriptor 3, or None."""
    try:
        st = os.stat("%s/%d/fd/3" % (PROC, pid))
    except OSError:
        return None
    return (os.major(st.st_rdev), os.minor(st.st_rdev)) if stat.S_ISBLK(st.st_mode) else None


def cmd_blank(rid, holder, lock_seconds):
    """Refuses unless the record's device carries no signature and process
    holder, the formatter, holds that device open: only a blank device of
    the record's own image may be formatted. The formatter's open device
    cannot be unmapped, and its device numbers cannot be reused, until the
    formatter is gone."""
    lock(lock_seconds, rid)
    record, current = present_mapping(rid)
    if "fs" in record:
        refuse("invalid", "the device has a filesystem mount")
    if current.get("read_only"):
        refuse("invalid", "the mapping is read-only")
    if not blank(device_path(current), current["size"]):
        refuse("invalid", "the device of the record's image is not blank; nothing was formatted")
    held = held_device(holder)
    if held != (current.get("major"), current.get("minor")):
        refuse("invalid", "the formatter holds %s, not the record's device %s:%s; nothing was formatted"
               % ("%d:%d" % held if held else "no block device", current.get("major"), current.get("minor")))
    emit(status="ok", native=current)


def btrfs_uuid(path):
    # Primary superblock and its embedded dev_item. Exclude seeding,
    # multi-device, UUID rewrite and alternate metadata UUID layouts.
    data = read_superblock(path, 65536)
    if (len(data) < 299 or data[64:72] != b"_BHRfS_M"
            or int.from_bytes(data[48:56], "little") != 65536
            or int.from_bytes(data[56:64], "little") & ((1 << 32) | (1 << 35) | (1 << 36))
            or int.from_bytes(data[136:144], "little") != 1
            or int.from_bytes(data[188:196], "little") & (1 << 10)
            or not any(data[32:48]) or not any(data[267:283]) or data[283:299] != data[32:48]):
        return ""
    return format_uuid(data[32:48])


def bind_btrfs(entry, engine, member, expected):
    """Bind the actual mount descriptor to its only sysfs member.
    The anonymous mountinfo device is shared by binds of the top tree."""
    if entry["root"] != "/" or "subvolid=5" not in entry["options"].split(","):
        raise Unreadable("unexpected Btrfs root")
    try:
        fd = os.open("%s/%d/root%s" % (PROC, engine, entry["point"]), os.O_RDONLY | os.O_DIRECTORY)
        try:
            with open("/proc/self/fdinfo/%d" % fd) as info:
                if not re.search(r"^mnt_id:\s+" + re.escape(entry["mount_id"]) + r"$", info.read(), re.M):
                    raise Unreadable("Btrfs mount changed")
            buf = bytearray(1024)
            fcntl.ioctl(fd, 0x8400941f, buf)  # BTRFS_IOC_FS_INFO
        finally:
            os.close(fd)
        runtime = format_uuid(buf[16:32])
        base = SYS + "/fs/btrfs/" + runtime
        devices = os.listdir(base + "/devices")
        if int.from_bytes(buf[8:16], "little") != 1 or len(devices) != 1:
            raise Unreadable("expected one Btrfs device")
        with open(base + "/devices/" + devices[0] + "/dev") as dev:
            if dev.read().strip() != member:
                raise Unreadable("wrong Btrfs member")
        if runtime != expected:
            with open(base + "/temp_fsid") as temp:
                if temp.read().strip() != "1":
                    raise Unreadable("unexpected Btrfs runtime FSID")
        if btrfs_uuid(DEV + "/" + os.path.basename(entry["source"])) != expected:
            raise Unreadable("Btrfs disk identity changed")
        entry.update(member_device=member, runtime_fsid=runtime)
    except OSError as e:
        raise Unreadable("cannot verify Btrfs member: %s" % e) from e


FS_UUID = {"btrfs": btrfs_uuid, "ext4": ext4_uuid, "xfs": xfs_uuid}


def check_fs_record(record):
    """Refuse incomplete or contradictory identities before any release."""
    fs = record["fs"]
    mapping = record.get("native") or {}
    kind = fs.get("fstype")
    spec = record.get("spec") or {}
    if (not isinstance(kind, str) or kind not in FS_UUID or record.get("phase") != "confirmed" or fs.get("phase") not in ("confirmed", "intent")
            or not ID.fullmatch(str(fs.get("uuid"))) or not ID.fullmatch(str(mapping.get("cluster_fsid")))
            or not all(mapping.get(key) for key in ("pool", "name", "image_id", "client_id"))
            or not isinstance(mapping.get("pool_ns"), str) or mapping.get("current_snap") != "-"
            or not all(spec.get(key) for key in ("fsid", "pool", "image")) or not matches_spec(mapping, spec)
            or (spec.get("image_id") and mapping.get("image_id") != spec["image_id"])
            or not str(mapping.get("id", "")).isdigit() or mapping.get("path") != "/dev/rbd" + str(mapping["id"])
            or not isinstance(mapping.get("major"), int) or not isinstance(mapping.get("minor"), int)
            or mapping["major"] <= 0 or mapping["minor"] < 0):
        raise Unreadable("incomplete filesystem or mapping identity")
    native = fs.get("native") or {}
    if fs.get("phase") == "confirmed":
        if (not str(native.get("mount_id", "")).isdigit() or native.get("root") != "/" or native.get("fstype") != kind
                or native.get("uuid") != fs["uuid"] or native.get("source") != mapping["path"]
                or native.get("member_device" if kind == "btrfs" else "dev") != "%s:%s" % (mapping["major"], mapping["minor"])
                or (kind == "btrfs" and (not ID.fullmatch(str(native.get("runtime_fsid"))) or not native.get("dev")))):
            raise Unreadable("inconsistent filesystem mount identity")
    elif native:
        raise Unreadable("unconfirmed filesystem already has a mount identity")
    if (native or fs).get("point") != "%s/%s" % (MOUNTS, record["id"]):
        raise Unreadable("invalid filesystem mount point")


def own_fs_mount(entries, point, mapping, kind, engine=None, expected=None):
    """present with the record's own filesystem mount of its device at point,
    ambiguous with another mount there, or absent."""
    here = [e for e in entries if e["point"] == point]
    if (len(here) == 1 and here[0]["fstype"] == kind and here[0]["root"] == "/" and here[0]["source"] == mapping.get("path")
            and (kind == "btrfs" or here[0]["dev"] == "%s:%s" % (mapping.get("major"), mapping.get("minor")))):
        if kind == "btrfs":
            bind_btrfs(here[0], engine, "%s:%s" % (mapping["major"], mapping["minor"]), expected)
        return "present", here[0]
    return ("ambiguous", here[-1]) if here else ("absent", None)


def fs_candidate(record, engine):
    """The mount that an unconfirmed filesystem mount of record made: its
    own mount at its point. An empty point is absent only when no mount of
    the device is left in any mount namespace: the mount may have been
    moved away, or copied before it was unmounted."""
    fs, mapping = record["fs"], record.get("native") or {}
    entries = engine_mounts(engine)
    state, entry = own_fs_mount(entries, fs["point"], mapping, fs["fstype"], engine, fs["uuid"])
    if state != "absent":
        return state, entry
    dev = "%s:%s" % (mapping.get("major"), mapping.get("minor"))
    def matches(e):
        return e["dev"] == dev or (fs["fstype"] == "btrfs" and e["source"] == mapping["path"])
    found = [e for e in entries if matches(e)]
    if not found:
        for _, _, table in namespaces(ns(engine, "mnt")):
            found += [e for e in table if matches(e)]
    return ("elsewhere", found[-1]) if found else ("absent", None)


FS_ELSEWHERE = ("the record's point is empty, but a mount of its device exists elsewhere; "
                "it may be the record's mount moved or copied away")


def fs_mapping(record):
    """The state of the mapping that carries a kernel RBD record's
    filesystem. The mapping's whole identity, its kernel client ID
    included, guards every judgment of the mount: a mounted filesystem keeps
    its device mapped, so once the record's mapping is absent or replaced,
    its mount is gone, and a mount at the record's point with the same
    mount ID and device numbers is another one, which the kernel reused
    them for."""
    check_fs_record(record)
    return rbd_state(record)[0]


def fs_release(record, engine):
    """Releases the filesystem mount of a kernel RBD record."""
    fs = record["fs"]
    try:
        mapped = fs_mapping(record)
        if mapped != "present":
            return {"outcome": "released", "detail": "the record's mapping is %s, so its filesystem mount is gone; a mount at its point is not the record's and was left alone%s"
                    % (mapped, remove_point(engine, fs.get("point") or (fs.get("native") or {}).get("point", "")))}
        if FS_UUID[fs["fstype"]](device_path(record["native"])) != fs["uuid"]:
            return {"outcome": "ambiguous", "detail": "the filesystem type or UUID on the mapping changed"}
        if fs.get("phase") != "confirmed":
            state, entry = fs_candidate(record, engine)
            if state == "absent":
                return {"outcome": "released", "detail": "the unconfirmed filesystem mount does not exist" + remove_point(engine, fs["point"])}
            if state == "ambiguous":
                return {"outcome": "ambiguous", "detail": "a different mount sits at the record's mount point"}
            if state == "elsewhere":
                return {"outcome": "ambiguous", "detail": FS_ELSEWHERE}
            fs["native"], fs["phase"] = dict(entry, point=fs["point"], uuid=fs.get("uuid", "")), "confirmed"
            save(record)
        return mount_release(fs["native"], record, engine)
    except Unreadable as e:
        return {"outcome": "inaccessible", "detail": "the filesystem mount's state cannot be read: %s" % e}


def cmd_fsmount(rid, spec, lock_seconds):
    """Mounts the selected filesystem of the record's device at the record's
    mount point in the engine daemon's mount namespace. It never formats:
    a device without the expected superblock, or with another UUID than the one
    spec expects, is refused before the mount."""
    lock(lock_seconds, rid)
    record, current = present_mapping(rid)
    if "fs" in record:
        refuse("invalid", "the device already has a filesystem mount")
    kind = spec.get("fstype")
    if kind not in FS_UUID:
        refuse("invalid", "missing or unsupported filesystem type")
    with open(PROC + "/filesystems") as f:
        if not any(line.split() and line.split()[-1] == kind for line in f):
            refuse("unregistered", f"the engine kernel has no {kind} filesystem type registered; nothing was mounted, so nothing asked to load a module")
    uuid = FS_UUID[kind](device_path(current))
    if not uuid:
        refuse("invalid", f"the device has no {kind} superblock; nothing was mounted or formatted")
    if spec.get("uuid") and uuid != spec["uuid"]:
        refuse("invalid", "the device's filesystem UUID %s is not the expected %s; nothing was mounted" % (uuid, spec["uuid"]))
    engine = engine_pid()
    point = "%s/%s" % (MOUNTS, rid)
    record["fs"] = {"phase": "intent", "point": point, "uuid": uuid, "fstype": kind}
    save(record)
    options = b"nouuid" if kind == "xfs" and spec.get("clone") else None
    if kind == "btrfs":
        options = b"subvolid=5"
    flags = MS_RDONLY if current.get("read_only") else 0
    # The child keeps the engine lock: a mount that outlives this command still runs in the kernel.
    r, w = os.pipe()
    pid = os.fork()
    if pid == 0:
        os.close(r)
        detach_stdio()
        code = 0
        try:
            setns(engine, "mnt", CLONE_NEWNS)
            private_mounts()
            os.makedirs(point, mode=0o755, exist_ok=True)
            if libc().mount(current["path"].encode(), point.encode(), kind.encode(), flags, options) != 0:
                code = ctypes.get_errno()
        except OSError as e:
            code = e.errno or errno.EIO
        os.write(w, str(code).encode())
        os._exit(0)
    os.close(w)
    how, code = wait_child(pid, r, bound(record))
    try:
        state, entry = own_fs_mount(engine_mounts(engine), point, current, kind, engine, uuid)
    except Unreadable as e:
        emit(status="uncertain", how=how, errno=code,
             message="the outcome of the mount is not established (%s); the record is kept for recovery" % e)
    if how == "exited" and code == 0 and state == "present":
        native = dict(entry, point=point, uuid=uuid)
        record["fs"] = {"phase": "confirmed", "native": native, "fstype": kind, "uuid": uuid}
        save(record)
        if kind == "xfs" and ("nouuid" in entry["options"].split(",")) != bool(options):
            emit(status="uncertain", message="unexpected XFS UUID policy on the mounted device; the record is kept for recovery")
        owner = spec.get("owner")
        if owner:
            # The root directory of the mounted filesystem, through the
            # engine daemon's root.
            root = "%s/%d/root%s" % (PROC, engine, point)
            try:
                os.chown(root, int(owner["uid"]), int(owner["gid"]))
                os.chmod(root, int(owner["mode"]))
            except OSError as e:
                emit(status="ok", native=native, owner_error=os.strerror(e.errno or errno.EIO))
        emit(status="ok", native=native)
    if how == "exited" and state == "absent":
        del record["fs"]
        save(record)
        note = remove_point(engine, point)
        emit(status="failed", errno=code, message="the kernel refused the mount: %s%s" % (os.strerror(code or errno.EIO), note))
    emit(status="uncertain", how=how, errno=code, candidate=state,
         message="the outcome of the mount is not established; the record is kept for recovery")


def cmd_fsumount(rid, lock_seconds):
    """Unmounts the filesystem of the record's device and keeps the
    mapping."""
    lock(lock_seconds, rid)
    record = load(rid)
    if record and record.get("invalid"):
        emit(status="ok", outcome="inaccessible", detail="the owner record cannot be read")
    if record is None or "fs" not in record:
        emit(status="ok", outcome="released", detail="no filesystem mount")
    result = fs_release(record, engine_pid())
    if result["outcome"] == "released":
        del record["fs"]
        save(record)
    emit(status="ok", **result)


def fs_verdict(record, base, engine):
    """The verdict of a kernel RBD record by its filesystem mount, or None
    when the mount is gone and the mapping decides."""
    fs = record["fs"]
    if fs_mapping(record) != "present":
        return None
    if fs.get("phase") == "confirmed":
        state, _, held = mount_state(fs["native"], engine)
        if state == "present" and not held:
            return dict(base, outcome="orphaned", detail="the owner is gone and the filesystem on its mapping is mounted")
        if state == "covered":
            return dict(base, outcome="ambiguous", holders=held, detail="another mount covers the filesystem mount at its point")
        if state == "displaced":
            return dict(base, outcome="ambiguous", holders=held, detail="the filesystem mount was moved from its point")
        if state in ("present", "held"):
            return dict(base, outcome="retained", holders=held, detail="consumers still hold the filesystem mount")
        return None
    state, entry = fs_candidate(record, engine)
    if state == "present":
        return dict(base, outcome="orphaned", mount=dict(entry, point=fs["point"], uuid=fs.get("uuid", "")),
                    detail="the owner died before it confirmed its filesystem mount; the mount at its own point matches it")
    if state == "ambiguous":
        return dict(base, outcome="ambiguous", detail="a different mount sits at the record's mount point")
    if state == "elsewhere":
        return dict(base, outcome="ambiguous", detail=FS_ELSEWHERE)
    return None
