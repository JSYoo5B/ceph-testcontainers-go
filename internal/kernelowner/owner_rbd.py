# Kernel RBD.

def mappings():
    """The mappings on the RBD bus. A device that disappears while it is read
    was unmapped meanwhile; any other read failure is unreadable evidence."""
    devices = BUS + "/devices"
    try:
        names = os.listdir(devices)
    except FileNotFoundError:
        return []
    except OSError as e:
        raise Unreadable("cannot list %s: %s" % (devices, e.strerror or e)) from e
    out = []
    for device in sorted(names, key=lambda d: int(d) if d.isdigit() else -1):
        try:
            m = {"id": device}
            for name in ATTRS:
                m[name] = strict_read(os.path.join(devices, device, name))
            for name in ("size", "major", "minor"):
                m[name] = int(m[name]) if m[name].isdigit() else -1
            m["read_only"] = strict_read("%s/block/rbd%s/ro" % (SYS, device)) == "1"
        except Unreadable:
            if not os.path.lexists(os.path.join(devices, device)):
                continue
            raise
        m["path"] = "/dev/rbd" + device
        out.append(m)
    return out


def same_mapping(a, b):
    return all(a.get(k) == b.get(k) for k in ("id", "cluster_fsid", "pool", "pool_ns", "name", "image_id", "current_snap", "client_id", "major", "minor"))


def matches_spec(m, spec):
    return (m["cluster_fsid"] == spec["fsid"] and m["pool"] == spec["pool"] and m["pool_ns"] == spec.get("namespace", "")
            and m["name"] == spec["image"] and m["current_snap"] == (spec.get("snapshot") or "-"))


def rbd_state(record):
    """present, absent or replaced, and the current mapping of the record."""
    native = record.get("native") or {}
    for m in mappings():
        if m["id"] == native.get("id"):
            return ("present" if same_mapping(m, native) else "replaced"), m
    return "absent", None


def rbd_candidates(record, items):
    """Mappings of an unconfirmed record: on the bus now, matching its spec,
    new since its intent and claimed by no other record. A stored mapping
    excludes a current one only when the current one has its whole recorded
    identity: device IDs are reused after an unmap, and client IDs are
    allocated per cluster, so neither alone names a mapping."""
    before = record.get("before") or []
    claimed = [r["native"] for r in items
               if r.get("kind") == "krbd" and r.get("phase") == "confirmed" and r.get("native") and r.get("id") != record.get("id")
               and r.get("boot") == record.get("boot")]
    return [m for m in mappings() if matches_spec(m, record["spec"])
            and not any(same_mapping(m, b) for b in before) and not any(same_mapping(m, n) for n in claimed)]


def child(argv, lockfd, seconds):
    """Runs argv holding the engine lock; returns (outcome, code, stdout, stderr)."""
    p = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE, pass_fds=(lockfd,))
    try:
        out, err = p.communicate(timeout=seconds)
        return "exited", p.returncode, out.decode(errors="replace"), err.decode(errors="replace")[-600:]
    except subprocess.TimeoutExpired:
        p.kill()
        try:
            p.wait(10)
        except subprocess.TimeoutExpired:
            return "pending", None, "", ""
        return "timeout", None, "", ""


def client_key(user):
    """Returns the Cephx key of the client keyring, or None when it has none."""
    with open("/etc/ceph/ceph.client.%s.keyring" % user) as keyring:
        key = re.search(r"key\s*=\s*(\S+)", keyring.read())
    return key.group(1) if key else None


def cephx_key_type(secret):
    """Returns the key type a Cephx key stores in its first two bytes."""
    return int.from_bytes(base64.b64decode(secret)[:2], "little")


REMOVE = "import os, sys\ntry:\n    fd = os.open(sys.argv[1], os.O_WRONLY)\n    os.write(fd, sys.argv[2].encode())\nexcept OSError as e:\n    sys.exit(e.errno)\n"


def unmap_device(device, lockfd, seconds):
    target = BUS + "/remove_single_major"
    if not os.path.exists(target):
        target = BUS + "/remove"
    return child([sys.executable, "-I", "-c", REMOVE, target, device], lockfd, seconds)


def bound(record):
    """How long a release of record may take: the kernel client gives up on
    an unreachable cluster after the record's timeout, once for each request
    that the release waits for."""
    return 6 * max(1, int(record.get("timeout", 120))) + 30


def rbd_release(record, lockfd):
    try:
        return rbd_release_readable(record, lockfd)
    except Unreadable as e:
        return {"outcome": "inaccessible", "detail": "the mapping's state cannot be read: %s" % e}


def rbd_release_readable(record, lockfd):
    state, current = rbd_state(record)
    if state != "present":
        return {"outcome": "released", "detail": "the mapping is absent" if state == "absent" else "the device number now maps another image; it was left alone"}
    how, code, _, _ = unmap_device(record["native"]["id"], lockfd, bound(record))
    if how == "pending":
        # The device may already be gone from the bus while the kernel is
        # still releasing it.
        return {"outcome": "pending", "detail": "the unmap did not end after it was killed; it may still run in the kernel"}
    after, _ = rbd_state(record)
    if after != "present":
        return {"outcome": "released", "detail": "unmapped" if how == "exited" and code == 0 else "absent after an interrupted unmap"}
    if how == "timeout":
        return {"outcome": "retained", "detail": "the unmap timed out and the mapping is still present"}
    if code == errno.EBUSY:
        return {"outcome": "retained", "detail": "the device is open (busy); release its consumers first"}
    return {"outcome": "retained", "detail": "the unmap failed: %s" % os.strerror(code)}


def cmd_map(rid, spec, lock_seconds, seconds):
    lockfd = lock(lock_seconds, rid)
    conflicts = [r for r in classify(records(), engine=None) if r["outcome"] in UNRESOLVED and r["id"] != rid]
    if conflicts:
        refuse("conflict", "unresolved kernel client resources of an earlier owner; recover them first", resources=conflicts)
    if not os.path.isdir(BUS):
        refuse("unregistered", "the engine kernel has no rbd driver registered; nothing was mapped, so nothing asked to load a module")
    if load(rid) is not None:
        refuse("invalid", "the record already exists")
    if not owner_live(rid):
        refuse("invalid", "the helper does not hold the lease of this record")
    with open("/etc/ceph/ceph.conf") as conf:
        fsid = re.search(r"^\s*fsid\s*=\s*(\S+)", conf.read(), re.M)
    if not fsid or fsid.group(1) != spec["fsid"]:
        refuse("invalid", "the client identity belongs to another cluster")
    engine = engine_pid()
    before = mappings()
    record = {"version": VERSION, "id": rid, "kind": "krbd", "boot": boot_id(), "phase": "intent", "created": now(), "timeout": int(seconds),
              "spec": spec, "before": before}
    save(record)
    if not spec.get("helper_network"):
        setns(engine, "net", CLONE_NEWNET)
    image = spec["pool"] + "/" + (spec["namespace"] + "/" if spec.get("namespace") else "") + spec["image"]
    if spec.get("snapshot"):
        image += "@" + spec["snapshot"]
    options = "noudev,noshare,ms_mode=prefer-crc,mount_timeout=%d,osd_request_timeout=%d" % (max(1, int(seconds)), max(1, int(seconds)))
    if spec.get("exclusive"):
        options += ",exclusive"
    argv = ["rbd", "device", "map", "--id", spec["user"], "-o", options]
    if spec.get("read_only"):
        argv.append("--read-only")
    how, code, _, err = child(argv + [image], lockfd, seconds)
    try:
        found = rbd_candidates(record, records())
    except Unreadable as e:
        emit(status="uncertain", how=how, code=code, error=err, candidates=[],
             message="the outcome of rbd device map is not established (%s); the record is kept for recovery" % e)
    if how != "exited" or code != 0 or len(found) != 1:
        if not found and how == "exited":
            retire(record)
            try:
                secret = client_key(spec["user"])
                key_type = cephx_key_type(secret) if secret else None
            except (OSError, ValueError):
                key_type = None
            emit(status="failed", code=code, error=err, key_type=key_type, message="rbd device map created no mapping")
        record["candidates"] = found
        save(record)
        emit(status="uncertain", how=how, code=code, error=err, candidates=found,
             message="the outcome of rbd device map is not established; the record is kept for recovery")
    record["native"], record["phase"] = found[0], "confirmed"
    save(record)
    emit(status="ok", native=found[0])


def cmd_unmap(rid, lock_seconds):
    lockfd = lock(lock_seconds, rid)
    try:
        unmap_record(rid, lockfd)
    except Unreadable as e:
        emit(status="ok", outcome="inaccessible", detail="the mapping's state cannot be read: %s" % e)


def unmap_record(rid, lockfd):
    record = load(rid)
    if record is None:
        emit(status="ok", outcome="released", detail="no record")
    if record.get("invalid"):
        emit(status="ok", outcome="inaccessible", detail="the owner record cannot be read")
    if "fs" in record:
        # The filesystem goes first: its mount holds the device open.
        result = fs_release(record, engine_pid())
        if result["outcome"] != "released":
            emit(status="ok", **dict(result, detail="the filesystem mount on the device: " + result["detail"]))
        del record["fs"]
        save(record)
    if record.get("phase") != "confirmed":
        found = rbd_candidates(record, records())
        if found:
            emit(status="ok", outcome="ambiguous", detail="the mapping was never confirmed and a matching mapping exists", candidates=found)
        retire(record)
        emit(status="ok", outcome="released", detail="the unconfirmed mapping does not exist")
    result = rbd_release(record, lockfd)
    if result["outcome"] == "released":
        retire(record)
    emit(status="ok", **result)
