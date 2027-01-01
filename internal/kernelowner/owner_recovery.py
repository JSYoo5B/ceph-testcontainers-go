# Inspection and recovery.

def classify(items, engine):
    """The non-destructive verdict of every record. A record whose evidence
    cannot be read is inaccessible."""
    out, unreadable = [], ""
    try:
        boot = boot_id()
    except Unreadable as e:
        boot, unreadable = None, str(e)
    for record in items:
        try:
            out.append(verdict(record, boot, engine, unreadable, items))
        except Unreadable as e:
            out.append(dict(base_of(record), outcome="inaccessible", detail="its state cannot be read: %s" % e))
    return out


def base_of(record):
    return {"id": record.get("id", ""), "kind": record.get("kind", ""), "phase": record.get("phase", ""), "boot": record.get("boot", ""),
            "spec": record.get("spec", {}), "native": record.get("native", {}), "created": record.get("created", ""),
            "mount_phase": (record.get("fs") or {}).get("phase", ""),
            "mount": (record.get("fs") or {}).get("native", {})}


def verdict(record, boot, engine, unreadable, items):
    rid = record.get("id", "")
    base = base_of(record)
    if record.get("invalid"):
        return dict(base, outcome="inaccessible", detail="the record cannot be read")
    if "fs" in record:
        check_fs_record(record)
    if owner_live(rid):
        return dict(base, outcome="owned", detail="the owner's helper holds its lease")
    if boot is None:
        return dict(base, outcome="inaccessible", detail="the engine kernel's boot cannot be read: %s" % unreadable)
    if record.get("boot") != boot:
        return dict(base, outcome="stale", detail="the record belongs to an earlier boot of the engine kernel")
    if record.get("kind") == "krbd":
        if "fs" in record:
            judged = fs_verdict(record, base, engine if engine is not None else engine_pid())
            if judged is not None:
                return judged
        if record.get("phase") == "confirmed":
            state, current = rbd_state(record)
            if state == "present":
                return dict(base, outcome="orphaned", detail="the owner is gone and the mapping is present")
            return dict(base, outcome="released", detail="the mapping is absent" if state == "absent" else "the device number now maps another image")
        found = rbd_candidates(record, items)
        if found:
            return dict(base, outcome="ambiguous", candidates=found,
                        detail="the owner died before it confirmed its mapping; a matching mapping exists whose owner cannot be established")
        return dict(base, outcome="released", detail="the unconfirmed mapping does not exist")
    if record.get("kind") == "cephfs":
        if engine is None:
            engine = engine_pid()
        if record.get("phase") == "confirmed":
            state, _, held = mount_state(record.get("native") or {}, engine)
            if state == "present" and not held:
                return dict(base, outcome="orphaned", detail="the owner is gone and the mount is present")
            if state == "covered":
                return dict(base, outcome="ambiguous", holders=held, detail="another mount covers the mount at its point")
            if state == "displaced":
                return dict(base, outcome="ambiguous", holders=held, detail="the mount was moved from its point")
            if state in ("present", "held"):
                return dict(base, outcome="retained", holders=held, detail="consumers still hold the mount")
            return dict(base, outcome="released", detail="no mount of its superblock is left")
        state, entry = cephfs_candidate(record, engine, items)
        if state == "present":
            return dict(base, outcome="orphaned", native=dict(entry, point=record["point"], hostname=record["spec"].get("hostname", "")),
                        detail="the owner died before it confirmed its mount; the mount at its own point matches it")
        if state == "ambiguous":
            return dict(base, outcome="ambiguous", detail="a different mount sits at the record's point")
        if state == "elsewhere":
            return dict(base, outcome="ambiguous", candidates=[entry], detail=ELSEWHERE)
        return dict(base, outcome="released", detail="the unconfirmed mount does not exist")
    return dict(base, outcome="inaccessible", detail="unknown record kind")


def cmd_observe(rid, lock_seconds):
    """Reads the mapping or mount of a record again, without judging it."""
    lock(lock_seconds, rid)
    record = load(rid)
    if record is None:
        emit(status="ok", state="absent")
    if record.get("invalid"):
        # An unreadable record says nothing about the kernel: its mapping
        # or mount may still exist.
        refuse("environment", "the owner record cannot be read")
    if record.get("kind") == "krbd":
        state, current = rbd_state(record)
        mounted = None
        if "fs" in record:
            check_fs_record(record)
        if (record.get("fs") or {}).get("phase") == "confirmed":
            if state == "present":
                fstate, entry, held = mount_state(record["fs"]["native"], engine_pid())
                mounted = {"state": fstate, "current": entry, "holders": held}
            else:
                mounted = {"state": state, "current": None, "holders": []}
        emit(status="ok", state=state, current=current, fs=mounted, record=record)
    state, entry, held = mount_state(record.get("native") or {}, engine_pid())
    emit(status="ok", state=state, current=entry, holders=held, record=record)


def cmd_inspect(lock_seconds):
    lock(lock_seconds)
    emit(status="ok", boot=boot_or_empty(), resources=classify(records(), engine=None))


def cmd_recover(lock_seconds):
    lockfd = lock(lock_seconds)
    items = {r["id"]: r for r in records()}
    verdicts = classify(list(items.values()), engine=None)
    engine = None
    out = []
    # Mounts first, then mappings: a filesystem on a mapped device must be
    # unmounted before the device goes.
    for verdict in sorted(verdicts, key=lambda v: 0 if v["kind"] == "cephfs" else 1):
        record = items.get(verdict["id"])
        if verdict["outcome"] in ("released", "stale"):
            retire(record)
            if verdict["outcome"] == "released" and record.get("kind") == "cephfs":
                # An unconfirmed mount that never happened leaves its empty
                # point behind.
                if engine is None:
                    engine = engine_pid()
                verdict = dict(verdict, detail=verdict["detail"] + remove_point(engine, record.get("point") or "%s/%s" % (MOUNTS, record["id"])))
            out.append(dict(verdict, action="retired"))
            continue
        if verdict["outcome"] != "orphaned":
            out.append(dict(verdict, action="none"))
            continue
        if record["kind"] == "cephfs":
            if engine is None:
                engine = engine_pid()
            if record.get("phase") != "confirmed":
                record["native"], record["phase"] = verdict["native"], "confirmed"
                save(record)
            result = cephfs_release(record, engine)
        else:
            if "fs" in record:
                # The filesystem first: its mount holds the device open.
                if engine is None:
                    engine = engine_pid()
                result = fs_release(record, engine)
                if result["outcome"] != "released":
                    out.append(dict(verdict, action="release", **result))
                    continue
                del record["fs"]
                save(record)
            result = rbd_release(record, lockfd)
        if result["outcome"] == "released":
            retire(record)
        out.append(dict(verdict, action="release", **result))
    prune_leases()
    emit(status="ok", boot=boot_or_empty(), resources=out)


def main(argv):
    command, args = argv[0], argv[1:]
    if command == "lease":
        lease(check_id(args[0]))
    if command == "idle":
        idle()
    if command == "leased":
        emit(status="ok", live=owner_live(check_id(args[0])))
    if command == "map":
        cmd_map(check_id(args[0]), json.loads(args[1]), float(args[2]), float(args[3]))
    if command == "unmap":
        cmd_unmap(check_id(args[0]), float(args[1]))
    if command == "mount":
        cmd_mount(check_id(args[0]), json.loads(args[1]), float(args[2]), float(args[3]))
    if command == "umount":
        cmd_umount(check_id(args[0]), float(args[1]))
    if command == "blank":
        cmd_blank(check_id(args[0]), int(args[1]), float(args[2]))
    if command == "fsmount":
        cmd_fsmount(check_id(args[0]), json.loads(args[1]), float(args[2]))
    if command == "fsumount":
        cmd_fsumount(check_id(args[0]), float(args[1]))
    if command == "annotate":
        cmd_annotate(check_id(args[0]), json.loads(args[1]), float(args[2]))
    if command == "observe":
        cmd_observe(check_id(args[0]), float(args[1]))
    if command == "inspect":
        cmd_inspect(float(args[0]))
    if command == "recover":
        cmd_recover(float(args[0]))
    refuse("invalid", "unknown command")


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except Unreadable as e:
        refuse("environment", "kernel client state cannot be read: %s" % e)
