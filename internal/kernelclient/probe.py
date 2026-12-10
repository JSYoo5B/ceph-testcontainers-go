# Observes the prerequisites of one kernel client from a helper container.
# argv: the client (rbd or cephfs) and the root that the paths below are read
# under ("/" in a helper). It only stats and reads files: it never writes to
# sysfs, opens a device, maps, mounts or makes the kernel load a module, and
# it does not read the existing RBD mappings. Prints one JSON object.
import json
import os
import sys

OBSERVED, UNAVAILABLE, UNKNOWN, NOT_RUN = "observed", "unavailable", "unknown", "not-run"

client, root = sys.argv[1], sys.argv[2]


def at(path):
    return os.path.join(root, path.lstrip("/"))


def gate(key, state, cause=""):
    return {"key": key, "state": state, "cause": cause}


def present(path):
    # True or False, or None when the entry cannot be examined: an entry
    # that cannot be read proves neither presence nor absence.
    try:
        os.stat(at(path))
        return True
    except FileNotFoundError:
        return False
    except OSError:
        return None


def read(path):
    try:
        with open(at(path)) as f:
            return f.read()
    except OSError:
        return None


def privileges():
    # The kernel admits an RBD mapping and a ceph mount only to
    # CAP_SYS_ADMIN in the initial user namespace.
    status = read("/proc/self/status")
    effective = [line.split()[1] for line in (status or "").splitlines() if line.startswith("CapEff:") and len(line.split()) > 1]
    try:
        caps = int(effective[0], 16)
    except (IndexError, ValueError):
        return gate("privileges", UNKNOWN, "unreadable")
    if not caps >> 21 & 1:
        return gate("privileges", UNAVAILABLE, "no-sys-admin")
    if present("/proc/self/uid_map") is False:
        # A kernel without user namespaces has only the initial one.
        return gate("privileges", OBSERVED)
    uid_map = read("/proc/self/uid_map")
    if uid_map is None:
        return gate("privileges", UNKNOWN, "unreadable")
    if [line.split() for line in uid_map.splitlines() if line.strip()] != [["0", "0", "4294967295"]]:
        return gate("privileges", UNAVAILABLE, "user-namespace")
    return gate("privileges", OBSERVED)


def rbd_control():
    # The control file that rbd device map writes: add_single_major when the
    # driver has it, add otherwise. Its access is checked, never used.
    for name in ("add_single_major", "add"):
        path = "/sys/bus/rbd/" + name
        found = present(path)
        if found is None:
            return gate("rbd.control", UNKNOWN, "unreadable")
        if found:
            if os.access(at(path), os.W_OK):
                return gate("rbd.control", OBSERVED)
            return gate("rbd.control", UNAVAILABLE, "read-only")
    return gate("rbd.control", UNKNOWN, "unreadable")


def rbd_devices():
    # Without udev, the /dev/rbdN node of a new mapping appears only in a
    # devtmpfs, which the kernel populates itself.
    info = read("/proc/self/mountinfo")
    if info is None:
        return gate("rbd.devices", UNKNOWN, "unreadable")
    fstype = None
    for line in info.splitlines():
        left, separator, right = line.partition(" - ")
        fields = left.split()
        if separator and len(fields) > 4 and fields[4] == "/dev" and right.split():
            fstype = right.split()[0]
    if fstype is None:
        return gate("rbd.devices", UNKNOWN, "unreadable")
    if fstype != "devtmpfs":
        return gate("rbd.devices", UNAVAILABLE, "not-devtmpfs")
    return gate("rbd.devices", OBSERVED)


def rbd():
    # A registered driver, module or built-in, has its bus in sysfs.
    if present("/sys/bus") is not True:
        bus = gate("rbd.bus", UNKNOWN, "unreadable")
    else:
        registered = present("/sys/bus/rbd")
        if registered is None:
            bus = gate("rbd.bus", UNKNOWN, "unreadable")
        elif not registered:
            bus = gate("rbd.bus", UNAVAILABLE, "absent")
        else:
            bus = gate("rbd.bus", OBSERVED)
    control = rbd_control() if bus["state"] == OBSERVED else gate("rbd.control", NOT_RUN)
    return [bus, control, rbd_devices(), privileges()]


def cephfs():
    # A registered filesystem type, module or built-in, is listed in
    # /proc/filesystems.
    text = read("/proc/filesystems")
    types = [line.split()[-1] for line in (text or "").splitlines() if line.strip()]
    if not types:
        filesystem = gate("cephfs.filesystem", UNKNOWN, "unreadable")
    elif "ceph" in types:
        filesystem = gate("cephfs.filesystem", OBSERVED)
    else:
        filesystem = gate("cephfs.filesystem", UNAVAILABLE, "absent")
    return [filesystem, privileges()]


probes = {"rbd": rbd, "cephfs": cephfs}
if client not in probes:
    sys.exit(2)
print(json.dumps({"client": client, "gates": probes[client]()}), flush=True)
