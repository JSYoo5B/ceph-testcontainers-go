"""One guarded operation on an owned container's cgroup v2 io.max."""
import json
import os
import pathlib
import sys

KEYS = ("rbps", "wbps", "riops", "wiops")


def values(text, device):
    result = dict.fromkeys(KEYS, "max")
    seen = False
    for line in text.splitlines():
        fields = line.split()
        if not fields or fields[0] != device:
            continue
        if seen:
            raise ValueError("duplicate io.max device")
        seen = True
        keys = set()
        for field in fields[1:]:
            key, value = field.split("=", 1)
            if key not in KEYS or key in keys or (value != "max" and (not value.isdigit() or int(value) <= 0)):
                raise ValueError("invalid io.max field")
            keys.add(key)
            result[key] = value
        if keys != set(KEYS):
            raise ValueError("incomplete io.max device")
    return result


def restore_allowed(current, baseline, applied):
    return all(current[k] in (baseline[k], applied[k]) for k in applied)


def device_number(request):
    device = request["device"]
    if device.startswith("0:"):
        upper = request.get("upper", "")
        if not upper:
            raise Refusal("the store has no resolvable block backing device")
        if not upper.startswith("/") or ".." in pathlib.PurePosixPath(upper).parts:
            raise ValueError("invalid overlay upper directory")
        st = os.stat("/proc/1/root" + upper)
        device = f"{os.major(st.st_dev)}:{os.minor(st.st_dev)}"
    node = pathlib.Path("/sys/dev/block") / device
    if not node.exists():
        raise Refusal("the store device is absent from the engine block devices")
    node = node.resolve()
    if (node / "partition").exists():
        device = (node.parent / "dev").read_text().strip()
    return device


def operate(request):
    with guarded(request) as (ident, directory, fd):
        if not os.path.exists(directory + "/io.max"):
            raise Refusal("the target has no io.max controller")
        device = request.get("resolved") or device_number(request)

        def read(name):
            with os.fdopen(os.open(name, os.O_RDONLY, dir_fd=fd)) as source:
                return source.read(65536)

        def guard():
            if identity(request["pid"], request["container"]) != {k: ident[k] for k in ("pid", "start", "path")}:
                raise ValueError("the target process generation changed")
            if os.stat(directory).st_ino != ident["inode"]:
                raise ValueError("the target cgroup was replaced")

        current = values(read("io.max"), device)
        change = request.get("change", {})
        if change:
            baseline = request["baseline"]
            applied = request["applied"]
            if request.get("restore"):
                allowed = restore_allowed(current, baseline, applied)
            else:
                allowed = all(current[k] == baseline[k] for k in change)
            if not allowed:
                return dict(refused="io.max changed outside the lease")
            guard()
            command = device + " " + " ".join(k + "=" + change[k] for k in KEYS if k in change)
            out = os.open("io.max", os.O_WRONLY, dir_fd=fd)
            try:
                os.write(out, command.encode())
            finally:
                os.close(out)
            current = values(read("io.max"), device)
            if any(current[k] != change[k] for k in change):
                raise ValueError("io.max did not retain the requested settings")
        guard()
        return {"identity": ident, "device": device, "limits": current,
                "stat": read("io.stat"), "pressure": read("io.pressure")}


def main():
    try:
        result = operate(json.loads(sys.argv[1]))
    except Refusal as exc:
        result = {"unavailable": str(exc)}
    except PermissionError as exc:
        result = {"unavailable": "the engine denies access to the target cgroup", "error": str(exc)}
    except OSError as exc:
        result = {"error": str(exc), "errno": exc.errno}
    except (ValueError, KeyError) as exc:
        result = {"error": str(exc)}
    print(json.dumps(result))


if __name__ == "__main__":
    main()
