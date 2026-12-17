import contextlib
import os
import pathlib


class Refusal(Exception):
    pass


def identity(pid, container):
    raw = pathlib.Path(f"/proc/{pid}/stat").read_text()
    start = raw[raw.rindex(")") + 2:].split()[19]
    membership = pathlib.Path(f"/proc/{pid}/cgroup").read_text().strip()
    if not membership.startswith("0::/") or "\n" in membership:
        raise Refusal("the target has no unified cgroup")
    path = membership[3:]
    if pathlib.PurePosixPath(path).name not in (container, "docker-" + container + ".scope"):
        raise Refusal("the target is not in its own Docker cgroup")
    return {"pid": pid, "start": start, "path": path}


@contextlib.contextmanager
def guarded(request):
    ident = identity(request["pid"], request["container"])
    directory = "/sys/fs/cgroup" + ident["path"]
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        ident["inode"] = os.fstat(fd).st_ino
        expected = request.get("identity")
        if expected and ident != expected:
            raise ValueError("the target cgroup generation changed")
        yield ident, directory, fd
    finally:
        os.close(fd)
