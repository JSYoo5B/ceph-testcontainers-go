"""Resolve a store in the target mount namespace, without writing to it."""
import json
import os
import re
import stat
import sys


def unescape(value):
    return re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), value)


path = os.path.realpath(sys.argv[1])
st = os.stat(path)
device = st.st_rdev if stat.S_ISBLK(st.st_mode) else st.st_dev
result = {"device": f"{os.major(device)}:{os.minor(device)}", "upper": ""}
if os.major(device) == 0:
    mounts = []
    with open("/proc/self/mountinfo") as source:
        for line in source:
            fields = line.split()
            mount = unescape(fields[4])
            if path == mount or path.startswith(mount.rstrip("/") + "/"):
                mounts.append((len(mount), fields))
    fields = max(mounts)[1]
    separator = fields.index("-")
    filesystem = fields[separator + 1]
    if filesystem == "overlay":
        for option in fields[separator + 3].split(","):
            if option.startswith("upperdir="):
                result["upper"] = unescape(option[len("upperdir="):])
    result["filesystem"] = filesystem
print(json.dumps(result))
