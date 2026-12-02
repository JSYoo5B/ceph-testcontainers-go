"""Build-input checks for the explicit Desktop dm-delay preparation recipe."""

from pathlib import Path
import subprocess
import sys


def check_headers(headers, source):
    """Compare source headers; generated headers come from reproducing the config."""
    matched = 0
    for header in sorted(headers.rglob("*.h")):
        relative = header.relative_to(headers)
        if "generated" in relative.parts:
            continue
        original = source / relative
        if not original.is_file() or header.read_bytes() != original.read_bytes():
            raise ValueError("source header mismatch: " + str(relative))
        matched += 1
    if not matched:
        raise ValueError("no source headers were checked")
    return matched


def check_versions(symvers, imports):
    """Cross-check shipped-module imports that are exports of the built kernel."""
    kernel = {}
    for line in symvers.splitlines():
        fields = line.split()
        if len(fields) >= 3 and fields[2] == "vmlinux":
            kernel[fields[1]] = int(fields[0], 16)
    checked = []
    external = []
    for line in imports.splitlines():
        crc, name = line.split()
        if name not in kernel:
            external.append(name)
        elif kernel[name] != int(crc, 16):
            raise ValueError("kernel symbol version mismatch: " + name)
        else:
            checked.append(name)
    if "module_layout" not in checked:
        raise ValueError("module_layout was not cross-checked")
    return checked, external


def main():
    if sys.argv[1] == "headers":
        count = check_headers(Path("/work/headers"), Path("/work/linux"))
        print("Matching non-generated source headers:", count)
    elif sys.argv[1] == "versions":
        imports = subprocess.check_output(
            ["modprobe", "--show-modversions", "/work/inputs/grpcfuse.ko"], text=True)
        checked, external = check_versions(Path("/work/linux/Module.symvers").read_text(), imports)
        print("Matching shipped-module kernel imports:", len(checked), ", ".join(checked))
        print("Imports outside the kernel table:", ", ".join(external))
    else:
        raise ValueError("expected headers or versions")


if __name__ == "__main__":
    main()
