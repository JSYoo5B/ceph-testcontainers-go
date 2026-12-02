#!/bin/sh
# Run in a privileged, host-PID helper. No engine file is changed.
set -eu
case "$(uname -m):$(uname -r)" in
    aarch64:7.0.14-linuxkit) ;;
    *) echo 'unqualified kernel or architecture' >&2; exit 1;;
esac
fingerprint() {
    uname -m
    uname -r
    cat /proc/version
    zcat /proc/config.gz > /tmp/dm-delay-config
    config_hash=$(sha256sum /tmp/dm-delay-config)
    btf_hash=$(sha256sum /sys/kernel/btf/vmlinux)
    printf '%s\n' "${config_hash%% *}" "${btf_hash%% *}"
    nsenter -t 1 -m -- sh -ec '
        cd /src
        sha256sum kernel-url kernel-version kheaders.tar.xz
        for file in patches/*.patch; do sha256sum "$file"; done
    '
}
case "${1:-fingerprint}" in
    fingerprint) fingerprint;;
    export)
        # /work must be a caller-owned volume without an existing inputs directory.
        mkdir /work/inputs
        fingerprint > /work/inputs/fingerprint
        cp -a /proc/1/root/src /work/inputs/src
        zcat /proc/config.gz > /work/inputs/config
        cp /sys/kernel/btf/vmlinux /work/inputs/runtime.btf
        cp /proc/1/root/lib/modules/grpcfuse.ko /work/inputs/grpcfuse.ko
        cat /proc/version > /work/inputs/version
        uname -r > /work/inputs/release
        cat /proc/sys/kernel/random/boot_id > /work/inputs/boot
        fingerprint > /work/inputs/fingerprint.after
        cmp /work/inputs/fingerprint /work/inputs/fingerprint.after
        ;;
    *) echo 'expected fingerprint or export' >&2; exit 2;;
esac
