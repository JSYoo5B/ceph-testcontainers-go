#!/bin/sh
# Explicit engine-wide setup. Requires an exclusively reserved, restartable VM.
set -eu
test "${1:-}" = --confirm-engine-kernel || {
    echo 'pass --confirm-engine-kernel; a VM restart is needed to unload dm_delay' >&2
    exit 2
}
cd /work/result
sha256sum -c module.sha256
sh /work/scripts/dm_delay_inputs.sh fingerprint > /work/current-fingerprint
cmp fingerprint /work/current-fingerprint
test "$(cat /proc/sys/kernel/modules_disabled)" = 0
boot=$(cat /proc/sys/kernel/random/boot_id)
if test -d /sys/module/dm_delay; then
    echo 'dm_delay already resident; this invocation does not claim ownership'
    exit 0
fi
# Persist intent before the syscall so a lost reply cannot erase the cleanup
# obligation. The module has no separate module dependencies.
printf 'boot=%s\nmodule=dm_delay\nbaseline=absent\nphase=load-intent\n' "$boot" > /work/load-state
sync
status=0
insmod ./dm-delay.ko || status=$?
if test -d /sys/module/dm_delay; then
    printf 'phase=resident\n' >> /work/load-state
    echo 'dm_delay resident; remove owned devices before restarting the VM'
else
    printf 'phase=absent-after-attempt\n' >> /work/load-state
    echo 'dm_delay is absent after the load attempt' >&2
    test "$status" -ne 0 || status=1
fi
exit "$status"
