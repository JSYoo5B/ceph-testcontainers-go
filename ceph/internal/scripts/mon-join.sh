#!/bin/sh
set -eu
id=${CEPH_MON_ID}
# BEGIN mon-store-mode (identical in mon.sh and mon-join.sh)
# require_store implements CEPH_MON_STORE_MODE=require for the data directory
# $1: an existing store must be reused, and a missing or non-store directory is
# a hard failure instead of the mkfs below. It runs before any write. Unset
# runs mkfs when store.db is absent; any other value, also an empty one, is
# refused so that a misspelled mode cannot fall back to formatting a store.
# The shape checks mirror what ceph-mon itself needs: store.db is the RocksDB
# directory, kv_backend (absent in stores of old monitors, which are read as
# RocksDB) names rocksdb, and keyring (recreated by ceph-mon from the store
# when absent) is a plain file. They detect foreign content, not a damaged
# store; ceph-mon still opens and validates the store.
require_store() {
    [ "${CEPH_MON_STORE_MODE+set}" = set ] || return 0
    if [ "$CEPH_MON_STORE_MODE" != require ]; then
        echo "tc-ceph: environment: unsupported CEPH_MON_STORE_MODE; only require is defined" >&2
        exit 2
    fi
    store_dir=$1
    store_refuse() {
        echo "tc-ceph: store: $store_dir $1; require mode never formats a new store" >&2
        exit 3
    }
    if [ -L "$store_dir" ] || [ ! -d "$store_dir" ]; then
        store_refuse "is not a directory"
    fi
    if [ -L "$store_dir/store.db" ] || [ ! -d "$store_dir/store.db" ]; then
        store_refuse "has no store.db directory"
    fi
    if [ -z "$(ls -A "$store_dir/store.db" 2>/dev/null)" ]; then
        store_refuse "has an empty store.db directory"
    fi
    if [ -e "$store_dir/kv_backend" ] || [ -L "$store_dir/kv_backend" ]; then
        if [ -L "$store_dir/kv_backend" ] || [ ! -f "$store_dir/kv_backend" ] || [ "$(cat "$store_dir/kv_backend")" != rocksdb ]; then
            store_refuse "has a kv_backend that is not a plain rocksdb marker"
        fi
    fi
    if [ -e "$store_dir/keyring" ] || [ -L "$store_dir/keyring" ]; then
        if [ -L "$store_dir/keyring" ] || [ ! -f "$store_dir/keyring" ]; then
            store_refuse "has a keyring that is not a plain file"
        fi
    fi
}
# END mon-store-mode
require_store "/var/lib/ceph/mon/ceph-$id"
# BEGIN mon-address (identical in mon.sh and mon-join.sh)
# messenger_address prints this container's address of the address family,
# $1 or CEPH_ADDRESS_FAMILY: IPv4, global IPv6, or IPv4 as an IPv4-mapped
# IPv6 address in the hexadecimal form that Ceph parses.
messenger_address() {
    family=${1:-${CEPH_ADDRESS_FAMILY:-ipv4}}
    for address in $(hostname -i); do
        case "$family:$address" in
        ipv6:fe80:* | ipv6:FE80:*) ;;
        ipv6:*:*)
            echo "$address"
            return
            ;;
        ipv4-mapped:*:* | ipv4:*:*) ;;
        ipv4-mapped:*)
            old_ifs=$IFS
            IFS=.
            # shellcheck disable=SC2086 # split at the dots
            set -- $address
            IFS=$old_ifs
            printf '::ffff:%x:%x\n' $(($1 * 256 + $2)) $(($3 * 256 + $4))
            return
            ;;
        ipv4:*)
            echo "$address"
            return
            ;;
        esac
    done
    echo "tc-ceph: environment: this container has no $family address" >&2
    exit 2
}
mon_v2=${CEPH_MON_PORT_V2:-3300}
mon_v1=${CEPH_MON_PORT_V1:-6789}
msgr2_only=false
if [ "${CEPH_MSGR2_ONLY:-false}" = true ] || [ "${CEPH_MSGR2_SECURE_ONLY:-false}" = true ]; then
    msgr2_only=true
fi
# mon_entries prints the address vector entries of host $1: v2, and v1
# unless the Messenger mode has no v1 listener.
mon_entries() {
    if [ "$msgr2_only" = true ]; then
        echo "v2:$1:${mon_v2}"
    else
        echo "v2:$1:${mon_v2},v1:$1:${mon_v1}"
    fi
}
# END mon-address
# Assign each address on its own so that a missing address stops the script.
case "${CEPH_ADDRESS_FAMILY:-ipv4}" in
dual-stack)
    # IPv6 first, as mon.sh renders the first MON; see there.
    ip=$(messenger_address ipv4)
    ip6=$(messenger_address ipv6)
    addrs="[$(mon_entries "[$ip6]"),$(mon_entries "$ip")]"
    ;;
ipv6 | ipv4-mapped)
    ip=${CEPH_PUBLIC_ADDRESS:-$(messenger_address)}
    addrs="[$(mon_entries "[$ip]")]"
    ;;
*)
    ip=${CEPH_PUBLIC_ADDRESS:-$(messenger_address)}
    addrs="[$(mon_entries "$ip")]"
    ;;
esac
mkdir -p "/var/lib/ceph/mon/ceph-$id" /var/run/ceph
if [ ! -d "/var/lib/ceph/mon/ceph-$id/store.db" ]; then
    # The map and shared mon. key come from the live quorum. Give this member
    # its complete address vector before mkfs so host-mode ports stay exact.
    monmaptool --addv "$id" "$addrs" /tc/monmap
    ceph-mon --mkfs -i "$id" --monmap /tc/monmap --keyring /etc/ceph/mon.keyring
fi
# BEGIN mon-clock (identical in mon.sh and mon-join.sh)
# exec_daemon replaces this shell with the long-running daemon "$@". A MON
# that the cluster armed for clock offsets (ClockConfig) has the clock helper's
# interposer and its owned timestamp file in /tc/clock, both copied in before
# the container started. Only the daemon is preloaded with them: the steps
# above and every command executed in the container later inherit the
# container environment, which carries none of these variables.
exec_daemon() {
    if [ -e /tc/clock/libfaketime.so.1 ] || [ -e /tc/clock/offset ]; then
        if [ ! -f /tc/clock/libfaketime.so.1 ] || [ ! -f /tc/clock/offset ]; then
            echo "tc-ceph: clock: the interposer or its owned timestamp file is missing" >&2
            exit 2
        fi
        # An interposer built for a newer C library than this image's ends
        # every process that preloads it. Try it on a tool first, so that
        # the refusal names the reason.
        if ! refusal=$(LD_PRELOAD=/tc/clock/libfaketime.so.1 cat /dev/null 2>&1); then
            # shellcheck disable=SC2086 # one line from a multi-line message
            echo "tc-ceph: image: this image cannot load the clock helper's interposer:" $refusal >&2
            exit 2
        fi
        # FAKETIME, even empty, would disable the timestamp file.
        unset FAKETIME
        export LD_PRELOAD=/tc/clock/libfaketime.so.1 FAKETIME_TIMESTAMP_FILE=/tc/clock/offset
        export FAKETIME_CACHE_DURATION=1 FAKETIME_DONT_FAKE_MONOTONIC=1
    fi
    exec "$@"
}
# END mon-clock
set -- ceph-mon -f -i "$id"
if [ -n "${CEPH_MON_LOCATION:-}" ]; then
    set -- "$@" --set-crush-location "$CEPH_MON_LOCATION"
fi
exec_daemon "$@"
