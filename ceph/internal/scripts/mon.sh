#!/bin/sh
set -eu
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
require_store /var/lib/ceph/mon/ceph-a

mkdir -p /etc/ceph /var/lib/ceph/mon/ceph-a /var/run/ceph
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
bind_ipv4=true
bind_ipv6=false
bind_prefer_config=
case "${CEPH_ADDRESS_FAMILY:-ipv4}" in
dual-stack)
    # The MGR seeds its address vector from one scalar address of the first
    # interface family and turns its other entry into a wildcard, unless the
    # family of its MON session differs. List the IPv6 address first so that
    # the MGR connects to the MON over IPv6 and advertises both concrete
    # addresses, and prefer IPv4 so that its IPv4 address is advertised first.
    mon_ip=$(messenger_address ipv4)
    mon_ip6=$(messenger_address ipv6)
    mon_addrs="[$(mon_entries "[$mon_ip6]"),$(mon_entries "$mon_ip")]"
    bind_ipv6=true
    bind_prefer_config='ms bind prefer ipv4 = true
'
    ;;
ipv6 | ipv4-mapped)
    mon_ip=${CEPH_PUBLIC_ADDRESS:-$(messenger_address)}
    mon_addrs="[$(mon_entries "[$mon_ip]")]"
    bind_ipv4=false
    bind_ipv6=true
    ;;
*)
    mon_ip=${CEPH_PUBLIC_ADDRESS:-$(messenger_address)}
    mon_addrs="[$(mon_entries "$mon_ip")]"
    ;;
esac
messenger_config=
# MessengerV2Only and MessengerV2Secure have no v1 listener or address;
# MessengerV2Secure also fixes every connection mode to secure.
if [ "$msgr2_only" = true ]; then
    messenger_config='ms bind msgr1 = false
ms bind msgr2 = true
'
fi
if [ "${CEPH_MSGR2_SECURE_ONLY:-false}" = true ]; then
    messenger_config="ms cluster mode = secure
ms service mode = secure
ms client mode = secure
ms mon cluster mode = secure
ms mon service mode = secure
ms mon client mode = secure
${messenger_config}"
fi
# Cephx key type, MonMap ciphers and ticket lifetimes from WithAuth. Squid and
# Tentacle before 20.2.4 have no key types other than AES and no MonMap
# ciphers; accept only an AES-only request there, and fail before creating
# anything otherwise.
fail() {
    echo "tc-ceph: $*" >&2
    exit 2
}
key_type_args=
monmap_cipher_args=
auth_config=
mon_auth_config=
if [ -n "${CEPH_KEY_TYPE:-}" ]; then
    # A missing tool is the image's, not a limit of its release.
    # BEGIN image-tools
    for tool in ceph-authtool monmaptool; do
        command -v "$tool" >/dev/null 2>&1 || fail "image: this image has no $tool"
    done
    # END image-tools
    if ceph-authtool --help 2>&1 | grep -q -- '--key-type' && monmaptool --help 2>&1 | grep -q -- '--auth-service-cipher'; then
        key_type_args="--key-type ${CEPH_KEY_TYPE}"
        monmap_cipher_args="--auth-service-cipher ${CEPH_AUTH_SERVICE_CIPHER} --auth-allowed-ciphers ${CEPH_AUTH_ALLOWED_CIPHERS} --auth-preferred-cipher ${CEPH_AUTH_PREFERRED_CIPHER}"
        if [ "${CEPH_AUTH_PREFERRED_CIPHER}" = aes ]; then
            # The MONs generate keys of the preferred type for get-or-create.
            mon_auth_config='mon auth allow insecure key = true
'
        fi
    else
        for cipher in ${CEPH_KEY_TYPE} ${CEPH_AUTH_SERVICE_CIPHER} $(echo "${CEPH_AUTH_ALLOWED_CIPHERS}" | tr ',' ' ') ${CEPH_AUTH_PREFERRED_CIPHER}; do
            [ "$cipher" = aes ] || fail "unsupported: Cephx cipher $cipher needs ceph-authtool --key-type and monmaptool cipher options, as in Ceph 20.2.4 and later; this image supports only aes"
        done
    fi
fi
if [ -n "${CEPH_AUTH_MON_TICKET_TTL:-}" ]; then
    auth_config="${auth_config}auth mon ticket ttl = ${CEPH_AUTH_MON_TICKET_TTL}
"
fi
if [ -n "${CEPH_AUTH_SERVICE_TICKET_TTL:-}" ]; then
    auth_config="${auth_config}auth service ticket ttl = ${CEPH_AUTH_SERVICE_TICKET_TTL}
"
fi
# MemStore saves its contents to the OSD data directory only when the store
# is unmounted, which Ceph's fast shutdown skips.
memstore_config=
if [ "${CEPH_OSD_OBJECTSTORE:-bluestore}" = memstore ]; then
    memstore_config='osd fast shutdown = false
'
fi
public_config=
network_config=
if [ -n "${CEPH_PUBLIC_NETWORK:-}" ]; then
    network_config="public network = ${CEPH_PUBLIC_NETWORK}
cluster network = ${CEPH_CLUSTER_NETWORK}"
fi
if [ -n "${CEPH_PUBLIC_ADDRESS:-}" ]; then
    public_config="public addr = ${mon_ip}
cluster addr = ${mon_ip}"
fi
# WithConfigFile renders one header per section and one normalized key per
# line. Insert those entries into the matching generated section and drop the
# generated value for the same key, because Ceph keeps the first duplicate.
merge_user_config() {
    awk '
    function key_of(line) {
        sub(/=.*/, "", line)
        gsub(/[-_ \t]+/, " ", line)
        sub(/^ /, "", line)
        sub(/ $/, "", line)
        gsub(/ /, "_", line)
        return line
    }
    FNR == NR {
        if ($0 ~ /^\[/) {
            section = $0
            order[++sections] = section
            next
        }
        user[section, key_of($0)] = 1
        entries[section] = entries[section] $0 "\n"
        next
    }
    /^\[/ {
        section = $0
        print
        if (section in entries) {
            printf "%s", entries[section]
            merged[section] = 1
        }
        next
    }
    index($0, "=") && (section, key_of($0)) in user { next }
    { print }
    END {
        for (i = 1; i <= sections; i++) {
            if (!(order[i] in merged)) {
                print order[i]
                printf "%s", entries[order[i]]
            }
        }
    }
    ' "$1" "$2"
}

if [ ! -d /var/lib/ceph/mon/ceph-a/store.db ]; then
    cat > /etc/ceph/ceph.conf <<EOF
[global]
fsid = ${CEPH_FSID}
mon host = ${mon_addrs}
mon initial members = a
${public_config}
${network_config}
auth cluster required = cephx
auth service required = cephx
auth client required = cephx
auth allow insecure global id reclaim = false
${auth_config}log to file = false
log to stderr = true
err to stderr = true
mon cluster log to file = false
mon cluster log to stderr = true
# Crash reports stay where CollectCrashMetadata reads them, also after a
# daemon exits; the MON configuration database cannot move them.
crash dir = /var/lib/ceph/crash
osd pool default size = ${CEPH_POOL_SIZE:-2}
osd pool default min size = ${CEPH_POOL_MIN_SIZE:-1}
osd pool default pg num = 8
osd pool default pgp num = 0
osd pool default pg autoscale mode = off
mon allow pool size one = true
ms bind ipv4 = ${bind_ipv4}
ms bind ipv6 = ${bind_ipv6}
${bind_prefer_config}# Report daemon and PG statistics every second instead of five, so readiness
# waits observe new PG states sooner in this small disposable cluster.
mgr stats period = 1
${messenger_config}[mon]
${mon_auth_config}[osd]
osd objectstore = ${CEPH_OSD_OBJECTSTORE:-bluestore}
memstore device bytes = ${CEPH_OSD_BLOCK_SIZE}
${memstore_config}bluestore block create = true
bluestore block size = ${CEPH_OSD_BLOCK_SIZE}
bluestore block preallocate file = false
bluestore cache autotune = false
bluestore cache size = 67108864
osd crush chooseleaf type = 0
osd max object name len = 256
osd max object namespace len = 64
EOF
    if [ -s /tc/ceph-user.conf ]; then
        merge_user_config /tc/ceph-user.conf /etc/ceph/ceph.conf > /etc/ceph/ceph.conf.merged
        mv /etc/ceph/ceph.conf.merged /etc/ceph/ceph.conf
    fi
    # shellcheck disable=SC2086 # no argument or two
    ceph-authtool --create-keyring /etc/ceph/mon.keyring --gen-key -n mon. $key_type_args --cap mon 'allow *'
    # shellcheck disable=SC2086 # no argument or two
    ceph-authtool --create-keyring /etc/ceph/ceph.client.admin.keyring --gen-key -n client.admin $key_type_args \
        --cap mon 'allow *' --cap osd 'allow *' --cap mgr 'allow *' --cap mds 'allow *'
    ceph-authtool /etc/ceph/mon.keyring --import-keyring /etc/ceph/ceph.client.admin.keyring
    # shellcheck disable=SC2086 # no argument or several
    monmaptool --create --fsid "$CEPH_FSID" --addv a "$mon_addrs" $monmap_cipher_args /tmp/monmap
    ceph-mon --mkfs -i a --monmap /tmp/monmap --keyring /etc/ceph/mon.keyring
fi
# Use the complete address vector from monmap. An IP-only public_bind_addr
# expands to the default MON ports and overrides the allocated host ports.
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
exec_daemon ceph-mon -f -i a
