package rbdcache

// Script runs one operation of rbd.StartImmutableObjectCache and its lease
// in the client container and reports its result as key=value lines; it
// exits non-zero only when the container cannot run it. A process is the
// lease's daemon only while its command line holds the lease's PID file and
// configured socket. Its "reserve" operation creates a reservation
// directory after probing the directory's filesystem for an atomic
// RENAME_NOREPLACE, which ceph/preflight runs as well.
const Script = `set -u
ours() {
    test -n "$1" && test -r "/proc/$1/cmdline" &&
        tr '\0' '\n' 2>/dev/null < "/proc/$1/cmdline" | CACHE_PID="$2" CACHE_SOCK="$3" awk '
            $0 == "--pid-file=" ENVIRON["CACHE_PID"] { pid = 1 }
            $0 == "--immutable_object_cache_sock=" ENVIRON["CACHE_SOCK"] { sock = 1 }
            END { exit !(pid && sock) }'
}
find_daemon() {
    for proc in /proc/[0-9]*/cmdline; do
        candidate=${proc#/proc/}; candidate=${candidate%/cmdline}
        if ours "$candidate" "$1" "$2"; then echo "$candidate"; return; fi
    done
}
exists() { test -e "$1" || test -L "$1"; }
# Bind under the private reservation. A short alias keeps the daemon's Unix
# socket addresses within sockaddr_un even when the public parent is deep.
cache_paths() {
    state=$pidfile.lease control=$pidfile.lease
    alias=/tmp/tc-ioc-${pidfile##*/}
    private_sock=$alias/s
    private_admin=$alias/a
    private_pid=$state/pid
    marker=.ceph-immutable-cache
}
# Keep a second link to each reservation's identity beside the directory.
# The expected token comes from the Go lease, outside all container paths.
owned_dir() {
    test -d "$1" && test ! -L "$1" && test -f "$1/.identity" && test ! -L "$1/.identity" &&
        test ! -L "$2" && test "$1/.identity" -ef "$2" &&
        test "$(head -n 1 "$2")" = "$0:$(stat -c '%d:%i:%w' "$1")"
}
pin_control() {
    test ! -L "$control" && test -d "$control" || return 1
    exec 7<"$control" || return 1
    state=/proc/$$/fd/7/.
    owned_dir "$state" "$control.witness" && test "$state" -ef "$control"
}
path_claim() {
    canonical=$(realpath -m -- "$1") || return 1
    # Mountinfo identifies the filesystem and the root of each bind mount.
    # This key stays stable when missing parents are created and when the same
    # directory is addressed through another mount of that filesystem.
    identity=$(CACHE_PATH="$canonical" awk '
        function decode(s) {
            gsub(/\\040/, " ", s); gsub(/\\011/, "\t", s)
            gsub(/\\012/, "\n", s); gsub(/\\134/, sprintf("%c",92), s)
            return s
        }
        BEGIN { p=ENVIRON["CACHE_PATH"] }
        {
            m=decode($5)
            if (length(m)>=n && (m=="/" || p==m || index(p,m "/")==1)) {
                n=length(m); root=decode($4); dev=$3
                tail=(m=="/" ? p : substr(p,n+1))
            }
        }
        END { if (!n) exit 1; printf "%s:%s%s", dev, (root=="/" ? "" : root), tail }
        ' /proc/self/mountinfo) || return 1
    hash=$(printf '%s' "$identity" | sha256sum) || return 1
    printf '/tmp/tc-ioc-path-%s' "${hash%% *}"
}
# A non-directory ancestor is an invalid pathname. An unreadable directory
# remains an inspection error rather than a malformed-request verdict.
parent_state() {
    parent=$(dirname -- "$1") || return 1
    while ! exists "$parent"; do parent=$(dirname -- "$parent") || return 1; done
    if ! test -d "$parent"; then echo invalid; elif test -x "$parent"; then echo valid; else return 1; fi
}
publish_file() {
    source=$1 public=$2 name=$3
    ln -T "$source" "$state/$name.pin" || return 1
    if ! ln -T "$state/$name.pin" "$public"; then
        if exists "$public"; then conflict; fi
        return 1
    fi
    touch "$state/$name.published"
}
# No emulation: a failed syscall leaves both names alone, including across
# mounts. GNU mv on older client images can copy and unlink on EXDEV.
rename_noreplace() {
    python3 -c 'import ctypes, os, sys
lib = ctypes.CDLL(None, use_errno=True)
rename = getattr(lib, "renameat2", None)
if rename is None: sys.exit(38)
rc = rename(-100, os.fsencode(sys.argv[1]), -100, os.fsencode(sys.argv[2]), 1)
result = ctypes.get_errno() if rc else 0
if sys.argv[3] == "probe":
    print("errno=%d" % result)
else:
    sys.exit(result)' "$1" "$2" "${3:-}"
}
probe_rename() {
    reply=$(rename_noreplace probe.from probe.to probe)
    status=$?
    case "$reply" in
        errno=[0-9]|errno=[0-9][0-9]|errno=[0-9][0-9][0-9]) result=${reply#errno=} ;;
        *) echo "$status"; exit 6 ;; # No valid syscall result from the helper.
    esac
    test "$result" = "$1" && return 0
    echo "$result"
    case "$result" in
        0|22|38|95) exit 4 ;; # Unexpected success, EINVAL, ENOSYS, EOPNOTSUPP
        *) exit 5 ;;
    esac
}
held_public() { printf 'held=%s\nremoved=0\n' "$1"; exit 0; }
refuse_remove() { echo removed=0; exit 0; }
owned_public() { test ! -L "$1" && test "$1" -ef "$state/$2.pin"; }
check_public() {
    ! exists "$1" || owned_public "$1" "$2" || owned_public "$state/$2.released" "$2" ||
        ! test -f "$state/$2.published"
}
# Recover a no-replace rename whose reply was lost. A foreign entry may
# return only to a vacant public name. Keep an unrecognized private entry
# intact and report its recovery name.
settle_handoff() {
    slot=$state/$2.handoff captured=$state/$2.captured
    if exists "$captured"; then
        test ! -L "$captured" && test -f "$captured" && test "$(head -n 1 "$captured")" = "$0" || held_public "$2"
    fi
    if ! exists "$slot"; then
        if exists "$captured"; then rm -f "$captured" || exit 1; fi
        return
    fi
    if exists "$captured"; then
        test "$(stat -c '%d:%i:%w:%f' "$slot")" = "$(tail -n 1 "$captured")" || held_public "$2"
        rename_noreplace "$slot" "$1" || held_public "$2"
        rm "$captured" || exit 1
        refuse_remove
    fi
    owned_public "$slot" "$2" || held_public "$2"
    if ! owned_public "$state/$2.released" "$2"; then
        ln -T "$state/$2.pin" "$state/$2.released" || exit 1
    fi
    # Only the authenticated private directory receives an unlink.
    rm "$slot" || exit 1
}
remove_public() {
    settle_handoff "$1" "$2"
    if ! exists "$1" || owned_public "$state/$2.released" "$2"; then return; fi
    if ! owned_public "$1" "$2"; then check_public "$1" "$2" || refuse_remove; return; fi
    slot=$state/$2.handoff
    rename_noreplace "$1" "$slot" || {
        result=$?
        if test "$result" = 17; then held_public "$2"; fi
        if test "$result" = 2 && ! exists "$1" && ! exists "$slot"; then return; fi
        exit 1
    }
    # Compare the inode actually moved rather than the one observed before
    # the rename. If an outside writer won, save its identity before trying
    # to restore the name. A crash before this record leaves the entry held.
    if ! owned_public "$slot" "$2"; then
        identity=$(stat -c '%d:%i:%w:%f' "$slot") || held_public "$2"
        (set -C; printf '%s\n%s\n' "$0" "$identity" > "$state/$2.captured") || held_public "$2"
    fi
    settle_handoff "$1" "$2"
}
# For a directory, the pinned cwd proves which inode was moved during this
# dispatch. A replay can resume a recorded foreign return or authenticate an
# owned directory from the durable identities recorded before publication.
directory_return() {
    if exists "$state/$3.captured"; then
        test ! -L "$state/$3.captured" && test -f "$state/$3.captured" || held_public "$3"
        if exists "$2"; then
            test "$(cat "$state/$3.captured")" = "$0:$(stat -c '%d:%i:%w:%f' "$2")" || held_public "$3"
            rename_noreplace "$2" "$1" || held_public "$3"
            rm "$state/$3.captured" || exit 1
            refuse_remove
        fi
        rm "$state/$3.captured" || exit 1
    fi
}
take_directory() {
    # The caller holds the expected directory open as its cwd.
    if ! rename_noreplace "$1" "$2"; then
        if exists "$2"; then held_public "$3"; fi
        refuse_remove
    fi
    if test ! -L "$2" && test . -ef "$2"; then return; fi
    captured_id=$(stat -c '%d:%i:%w:%f' "$2") || held_public "$3"
    (set -C; printf '%s:%s\n' "$0" "$captured_id" > "$state/$3.captured") || held_public "$3"
    directory_return "$1" "$2" "$3"
}
# Only remove known control files. In particular, never traverse an outside
# directory that has appeared under a reservation's former name.
drain_dir() (
    target=$1; shift
    test ! -L "$target" && test -d "$target" && cd -P "$target" &&
        test ! -L "$guard" && test -f "$guard" &&
        test "$(head -n 1 "$guard")" = "$0:$(stat -c '%d:%i:%w' .)" &&
        if exists .identity; then
            owned_dir . "$guard" && rm -f -- "$@" &&
                test -z "$(find . -mindepth 1 ! -name .identity -print -quit)" &&
                printf 'drained\n' >> "$guard" && rm .identity
        else grep -qx drained "$guard"; fi &&
        test . -ef "$target" && rmdir "$target"
)
release_dir() {
    dir=$1 guard=$dir.witness seed=$dir.pending-$0 retired=$dir.releasing-$0
    if exists "$seed"; then
        if ! exists "$guard" && test -f "$seed/.identity" && test ! -L "$seed" &&
            test "$(cat "$seed/.identity")" = "$0:$(stat -c '%d:%i:%w' "$seed")"; then
            ln -T "$seed/.identity" "$guard" || return 1
        fi
        # The filesystem may have rejected every no-replace rename. Drain
        # the unpublished seed in place, using the independent witness.
        drain_dir "$seed" probe.from probe.to || return 1
    fi
    if exists "$dir" && ! exists "$retired" && ! grep -qx drained "$guard" 2>/dev/null; then
        owned_dir "$dir" "$guard" || return 1
        mv -nT "$dir" "$retired" && ! exists "$dir" || return 1
    fi
    if exists "$retired"; then
        drain_dir "$retired" launch finished owner dispatched emptied path-claim marker payload unpublished-marker \
            a s pid admin.pin socket.pin pidfile.pin admin.published socket.published pidfile.published \
            admin.released socket.released pidfile.released || return 1
    fi
    if exists "$guard"; then
        test ! -L "$guard" && test -f "$guard" &&
            test "$(head -n 1 "$guard" | cut -d: -f1)" = "$0" && grep -qx drained "$guard"
    else
        { test "$dir" = "$uncertain" || { test "$dir" = "$absent_stage" && ! exists "$(dirname "$dir")"; }; } &&
            ! exists "$dir" && ! exists "$seed" && ! exists "$retired"
    fi
}
op=$1
shift
# A Docker exec can outlive its transport response. Serialize every Restore
# mutation and new path claim on this stable container inode. Descendants
# retain FD 9; even a delayed unlink outlives neither the lock nor its fence.
case "$op" in
claim|reserve|stop|remove|release-reservation|forget-reservation|unclaim)
    exec 9</tmp || exit 1
    while :; do
        flock -E 75 -w 1 -x 9 && break
        test "$?" = 75 || exit 1
    done
    ;;
esac
case "$op" in
inspect)
    path=$1 sock=$2
    if python3 -c 'import ctypes; ctypes.CDLL(None).renameat2' 2>/dev/null; then echo rename=1
    else echo rename=0; fi
    if command -v flock >/dev/null 2>&1; then echo flock=1; else echo flock=0; fi
    if command -v ceph-immutable-object-cache >/dev/null 2>&1; then echo binary=1; else echo binary=0; fi
    dir=$(ceph-conf --show-config-value plugin_dir 2>/dev/null)
    if test -n "$dir" && test -f "$dir/librbd/libceph_librbd_parent_cache.so"; then echo plugin=1; else echo plugin=0; fi
    parent_kind=$(parent_state "$path") && socket_parent=$(parent_state "$sock") || exit 1
    if test "$socket_parent" = invalid; then echo socket=invalid-parent
    elif exists "$sock"; then echo socket=1
    else echo socket=0; fi
    claim=$(path_claim "$path") || exit 1
    printf 'claim=%s\n' "$claim"
    if test "$parent_kind" = invalid; then echo path=invalid-parent
    elif exists "$claim"; then echo path=claimed
    elif test -L "$path"; then echo path=other
    elif test -d "$path"; then
        contents=$(ls -A "$path") || exit 1
        if test -z "$contents"; then
            echo path=empty
            printf 'identity=' && stat -c '%d:%i:%w' "$path" || exit 1
        else echo path=full; fi
    elif test -e "$path"; then echo path=other
    else echo path=none
    fi
    ;;
claim)
    if exists "$1"; then exit 3; fi
    exec ln -sT "$0:$2" "$1"
    ;;
claim-held)
    if exists "$1"; then echo held=1; else echo held=0; fi
    ;;
unclaim)
    if test "$(readlink "$1" 2>/dev/null)" = "$0:$2"; then rm "$1" || exit 1; fi
    echo removed=1
    ;;
confirm-reservation)
    if owned_dir "$1" "$1.witness"; then echo reserved=1; else echo reserved=0; fi
    ;;
reserve)
    dir=$1 seed=$1.pending-$0
    parent=$(dirname "$dir") || exit 1
    if test -n "${2:-}"; then
        if test -L "$parent" || ! test -d "$parent"; then exit 3; fi
        identity=$(stat -c '%d:%i:%w' "$parent") || exit 1
        test "$identity" = "$2" || exit 3
    else
        mkdir -p "$parent" || exit 1
    fi
    if exists "$dir" || exists "$dir.witness" || exists "$seed"; then exit 3; fi
    mkdir -m 700 "$seed" || exit 1
    identity=$(stat -c '%d:%i:%w' "$seed") || exit 1
    printf '%s:%s\n' "$0" "$identity" > "$seed/.identity" && ln -T "$seed/.identity" "$dir.witness" || exit 1
    # Exercise this reservation's actual filesystem, including its refusal
    # to overwrite a different directory entry. Keep both probes private.
    (cd -P "$seed" && owned_dir . "$dir.witness" && ln -s from probe.from || exit 1
        probe_rename 0
        if exists probe.from || ! test -L probe.to; then echo 0; exit 4; fi
        moved=$(readlink probe.to) || exit 1
        test "$moved" = from || { echo 0; exit 4; }
        ln -s occupied probe.from || exit 1
        probe_rename 17
        if ! test -L probe.from || ! test -L probe.to; then echo 0; exit 4; fi
        source=$(readlink probe.from) && dest=$(readlink probe.to) || exit 1
        test "$source" = occupied && test "$dest" = from || { echo 0; exit 4; }
        rm probe.from probe.to
    ) || exit $?
    # The final publication runs in the supervisor's directly reaped process.
    exec mv -nT "$seed" "$dir"
    ;;
release-reservation)
    uncertain=$1 absent_stage=$2; shift 2
    for dir do
        release_dir "$dir" || { echo removed=0; exit 0; }
    done
    echo removed=1
    ;;
forget-reservation)
    # Go received positive acknowledgements for data and control release.
    # Only the external witnesses belonging to this lease may be removed.
    for dir do
        guard=$dir.witness
        if test ! -L "$guard" && test -f "$guard" &&
            test "$(head -n 1 "$guard" | cut -d: -f1)" = "$0" && grep -qx drained "$guard"; then
            rm "$guard" || exit 1
        fi
    done
    echo removed=1
    ;;
start)
    id=$1 path=$2 sock=$3 size=$4 asok=$5 pidfile=$6
    cache_paths
    stage=$(dirname "$path")/.${pidfile##*/}.stage
    conflict() { printf 'conflict=1\n'; exit 0; }
    pin_control || conflict
    if test "$7" = empty; then stage=$path/.${pidfile##*/}.stage; fi
    owned_dir "$stage" "$stage.witness" || conflict
    # Stop and start compete for one claim in the pre-existing reservation.
    # A delayed start after Restore cannot re-create that reservation.
    birth=$(cut -d' ' -f22 "/proc/$$/stat") || exit 1
    ln -sT "$$:$birth" "$state/launch" || exit 1
    trap 'touch "$state/finished"' EXIT
    if exists "$sock" || exists "$asok" || exists "$pidfile"; then conflict; fi
    claim=$9
    printf '%s\n' "$claim" > "$state/path-claim" || exit 1
    test "$(readlink "$claim" 2>/dev/null)" = "$0:$control" || conflict
    ln -sT "$control" "$alias" || exit 1
    if test "$7" = none; then
        if exists "$path"; then conflict; fi
        mkdir "$stage/data" || exit 1
        root=$stage/data
    else
        if test -L "$path" || ! test -d "$path"; then conflict; fi
        stage_name=${stage##*/}
        others=$(find "$path" -mindepth 1 -maxdepth 1 ! -name "$stage_name" ! -name "$stage_name.witness" -print -quit) || exit 1
        if test -n "$others" || test "$(stat -c '%d:%i:%w' "$path")" != "$8"; then conflict; fi
        root=$path
    fi
    stat -c '%d:%i:%w' "$root" > "$state/owner" || exit 1
    # The daemon initializes only objects/. Its sibling ownership marker
    # survives initialization, daemon loss and a restart of the container.
    mkdir "$stage/marker" && ln -sT "$0:$control" "$stage/marker/owner" &&
        stat -c '%d:%i' "$stage/marker" > "$state/marker" &&
        mkdir "$stage/marker/objects" && stat -c '%d:%i:%w' "$stage/marker/objects" > "$state/payload" || exit 1
    mv -nT "$stage/marker" "$root/$marker" || { if exists "$root/$marker"; then conflict; fi; exit 1; }
    if exists "$stage/marker"; then conflict; fi
    if test "$7" = none; then
        mv -nT "$root" "$path" || { if exists "$path"; then conflict; fi; exit 1; }
        if exists "$root"; then conflict; fi
    fi
    touch "$state/dispatched" || exit 1
    ceph-immutable-object-cache --id "$id" --immutable_object_cache_path="$path/$marker/objects" \
        --immutable_object_cache_sock="$private_sock" --immutable_object_cache_max_size="$size" \
        --admin-socket="$private_admin" --pid-file="$private_pid" >/dev/null 2>&1
    exitcode=$?
    tries=0
    while test "$exitcode" = 0 && test "$tries" -lt 150; do
        if test -S "$private_sock" && test -s "$private_pid"; then break; fi
        sleep 0.2
        tries=$((tries + 1))
    done
    test ! -L "$path" && test "$(stat -c '%d:%i:%w' "$path")" = "$(cat "$state/owner")" || exit 1
    pid=$(cat "$private_pid" 2>/dev/null)
    if test "$exitcode" != 0 || ! test -S "$private_sock" || ! ours "$pid" "$private_pid" "$private_sock"; then
        printf 'exit=%s\npid=%s\nready=0\n' "$exitcode" "$pid"; exit 0
    fi
    # Every public inode comes from the lease's private directory. Publication
    # cannot replace a competing listener, and cleanup never adopts one.
    if test -S "$private_admin"; then publish_file "$state/a" "$asok" admin || exit 1; fi
    publish_file "$private_pid" "$pidfile" pidfile && publish_file "$state/s" "$sock" socket || exit 1
    printf 'exit=0\npid=%s\nready=1\n' "$pid"
    ;;
status)
    pid=$1 sock=$2 asok=$3 path=$4 pidfile=$5
    cache_paths
    pin_control || exit 1
    test "$pid" -gt 0 || pid=$(cat "$private_pid" 2>/dev/null)
    if ours "$pid" "$private_pid" "$private_sock"; then
        echo running=1
        echo "pid=$pid"
        echo "perf=$(ceph --admin-daemon "$private_admin" perf dump objecter 2>/dev/null | tr -d '\n')"
    else
        echo running=0
        echo pid=0
    fi
    if test -d "$path/$marker/objects"; then
        test "$(readlink "$path/$marker/owner")" = "$0:$control" || exit 1
        echo dir=1
        { find "$path/$marker/objects" -type f -printf '%s\n'; printf 'status=%s\n' "$?"; } |
            awk '/^status=/ { complete=($0 == "status=0"); next }
                 { n++; b += $1 }
                 END { if (!complete) exit 1; printf "files=%d\nbytes=%.0f\n", n, b }' || exit 1
    else
        echo dir=0
    fi
    ;;
stop)
    pid=$1 sock=$2 pidfile=$3
    cache_paths
    pin_control || { echo stopped=0; exit 0; }
    if ! test -f "$state/finished"; then
        if ln -sT canceled "$state/launch" 2>/dev/null; then echo stopped=1; exit 0; fi
        owner=$(readlink "$state/launch") || exit 1
        if test "$owner" = canceled; then echo stopped=1; exit 0; fi
        launcher=${owner%:*}
        if test "$(cut -d' ' -f22 "/proc/$launcher/stat" 2>/dev/null)" = "${owner#*:}"; then
            echo stopped=0; exit 0
        fi
    fi
    test "$pid" -gt 0 || pid=$(cat "$private_pid" 2>/dev/null)
    if ! ours "$pid" "$private_pid" "$private_sock"; then
        # A daemonizing child can outlive its launcher before publishing its
        # PID, or can exit and remove its PID file. Match its two arguments.
        pid=$(find_daemon "$private_pid" "$private_sock")
    fi
    for signal in TERM KILL; do
        ours "$pid" "$private_pid" "$private_sock" || break
        kill -s "$signal" "$pid" 2>/dev/null
        tries=0
        while ours "$pid" "$private_pid" "$private_sock" && test "$tries" -lt 50; do
            sleep 0.2
            tries=$((tries + 1))
        done
    done
    # A parent may have forked a child while it was being signaled.
    if test -n "$(find_daemon "$private_pid" "$private_sock")"; then echo stopped=0; else echo stopped=1; fi
    ;;
remove)
    path=$1 sock=$2 asok=$3 pidfile=$4 created=$5
    cache_paths
    stage=$(dirname "$path")/.${pidfile##*/}.stage
    pin_control || { echo removed=0; exit 0; }
    if test "$created" = 0; then stage=$path/.${pidfile##*/}.stage; fi
    if test "$created" = 1 || exists "$path"; then
        stage_name=$stage
        test ! -L "$stage_name" && test -d "$stage_name" || { echo removed=0; exit 0; }
        exec 8<"$stage_name" || exit 1
        stage=/proc/$$/fd/8/.
        owned_dir "$stage" "$stage_name.witness" && test "$stage" -ef "$stage_name" || { echo removed=0; exit 0; }
    fi
    # An interrupted build of the marker tree has never been sent to Ceph.
    # Remove only the known entries inside the authenticated staging directory.
    if exists "$stage/marker"; then
        touch "$state/unpublished-marker" || exit 1
        test ! -L "$stage/marker" && test -d "$stage/marker" || { echo removed=0; exit 0; }
        if exists "$stage/marker/objects"; then rmdir "$stage/marker/objects" || exit 1; fi
        if exists "$stage/marker/owner"; then
            test "$(readlink "$stage/marker/owner")" = "$0:$control" && rm "$stage/marker/owner" || exit 1
        fi
        rmdir "$stage/marker" || exit 1
    fi
    # Pin the parent used for all three public names. A later change to a
    # parent symlink cannot redirect a compensating rename.
    exec 6<"$(dirname "$sock")" || exit 1
    parent=/proc/$$/fd/6/.
    test "$parent/${control##*/}" -ef "$state" || refuse_remove
    sock=$parent/${sock##*/} asok=$parent/${asok##*/} pidfile=$parent/${pidfile##*/}
    settle_handoff "$sock" socket; settle_handoff "$asok" admin; settle_handoff "$pidfile" pidfile
    check_public "$sock" socket && check_public "$asok" admin && check_public "$pidfile" pidfile || { echo removed=0; exit 0; }
    # Use the same pinned parent for capture and for a possible return.
    # A caller-owned cache root contains its stage; a created root is its sibling.
    root=$path
    if test "$created" = 1; then
        exec 5<"$(dirname "$path")" || exit 1
        path=/proc/$$/fd/5/./${path##*/}
        test "$stage" -ef "/proc/$$/fd/5/./${stage_name##*/}" || refuse_remove
        root=$path
        directory_return "$path" "$stage/root.handoff" root
        if exists "$stage/root.handoff"; then
            root=$stage/root.handoff
            test ! -L "$root" && test -d "$root" &&
                test "$(stat -c '%d:%i:%w' "$root")" = "$(cat "$state/owner")" || held_public root
            if ! exists "$stage/reclaimed" && ! exists "$state/marker.captured" && ! test -f "$state/emptied"; then
                test "$(readlink "$root/$marker/owner" 2>/dev/null)" = "$0:$control" || held_public root
            fi
        elif exists "$stage/data"; then root=$stage/data; fi
    elif exists "$path"; then
        exec 5<"$path" || refuse_remove
        root=/proc/$$/fd/5/.
        test "$stage" -ef "$root/${stage_name##*/}" || refuse_remove
    fi
    if exists "$state/marker.captured"; then
        test ! -L "$root" && test -d "$root" &&
            test "$(stat -c '%d:%i:%w' "$root")" = "$(cat "$state/owner")" || held_public marker
    fi
    directory_return "$root/$marker" "$stage/reclaimed" marker
    if exists "$stage/reclaimed"; then
        test ! -L "$stage/reclaimed" && test -d "$stage/reclaimed" &&
            test "$(stat -c '%d:%i' "$stage/reclaimed")" = "$(cat "$state/marker")" || held_public marker
    fi
    if test -s "$state/owner" && exists "$root" && ! test -f "$state/emptied" && ! exists "$stage/reclaimed"; then
        test ! -L "$root" && cd -P "$root" && test "$(stat -c '%d:%i:%w' .)" = "$(cat "$state/owner")" ||
            { echo removed=0; exit 0; }
        if test -f "$state/marker" && ! test -f "$state/unpublished-marker"; then
            test ! -L "$marker" && test "$(readlink "$marker/owner" 2>/dev/null)" = "$0:$control" &&
                test "$(stat -c '%d:%i' "$marker")" = "$(cat "$state/marker")" || { echo removed=0; exit 0; }
            if test "$created" = 1 && test "$root" = "$path"; then
                test -z "$(find . -mindepth 1 -maxdepth 1 ! -name "$marker" -print -quit)" &&
                    test . -ef "$path" || refuse_remove
                take_directory "$path" "$stage/root.handoff" root
                root=$stage/root.handoff
            fi
            # Move the authenticated subtree into private staging before the
            # recursive traversal. After this transition a reused public path is
            # independent of this cleanup, including after a lost reply.
            cd -P "$marker" && test "$(stat -c '%d:%i' .)" = "$(cat "$state/marker")" || refuse_remove
            take_directory "$root/$marker" "$stage/reclaimed" marker
        fi
    fi
    if exists "$stage/reclaimed"; then
        test ! -L "$stage/reclaimed" && cd -P "$stage/reclaimed" &&
            test "$(stat -c '%d:%i' .)" = "$(cat "$state/marker")" || { echo removed=0; exit 0; }
        if ! test -f "$state/emptied"; then
            test "$(readlink owner 2>/dev/null)" = "$0:$control" || { echo removed=0; exit 0; }
            if exists objects; then
                (test ! -L objects && cd -P objects && test "$(stat -c '%d:%i:%w' .)" = "$(cat "$state/payload")" &&
                    find . -mindepth 1 -delete) || { echo removed=0; exit 0; }
                rmdir objects || exit 1
            fi
            touch "$state/emptied" || exit 1
        fi
        if exists owner; then test "$(readlink owner)" = "$0:$control" && rm owner || exit 1; fi
        test . -ef "$stage/reclaimed" && cd / && rmdir "$stage/reclaimed" || exit 1
    else
        touch "$state/emptied" || exit 1
    fi
    if test "$created" = 1 && exists "$stage/data"; then rmdir "$stage/data" || exit 1; fi
    if test "$created" = 1 && exists "$stage/root.handoff"; then
        test ! -L "$stage/root.handoff" && test "$(stat -c '%d:%i:%w' "$stage/root.handoff")" = "$(cat "$state/owner")" ||
            held_public root
        # A writer with an open directory can add a child even after this
        # handoff. rmdir tests emptiness atomically. Once our own subtree is
        # gone, return the directory with its outside children intact.
        if ! rmdir "$stage/root.handoff" 2>/dev/null; then
            children=$(find "$stage/root.handoff" -mindepth 1 -maxdepth 1 -printf x -quit) || held_public root
            test -n "$children" && rename_noreplace "$stage/root.handoff" "$path" || held_public root
        fi
    fi
    remove_public "$sock" socket; remove_public "$asok" admin; remove_public "$pidfile" pidfile
    if test "$(readlink "$alias" 2>/dev/null)" = "$control"; then rm -f "$alias" || exit 1; fi
    echo removed=1
    ;;
*)
    exit 2
    ;;
esac
`
