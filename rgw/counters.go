package rgw

import (
	"context"
	"errors"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// counterSocketScript runs a command on the admin socket that the gateway
// process listens on. A gateway that ended without cleanup leaves its old
// socket file behind, and a caller can mount a run directory that holds the
// sockets of other daemons, so neither a file nor the number of files shows
// an owner. The gateway is the only radosgw process that the container sees,
// PID 1 or below an init process. Without exactly one such process that
// listens on exactly one admin socket, the script reads nothing.
const counterSocketScript = `gateway=
for process in /proc/[0-9]*; do
    { read -r name < "$process/comm"; } 2>/dev/null || continue
    [ "$name" = radosgw ] || continue
    [ -z "$gateway" ] || exit 1
    gateway=$process
done
[ -n "$gateway" ] || exit 1
socket=$({ ls -l "$gateway/fd"; cat /proc/net/unix; } | awk '
    $NF ~ /^socket:\[[0-9]+\]$/ { owned[substr($NF, 9, length($NF) - 9)] = 1; next }
    NF == 8 && $4 == "00010000" && $5 == "0001" && ($7 in owned) && $8 ~ /\.asok$/ { n++; path = $8 }
    END { if (n != 1) exit 1; print path }') || exit 1
[ -S "$socket" ] || exit 1
exec ceph --admin-daemon "$socket" "$@"`

// Counters reads one group from the owned gateway's local admin socket.
// The gateway must still be registered. Only the socket that its own process
// listens on is read, whatever else its run directory holds, and the read
// fails when that socket cannot be identified.
//
//purpose:observation
func (g *Gateway) Counters(ctx context.Context, group string) (ceph.CounterSnapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	core := g.base()
	c := core.Cluster()
	if c == nil {
		return ceph.CounterSnapshot{}, servicehook.Invalid(errors.New("unowned gateway"))
	}
	if err := servicehook.LockTopology(ctx, c); err != nil {
		return ceph.CounterSnapshot{}, err
	}
	target, err := core.AdmitAdmin()
	servicehook.Unlock(c)
	if err != nil {
		return ceph.CounterSnapshot{}, err
	}
	return servicehook.Counters(ctx, target, "rgw."+core.Name(), group, func(ctx context.Context, args ...string) ([]byte, error) {
		argv := append([]string{"sh", "-c", counterSocketScript, "rgw-counters"}, args...)
		report, err := servicehook.RunOwnedRoleCommand(ctx, c, target, "RGW counters", 30, 16<<20, argv...)
		if err != nil {
			return nil, err
		}
		if report.TimedOut || report.StdoutTruncated {
			return nil, ceph.ErrNativeCommandIncomplete
		}
		if report.ExitCode != 0 {
			return nil, servicehook.NativeFailure("ceph", report.ExitCode, report.Stdout, report.Stderr)
		}
		return report.Stdout, nil
	})
}
