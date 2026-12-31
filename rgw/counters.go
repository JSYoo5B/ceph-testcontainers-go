package rgw

import (
	"context"
	"errors"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// counterSocketScript runs a command on the admin socket that the gateway
// process, PID 1, listens on. A gateway that ended without cleanup leaves its
// old socket file behind, and a caller can mount a run directory that holds
// the sockets of other daemons, so a file alone does not show its owner.
// Without such a match, as under an init process, it accepts the only socket
// there is and never chooses by glob order.
const counterSocketScript = `socket=$({ ls -l /proc/1/fd 2>/dev/null; cat /proc/net/unix; } | awk '
    $NF ~ /^socket:\[[0-9]+\]$/ { owned[substr($NF, 9, length($NF) - 9)] = 1; next }
    NF == 8 && $4 == "00010000" && $5 == "0001" && ($7 in owned) && $8 ~ /\.asok$/ { n++; path = $8 }
    END { if (n != 1) exit 1; print path }') || {
    socket=
    for file in /var/run/ceph/*.asok; do
        [ -S "$file" ] || continue
        [ -z "$socket" ] || exit 1
        socket=$file
    done
}
[ -S "$socket" ] || exit 1
exec ceph --admin-daemon "$socket" "$@"`

// Counters reads one group from the owned gateway's local admin socket.
// The gateway must still be registered. Its own socket is selected even when
// its run directory holds others, such as one that a previous start left.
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
