package rgw

import (
	"context"
	"errors"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// Counters reads one group from the owned gateway's local admin socket.
// The gateway must still be registered and expose a unique socket.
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
		// The gateway has a private run directory. Refuse a second socket
		// rather than choosing a client by glob order.
		const script = `set -- /var/run/ceph/*.asok "$@"
 [ "$#" -eq 3 ] && [ -S "$1" ] || exit 1
 exec ceph --admin-daemon "$@"`
		argv := append([]string{"sh", "-c", script, "rgw-counters"}, args...)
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
