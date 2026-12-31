package rgw

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/testcontainers/testcontainers-go"
)

// Exit codes of effectiveConfigScript that the ceph CLI does not use.
const (
	configSocketAmbiguous = 90
	configSocketChanged   = 91
)

// effectiveConfigScript reads one option from the admin socket that the
// gateway process, PID 1, listens on. A restart can leave the socket file of
// the previous process behind, and in host mode /proc/net/unix also lists the
// sockets of every other gateway, so neither a file nor a table row alone
// selects one.
const effectiveConfigScript = `admin_socket() {
    { ls -l /proc/1/fd 2>/dev/null; cat /proc/net/unix; } | awk '
        $NF ~ /^socket:\[[0-9]+\]$/ { owned[substr($NF, 9, length($NF) - 9)] = 1; next }
        NF == 8 && $4 == "00010000" && $5 == "0001" && ($7 in owned) && $8 ~ /\.asok$/ { n++; row = $7 " " $8 }
        END { if (n != 1) exit 1; print row }'
}
before=$(admin_socket) || exit 90
ceph --admin-daemon "${before#* }" config get "$1"
code=$?
after=$(admin_socket) && [ "$before" = "$after" ] || exit 91
exit "$code"
`

// EffectiveConfig reads one option with config get on the admin socket that
// this gateway's process listens on. Use a canonical option name with
// underscores. The value includes settings of the gateway's command line and
// local overrides, which a stored setting does not change, and the read never
// substitutes a stored setting for a failed one. It does not identify which
// source supplied the value, and the value alone does not prove that a
// background task ran or was held back.
//
// Every gateway of a cluster runs as client.admin and shares its configuration
// section. The result names the gateway that answered: Daemon is rgw. and its
// fixture name, and ContainerID and StartedAt identify its process. Compare
// them before combining samples.
//
// The read is bounded by 30 seconds and ctx, and is never retried. A gateway
// that is not running or no longer owned is refused with
// ceph.ErrInvalidRequest. A restart or stop during the read returns
// ceph.ErrSampleChanged. A process without exactly one listening admin socket,
// a missing option and an incomplete reply fail the read. Errors hold no
// native output. If the error contains a *ceph.NativeCommandUnstoppedError,
// use its Stop method with a fresh context to retry cleanup.
//
//purpose:observation
func (g *Gateway) EffectiveConfig(ctx context.Context, name string) (ceph.EffectiveConfig, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	core := g.base()
	c := core.Cluster()
	if c == nil {
		return ceph.EffectiveConfig{}, servicehook.Invalid(errors.New("unowned gateway"))
	}
	daemon := "rgw." + core.Name()
	var target testcontainers.Container
	admit := func(ctx context.Context) (testcontainers.Container, error) {
		if err := servicehook.LockTopology(ctx, c); err != nil {
			return nil, err
		}
		defer servicehook.Unlock(c)
		var err error
		target, err = core.AdmitAdmin()
		return target, err
	}
	return servicehook.EffectiveConfig(ctx, daemon, name, admit, func(ctx context.Context) ([]byte, error) {
		report, err := servicehook.RunOwnedRoleCommand(ctx, c, target, "RGW config get", 30, 1<<20, "sh", "-c", effectiveConfigScript, "rgw-config", name)
		if err != nil {
			return nil, err
		}
		switch {
		case report.TimedOut || report.StdoutTruncated || report.StderrTruncated:
			return nil, ceph.ErrNativeCommandIncomplete
		case report.ExitCode == configSocketAmbiguous:
			return nil, fmt.Errorf("%s does not listen on exactly one admin socket", daemon)
		case report.ExitCode == configSocketChanged:
			return nil, fmt.Errorf("%s admin socket changed during config get: %w", daemon, ceph.ErrSampleChanged)
		case report.ExitCode != 0:
			return nil, fmt.Errorf("%s config get: %w; native output is redacted", daemon, &ceph.NativeFailure{Program: "ceph", ExitCode: report.ExitCode})
		}
		return report.Stdout, nil
	})
}
