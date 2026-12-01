package preflight

import (
	"context"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

const (
	zoneImageGuidance  = "use a zone helper image with sleep, sh, cat, wc and ip, such as fault.NetemHelperImage"
	zoneRouterGuidance = "allow the namespaced sysctls net.ipv4.ip_forward and net.ipv4.conf.*.send_redirects in containers on this engine"
	zoneAgentGuidance  = "allow NET_ADMIN in containers on this engine; rootless engines, user-namespace remapping and restricted runtimes can drop it"
)

// zoneAgentScript checks what a route agent does in a member's namespace:
// ip lists the addresses and changes a route. Exit 3 is an image without
// ip; exit 4 or 5 a route change that ip could not make.
const zoneAgentScript = `command -v ip >/dev/null 2>&1 || exit 3
ip -o -4 addr show >/dev/null || exit 3
ip route add 192.0.2.1/32 dev lo || exit 4
ip route del 192.0.2.1/32 dev lo || exit 5`

// routerRefused is a start that the engine refused for the router's
// configuration: a refusal by policy, or a runtime that refused its sysctls.
func routerRefused(err error) bool {
	return refused(err) || strings.Contains(strings.ToLower(err.Error()), "sysctl")
}

// zoneAgentState maps the agent script's end onto the route agent check:
// a route change refused for want of permission is unavailable, an image
// without ip or sh and anything else unknown.
func zoneAgentState(result zoneAgentResult) (State, Kind) {
	switch {
	case result.code == 0:
		return StateObserved, ""
	case (result.code == 4 || result.code == 5) && contains(result.stderr, "operation not permitted"):
		return StateUnavailable, KindEnvironment
	}
	return StateUnknown, ""
}

type zoneAgentResult struct {
	code   int
	stderr []byte
}

// observeZone starts a router-shaped helper with the zone router's
// confinement and a route agent with the agent's confinement in the
// router's namespace, as ceph.Run's zone boundary does.
func observeZone(ctx context.Context, probes prober, hooks runChecks, image string, report *Report) []error {
	r := &resources{report: report}
	from := len(report.Helpers)
	errs := runZone(ctx, probes, hooks, r, image, report)
	return append(errs, r.release(ctx, from)...)
}

func runZone(ctx context.Context, probes prober, hooks runChecks, r *resources, image string, report *Report) []error {
	router, err := r.container(ctx, probes, "zone.router", image, ceph.WithIdleEntrypoint(), hooks.ZoneRouter())
	if err != nil {
		return []error{startFailed(ctx, err, report, CheckKeyZoneRouterStart, routerRefused, zoneRouterGuidance, zoneImageGuidance)}
	}
	report.set(CheckKeyZoneRouterStart, StateObserved, "", SourceHelperStart, "", "")
	agent, err := r.container(ctx, probes, "zone.agent", image, ceph.WithIdleEntrypoint(), hooks.ZoneAgent("container:"+router.ID()))
	if err != nil {
		return []error{startFailed(ctx, err, report, CheckKeyZoneRouteAgent, refused, zoneAgentGuidance, zoneImageGuidance)}
	}
	result, err := agent.Exec(ctx, "sh", "-c", zoneAgentScript)
	if err != nil {
		return []error{probeFailed(ctx, err, report, CheckKeyZoneRouteAgent, "")}
	}
	switch state, kind := zoneAgentState(zoneAgentResult{result.ExitCode, result.Stderr}); {
	case state == StateObserved:
		report.set(CheckKeyZoneRouteAgent, state, "", SourceHelperProbe, "", "")
	case state == StateUnavailable:
		report.set(CheckKeyZoneRouteAgent, state, kind, SourceHelperProbe, "the route agent was not permitted to change a route", zoneAgentGuidance)
	case result.ExitCode == 3 || result.ExitCode == 126 || result.ExitCode == 127:
		return []error{imageFailed(report, CheckKeyZoneRouteAgent, zoneImageGuidance)}
	default:
		report.set(CheckKeyZoneRouteAgent, StateUnknown, "", SourceHelperProbe, "ip failed in the route agent", "")
		return []error{failure(ceph.ErrNativeFailure, "the route agent probe failed")}
	}
	return nil
}
