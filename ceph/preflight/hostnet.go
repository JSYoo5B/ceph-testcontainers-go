package preflight

import (
	"context"
	"errors"
	"net"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// hostBanner is what the host-network listener sends to each connection.
const hostBanner = "tc-ceph preflight\n"

// hostReserveTimeout bounds the start of the host-network listener.
const hostReserveTimeout = time.Minute

const (
	hostImageGuidance   = "use a Ceph image as Images.Ceph; the listener needs python3"
	hostAddressGuidance = "pass a host address that is assigned on the Docker host; on a remote engine this is not the loopback address"
)

// hostGuidance names the usual cause of a host-network path that does not
// reach this process, from the engine facts and whether address is a
// loopback address.
func hostGuidance(facts EngineFacts, address string) string {
	loopback := net.ParseIP(address).IsLoopback()
	desktop := facts.Desktop != nil && *facts.Desktop
	remote := facts.Transport == "tcp" || facts.Transport == "ssh" || facts.Transport == "http" || facts.Transport == "https"
	switch {
	case desktop && loopback:
		return "Docker Desktop forwards host-mode ports only with host networking enabled (Settings > Resources > Network)"
	case desktop:
		return "Docker Desktop forwards host-mode ports only to this machine's loopback; use the default host address"
	case remote && loopback:
		return "the engine is remote; pass the address of the Docker host that this process reaches as the host address"
	}
	return "the test process must reach the Docker host's network; a process inside a bridge-networked container cannot reach it"
}

// hostReserveState maps the end of the host-port reservation that ceph.Run
// makes: an address that is not assigned on the Docker host,
// ceph.ErrHostNetworkUnavailable, is unavailable; anything else unknown.
func hostReserveState(err error) (State, Kind) {
	switch {
	case err == nil:
		return StateObserved, ""
	case errors.Is(err, ceph.ErrHostNetworkUnavailable):
		return StateUnavailable, KindEnvironment
	}
	return StateUnknown, ""
}

// hostReachState maps the end of the banner probe that ceph.Run makes of its
// first MON, with the caller's ctx: the banner is observed, a connection that
// another process answered and an ended ctx are unknown, and no banner
// within the probe's window, after the listener bound the address, is
// unavailable.
func hostReachState(ctx context.Context, hooks runChecks, err error) (State, Kind) {
	switch {
	case err == nil:
		return StateObserved, ""
	case ctx.Err() != nil || hooks.ForeignResponder(err):
		return StateUnknown, ""
	}
	return StateUnavailable, KindEnvironment
}

// observeHostNetwork reserves a port on the host address in a host-network
// container, as ceph.Run reserves its daemons' ports, makes it answer with
// a fixed banner, and connects to it from this process as ceph.Run connects
// to its first MON.
func observeHostNetwork(ctx context.Context, hooks runChecks, request Request, report *Report) []error {
	i := len(report.Helpers)
	report.Helpers = append(report.Helpers, HelperRun{Name: "host-network.listener"})
	port, id, release, err := hooks.ReserveHostPort(ctx, request.Images.Ceph, request.HostAddress, hostBanner, hostReserveTimeout, ownerLabels())
	report.Helpers[i].ContainerID = id
	report.Helpers[i].Started = err == nil
	errs := recordHostNetwork(ctx, hooks, request, report, port, err)
	if release == nil {
		report.Helpers[i].Released = true
		return errs
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	if err := release(cleanupCtx); err != nil {
		report.Helpers[i].Cleanup = "the removal of the helper resource was not confirmed"
		return append(errs, failure(ceph.ErrEnvironmentUnavailable, "remove host-network.listener %s: removal was not confirmed", id))
	}
	report.Helpers[i].Released = true
	return errs
}

func recordHostNetwork(ctx context.Context, hooks runChecks, request Request, report *Report, port int, reserveErr error) []error {
	switch state, kind := hostReserveState(reserveErr); {
	case interrupted(ctx, reserveErr):
		report.set(CheckKeyHostNetworkAddress, StateUnknown, "", SourceHelperStart, "the listener start was interrupted", "")
		return []error{cause(ctx, reserveErr, ceph.ErrEnvironmentUnavailable, "start the host-network listener")}
	case state == StateUnavailable:
		report.set(CheckKeyHostNetworkAddress, state, kind, SourceHelperStart, "the host address is not assigned on the Docker host", hostAddressGuidance)
		return nil
	case state == StateUnknown:
		report.set(CheckKeyHostNetworkAddress, state, "", SourceHelperStart, "the listener did not start", hostImageGuidance)
		return []error{failure(ceph.ErrEnvironmentUnavailable, "start the host-network listener: the listener did not start")}
	}
	report.set(CheckKeyHostNetworkAddress, StateObserved, "", SourceHelperStart, "", "")
	probeErr := hooks.ProbeHostBanner(ctx, request.HostAddress, port, hostBanner)
	switch state, kind := hostReachState(ctx, hooks, probeErr); state {
	case StateObserved:
		report.set(CheckKeyHostNetworkReach, state, "", SourceHelperProbe, "", "")
	case StateUnavailable:
		report.set(CheckKeyHostNetworkReach, state, kind, SourceHelperProbe, "this process did not reach the host-network listener", hostGuidance(report.Engine, request.HostAddress))
	default:
		if ctx.Err() != nil {
			report.set(CheckKeyHostNetworkReach, state, "", SourceHelperProbe, "the connection was interrupted", "")
			return []error{cause(ctx, probeErr, ceph.ErrEnvironmentUnavailable, "connect to the host-network listener")}
		}
		report.set(CheckKeyHostNetworkReach, state, "", SourceHelperProbe, "another process answered on the listener's port", "")
		return []error{failure(ceph.ErrEnvironmentUnavailable, "connect to the host-network listener: another process answered")}
	}
	return nil
}
