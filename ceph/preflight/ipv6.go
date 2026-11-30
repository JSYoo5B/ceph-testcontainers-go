package preflight

import (
	"context"
	"errors"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/containerd/errdefs"
)

const (
	ipv6BridgeGuidance  = "give the engine an IPv6 address pool for bridges (default-address-pools) and leave IPv6 enabled in its configuration"
	ipv6AddressGuidance = "let the engine assign IPv6 addresses to containers on dual-stack bridges"
	ipv6ImageGuidance   = "use a Ceph image as Images.Ceph; the probe needs sh and hostname"
)

// bridgeRefused reports whether the engine refused the dual-stack bridge's
// allocation: a request it rejected, or one that no address pool serves.
func bridgeRefused(err error) bool {
	text := strings.ToLower(err.Error())
	return refused(err) || errdefs.IsInvalidArgument(err) || strings.Contains(text, "address pool") || strings.Contains(text, "ipv6")
}

// hostnameCheck runs before the address rule. The rule reads the addresses
// from hostname -i and refuses a container that lists no global IPv6 one,
// so an image without hostname, or a hostname -i that fails or lists
// nothing, would look like a container without IPv6. hostnameExit makes
// that the image's.
const (
	hostnameExit  = 125
	hostnameCheck = "addresses=$(hostname -i 2>/dev/null) && [ -n \"$addresses\" ] || exit 125\n"
)

// ipv6Argv is the MON bootstrap's address rule for ipv6, after
// hostnameCheck.
func ipv6Argv(hooks runChecks) ([]string, error) {
	argv, err := hooks.AddressArgv("ipv6")
	if err != nil || len(argv) < 3 {
		return nil, errors.Join(err, errors.New("the address rule has no script"))
	}
	argv = append([]string(nil), argv...)
	argv[2] = hostnameCheck + argv[2]
	return argv, nil
}

// ipv6AddressState maps the end of the MON bootstrap's address rule run on
// the bridge after hostnameCheck: an address is observed; the rule's own
// refusal (exit 2), which ceph classifies as ceph.ErrEnvironmentUnavailable,
// a container that lists addresses but no global IPv6 one, is unavailable;
// anything else, hostnameExit included, is unknown.
func ipv6AddressState(hooks runChecks, code int, stdout, stderr []byte) (State, Kind) {
	if code == 0 && strings.TrimSpace(string(stdout)) != "" {
		return StateObserved, ""
	}
	if kind, refused := hooks.BootstrapRefusal(stderr); code == 2 && refused && errors.Is(kind, ceph.ErrEnvironmentUnavailable) {
		return StateUnavailable, KindEnvironment
	}
	return StateUnknown, ""
}

// observeIPv6 creates a dual-stack bridge as ceph.Run does, attaches an idle
// container to it and runs the address rule of the MON bootstrap in it.
func observeIPv6(ctx context.Context, probes prober, hooks runChecks, image string, report *Report) []error {
	r := &resources{report: report}
	from := len(report.Helpers)
	errs := runIPv6(ctx, probes, hooks, r, image, report)
	return append(errs, r.release(ctx, from)...)
}

func runIPv6(ctx context.Context, probes prober, hooks runChecks, r *resources, image string, report *Report) []error {
	bridge, err := r.bridge(ctx, probes)
	switch {
	case err == nil:
		report.set(CheckKeyIPv6Bridge, StateObserved, "", SourceHelperStart, "", "")
	case interrupted(ctx, err):
		report.set(CheckKeyIPv6Bridge, StateUnknown, "", SourceHelperStart, "the bridge creation was interrupted", "")
		return []error{cause(ctx, err, ceph.ErrEnvironmentUnavailable, "create the dual-stack bridge")}
	case bridgeRefused(err):
		report.set(CheckKeyIPv6Bridge, StateUnavailable, KindEnvironment, SourceHelperStart, "the engine refused a dual-stack bridge", ipv6BridgeGuidance)
		return nil
	default:
		report.set(CheckKeyIPv6Bridge, StateUnknown, "", SourceHelperStart, "the bridge was not created", "")
		return []error{failure(ceph.ErrEnvironmentUnavailable, "create the dual-stack bridge: the bridge was not created")}
	}
	argv, err := ipv6Argv(hooks)
	if err != nil {
		report.set(CheckKeyIPv6Address, StateUnknown, "", SourceHelperProbe, "the address rule is unavailable", "")
		return []error{failure(ceph.ErrNativeFailure, "read the address rule")}
	}
	helper, err := r.container(ctx, probes, "ipv6.helper", image, ceph.WithIdleEntrypoint(), bridge.Attach())
	if err != nil {
		return []error{startFailed(ctx, err, report, CheckKeyIPv6Address, func(error) bool { return false }, "", ipv6ImageGuidance)}
	}
	result, err := helper.Exec(ctx, argv...)
	if err != nil {
		return []error{probeFailed(ctx, err, report, CheckKeyIPv6Address, "")}
	}
	switch state, kind := ipv6AddressState(hooks, result.ExitCode, result.Stdout, result.Stderr); state {
	case StateObserved:
		report.set(CheckKeyIPv6Address, state, "", SourceHelperProbe, "", "")
	case StateUnavailable:
		report.set(CheckKeyIPv6Address, state, kind, SourceHelperProbe, "the container on the dual-stack bridge has no global IPv6 address", ipv6AddressGuidance)
	default:
		if result.ExitCode == hostnameExit || result.ExitCode == 126 || result.ExitCode == 127 {
			return []error{imageFailed(report, CheckKeyIPv6Address, ipv6ImageGuidance)}
		}
		report.set(CheckKeyIPv6Address, StateUnknown, "", SourceHelperProbe, "the address rule did not conclude", "")
		return []error{failure(ceph.ErrNativeFailure, "the IPv6 address probe was inconclusive")}
	}
	return nil
}
