package netem

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/imageexec"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

// HelperOptions run an idle helper in networkMode as root, as the contract
// says whatever the image's USER, with NET_ADMIN as its only capability. The
// fault package's helpers and the preflight's network helper use them.
func HelperOptions(networkMode container.NetworkMode) []testcontainers.ContainerCustomizer {
	return append([]testcontainers.ContainerCustomizer{
		ceph.WithIdleEntrypoint(),
		testcontainers.WithConfigModifier(func(config *container.Config) { config.User = "0:0" }),
	}, nshelper.Confine(networkMode, "NET_ADMIN", "netem-helper")...)
}

// Runner runs argv in a started helper under label.
type Runner func(ctx context.Context, label string, argv ...string) (supervised.Report, error)

// RunScript runs Script with args through run and decodes its report. A
// helper that cannot run python3 is ErrImageUnsupported. Failed execution,
// timeout, truncated output and undecodable reports are inconclusive.
func RunScript(ctx context.Context, run Runner, label string, args ...string) (Report, error) {
	result, err := run(ctx, label, append([]string{"python3", "-c", Script}, args...)...)
	if supervised.MissingPython(err) {
		return Report{}, fmt.Errorf("%w: it cannot run python3", ErrImageUnsupported)
	}
	if err != nil {
		return Report{}, fmt.Errorf("%s: %w", label, err)
	}
	if result.TimedOut {
		return Report{}, fmt.Errorf("%s timed out", label)
	}
	if result.StdoutTruncated || result.StderrTruncated {
		return Report{}, fmt.Errorf("%s did not return a complete result", label)
	}
	if result.ExitCode == 126 || result.ExitCode == 127 {
		return Report{}, fmt.Errorf("%w: it cannot run python3", ErrImageUnsupported)
	}
	if result.ExitCode != 0 {
		return Report{}, fmt.Errorf("%s: helper probe: %w", label, faulthook.NativeFailure("python3", result.ExitCode, nil, nil))
	}
	var report Report
	if err := json.Unmarshal(result.Stdout, &report); err != nil {
		return Report{}, fmt.Errorf("%s: parse its report: %w", label, err)
	}
	return report, nil
}

// StartError applies the image-only classification of a missing helper
// entrypoint. Other failures retain the caller's Docker classification.
func StartError(ctx context.Context, err error) error {
	if ctx.Err() == nil && imageexec.MissingExecutable(err) {
		return fmt.Errorf("%w: the helper image cannot run its entrypoint", ErrImageUnsupported)
	}
	return err
}
