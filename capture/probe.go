package capture

import (
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/captureprobe"
	"github.com/testcontainers/testcontainers-go"
)

// The probe, its confinement and its classification are
// internal/captureprobe's, which ceph/preflight shares.

// probeScript is captureprobe.Script.
const probeScript = captureprobe.Script

func probeArgv(iface, filter string) []string { return captureprobe.Argv(iface, filter, false) }

// probeResult is a probe container's end.
type probeResult = captureprobe.Result

func parseProbe(result probeResult) (captureprobe.Report, error) { return captureprobe.Parse(result) }

// helperOptions are captureprobe.HelperOptions.
func helperOptions(networkMode string, argv []string) []testcontainers.ContainerCustomizer {
	return captureprobe.HelperOptions(networkMode, argv)
}

// permissionDenied is captureprobe.PermissionDenied.
func permissionDenied(text string) bool { return captureprobe.PermissionDenied(text) }
