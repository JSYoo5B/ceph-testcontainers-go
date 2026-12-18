// Package kernelclient observes, from a helper container, whether the engine
// kernel and the helper's configuration admit a kernel RBD mapping or a
// CephFS kernel mount. The probe only reads: it never maps, mounts, writes to
// sysfs, creates a device or makes the kernel load a module. Preflight runs
// it, and an operation that maps or mounts can run the same probe and
// classification in its own client container before it does.
package kernelclient

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

//go:embed probe.py
var probeScript string

// Client is one kernel client.
type Client string

// The kernel clients.
const (
	RBD    Client = "rbd"
	CephFS Client = "cephfs"
)

// GateKey names one prerequisite that the probe observes.
type GateKey string

// The gates of the probe.
const (
	// GateRBDBus is the RBD bus that a registered rbd driver, a module or a
	// built-in one, has in sysfs.
	GateRBDBus GateKey = "rbd.bus"
	// GateRBDControl is write access to the bus control file that rbd
	// device map writes (add_single_major, or add without it). It is not
	// run when the bus was not observed.
	GateRBDControl GateKey = "rbd.control"
	// GateRBDDevices is a devtmpfs at the helper's /dev, where the kernel
	// creates the node of a mapping without udev.
	GateRBDDevices GateKey = "rbd.devices"
	// GateCephFSFilesystem is the ceph filesystem type in /proc/filesystems,
	// registered by a module or built in.
	GateCephFSFilesystem GateKey = "cephfs.filesystem"
	// GatePrivileges is CAP_SYS_ADMIN of the helper in the initial user
	// namespace, which the kernel requires for both clients.
	GatePrivileges GateKey = "privileges"
)

// publicGates are the public prerequisite keys of the gates, by client.
var publicGates = map[Client]map[GateKey]kernelclient.GateKey{
	RBD: {GateRBDBus: kernelclient.GateRBDDriver, GateRBDControl: kernelclient.GateRBDControl, GateRBDDevices: kernelclient.GateRBDDevices,
		GatePrivileges: kernelclient.GateRBDPrivileges},
	CephFS: {GateCephFSFilesystem: kernelclient.GateCephFSFilesystem, GatePrivileges: kernelclient.GateCephFSPrivileges},
}

// Public is the public key of gate of client, which is also the key of its
// ceph/preflight check; empty for a gate that client does not have.
func (client Client) Public(gate GateKey) kernelclient.GateKey { return publicGates[client][gate] }

// Gates are the gates of client, in the order the probe reports them.
func Gates(client Client) []GateKey {
	switch client {
	case RBD:
		return []GateKey{GateRBDBus, GateRBDControl, GateRBDDevices, GatePrivileges}
	case CephFS:
		return []GateKey{GateCephFSFilesystem, GatePrivileges}
	}
	return nil
}

// State is the conclusion of one gate.
type State string

// The states of a gate.
const (
	Observed    State = "observed"
	Unavailable State = "unavailable"
	Unknown     State = "unknown"
	NotRun      State = "not-run"
)

// Cause is the fixed reason of a gate that was not observed.
type Cause string

// The causes of a gate that was not observed.
const (
	// CauseAbsent is a driver or filesystem type that the kernel has not
	// registered.
	CauseAbsent Cause = "absent"
	// CauseReadOnly is a control file that the helper cannot write.
	CauseReadOnly Cause = "read-only"
	// CauseNotDevtmpfs is a /dev that is not a devtmpfs.
	CauseNotDevtmpfs Cause = "not-devtmpfs"
	// CauseNoSysAdmin is a helper without effective CAP_SYS_ADMIN.
	CauseNoSysAdmin Cause = "no-sys-admin"
	// CauseUserNamespace is a helper in a user namespace other than the
	// initial one, such as on a rootless engine.
	CauseUserNamespace Cause = "user-namespace"
	// CauseUnreadable is evidence that the probe could not read; it proves
	// nothing either way.
	CauseUnreadable Cause = "unreadable"
)

// unavailableCauses are the causes of an unavailable gate, by gate.
var unavailableCauses = map[GateKey][]Cause{
	GateRBDBus:           {CauseAbsent},
	GateRBDControl:       {CauseReadOnly},
	GateRBDDevices:       {CauseNotDevtmpfs},
	GateCephFSFilesystem: {CauseAbsent},
	GatePrivileges:       {CauseNoSysAdmin, CauseUserNamespace},
}

// Gate is one gate of a probe.
type Gate struct {
	Key   GateKey `json:"key"`
	State State   `json:"state"`
	Cause Cause   `json:"cause"`
}

// Probe is the parsed output of the probe of one client.
type Probe struct {
	Client Client `json:"client"`
	Gates  []Gate `json:"gates"`
}

// HelperOptions are the configuration of a helper of client: the idle
// entrypoint, root and a privileged container without network, which for RBD
// also binds the engine's /dev, as the client container of a mapping does.
func HelperOptions(client Client) []testcontainers.ContainerCustomizer {
	return []testcontainers.ContainerCustomizer{
		ceph.WithIdleEntrypoint(),
		testcontainers.WithConfigModifier(func(c *container.Config) { c.User = "0" }),
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) {
			h.Privileged = true
			h.NetworkMode = "none"
			if client == RBD {
				h.Binds = append(h.Binds, "/dev:/dev")
			}
		}),
	}
}

// ProbeCommand runs the probe of client in a helper; it needs python3.
func ProbeCommand(client Client) []string {
	return []string{"python3", "-I", "-c", probeScript, string(client), "/"}
}

// Parse reads the output of the probe of client. It refuses output that does
// not name the gates of client once each, in order, with a known state and a
// cause that fits it, or that runs the RBD control gate without an observed
// bus.
func Parse(client Client, data []byte) (Probe, error) {
	var probe Probe
	if err := json.Unmarshal(data, &probe); err != nil {
		return Probe{}, fmt.Errorf("invalid kernel client probe output: %w", err)
	}
	want := Gates(client)
	if probe.Client != client || len(want) == 0 {
		return Probe{}, fmt.Errorf("kernel client probe output is for %q, want %q", probe.Client, client)
	}
	if len(probe.Gates) != len(want) {
		return Probe{}, fmt.Errorf("kernel client probe output has %d gates, want %d", len(probe.Gates), len(want))
	}
	for i, gate := range probe.Gates {
		if gate.Key != want[i] {
			return Probe{}, fmt.Errorf("kernel client probe gate %d is %q, want %q", i, gate.Key, want[i])
		}
		var valid bool
		switch gate.State {
		case Observed:
			valid = gate.Cause == ""
		case Unavailable:
			valid = slices.Contains(unavailableCauses[gate.Key], gate.Cause)
		case Unknown:
			valid = gate.Cause == CauseUnreadable
		case NotRun:
			valid = gate.Key == GateRBDControl && gate.Cause == ""
		}
		if !valid {
			return Probe{}, fmt.Errorf("kernel client probe gate %s has state %q with cause %q", gate.Key, gate.State, gate.Cause)
		}
	}
	if client == RBD && (probe.Gates[0].State == Observed) == (probe.Gates[1].State == NotRun) {
		return Probe{}, fmt.Errorf("kernel client probe ran the RBD control gate against a bus in state %q", probe.Gates[0].State)
	}
	return probe, nil
}
