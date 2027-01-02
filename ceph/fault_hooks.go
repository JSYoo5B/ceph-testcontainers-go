package ceph

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/dockerbridge"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/hookreg"
	dockernetwork "github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
)

// faultHooks gives internal/faulthook the fault registry and the private
// cluster helpers that fault operations need. Its methods are exported only
// so that internal/faulthook can call them through an interface; the type
// itself is unexported and never appears in a public package.
type faultHooks struct{}

func init() {
	hookreg.Fault = faultHooks{}
}

// faultKindNames are the kinds that internal/faulthook names. The phase,
// overlap refusal and Terminate message of each stay fixed in faultKinds.
var faultKindNames = map[string]faultKind{
	"BlockIO":             faultBlockIO,
	"NetworkProfile":      faultNetworkProfile,
	"NetworkInterruption": faultNetworkInterruption,
	"ContainerPause":      faultContainerPause,
	"CPULimit":            faultCPULimit,
	"IOLimit":             faultIOLimit,
	"MemoryLimit":         faultMemoryLimit,
	"ClockOffset":         faultClockOffset,
}

var errFaultToken = errors.New("fault registry token is not one that a cluster issued")

// Reserve reserves key for a fault of kind. The caller holds the cluster
// mutex and has refused a closed cluster. A refusal may return the previous
// handle, which still needs its undo.
func (faultHooks) Reserve(ctx context.Context, c *Container, kind, key string) (any, any, error) {
	k, ok := faultKindNames[kind]
	if !ok {
		return nil, nil, invalidRequest("unknown fault kind %q", kind)
	}
	token, previous, err := c.faults.reserve(ctx, k, key)
	if err != nil {
		return nil, previous, err
	}
	return token, nil, nil
}

// Settle records handle for a reservation, or ends it when handle is nil,
// and reports whether Terminate has started. The caller holds the mutex.
func (faultHooks) Settle(c *Container, token any, network string, handle any, undo func(context.Context) error, complete func(context.Context) (bool, error)) (bool, error) {
	entry, ok := token.(*faultEntry)
	if !ok || entry == nil {
		return false, errFaultToken
	}
	c.faults.settle(entry, network, handle, undo, complete)
	return c.closed, nil
}

// Release forgets the fault of token while its key still maps to it. The
// caller holds the mutex.
func (faultHooks) Release(c *Container, token any) bool {
	entry, _ := token.(*faultEntry)
	return c.faults.release(entry)
}

// WithTopology runs fn with the cluster mutex held, unless ctx ends first.
func (faultHooks) WithTopology(ctx context.Context, c *Container, fn func() error) error {
	if err := c.lockTopology(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	return fn()
}

// WithTopologyNoContext runs fn with the cluster mutex held, waiting for it
// without a context. Only finalization uses it: settling a network delay
// reservation and releasing a lease must record or free what the fault owns
// even after the caller's context ended.
func (faultHooks) WithTopologyNoContext(c *Container, fn func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	fn()
}

// Closed reports a terminated cluster. The caller holds the mutex.
func (faultHooks) Closed(c *Container) bool { return c.closed }

// Owns reports a container of the cluster's own daemons or its feature
// client. The wait for the feature client's publication ends with ctx, and
// its error leaves ownership undetermined. The caller holds the mutex.
func (faultHooks) Owns(ctx context.Context, c *Container, id string) (bool, error) {
	return c.monitorTopology().ownsNativeTarget(ctx, id)
}

// ClockTarget resolves a container ID to an owned MON and reports whether
// it is armed for clock offsets. The caller holds the mutex.
func (faultHooks) ClockTarget(c *Container, id string) (daemon string, armed, owned bool) {
	return c.clockTarget(id)
}

// ClockFiles are the container paths of an armed daemon's interposer and of
// its owned timestamp file.
func (faultHooks) ClockFiles() (interposer, offset string) {
	return clockInterposerPath, clockOffsetPath
}

// OwnedLabel labels a helper container as owned by the cluster, so that
// Terminate removes it when it leaked.
func (faultHooks) OwnedLabel(c *Container) testcontainers.CustomizeRequestOption {
	return c.startup.ownedLabel()
}

// Control returns the container that runs the control CLI.
func (faultHooks) Control(ctx context.Context, c *Container) (testcontainers.Container, error) {
	return c.conn().controlContainer(ctx)
}

// CLI runs a Ceph CLI command with the admin identity.
func (faultHooks) CLI(ctx context.Context, c *Container, args ...string) ([]byte, error) {
	return c.conn().ceph(ctx, args...)
}

// PoolPolicyReady refuses a terminated cluster or one without a control
// container. The caller holds the mutex.
func (faultHooks) PoolPolicyReady(c *Container) error { return c.poolPolicyReady() }

// PoolState reads one pool. The caller holds the mutex.
func (faultHooks) PoolState(ctx context.Context, c *Container, name string) (PoolState, error) {
	return poolCatalog{c.conn()}.state(ctx, name)
}

// CheckPoolID refuses a pool that was replaced since expected was read.
func (faultHooks) CheckPoolID(ctx context.Context, c *Container, expected PoolState) error {
	return poolCatalog{c.conn()}.checkID(ctx, expected)
}

// OwnedOSD reports an OSD that the cluster owns and has not purged. The
// caller holds the mutex.
func (faultHooks) OwnedOSD(c *Container, id int) bool {
	osd := c.fleet.osdHandles.get(id)
	return osd != nil && !osd.purged
}

// BlueStore reports BlueStore OSDs.
func (faultHooks) BlueStore(c *Container) bool { return c.settings.objectStore() == OSDBlueStore }

// OSDIOStore admits the actual owned handle, not caller-editable ID fields.
// The fault hook caller holds Container.mu through WithTopology.
func (faultHooks) OSDIOStore(c *Container, osd *OSDContainer) (string, error) {
	if osd == nil || osd.Container == nil || osd.owner != c || c.fleet.osdHandles.get(osd.ID) != osd || osd.purged || osd.removing || osd.detaching || osd.released {
		return "", invalidRequest("an I/O limit needs an owned, attached OSD")
	}
	if c.settings.objectStore() != OSDBlueStore {
		return "", invalidRequest("a MemStore OSD has no block I/O to limit")
	}
	return fmt.Sprintf("/var/lib/ceph/osd/ceph-%d/block", osd.ID), nil
}

// StartupTimeout bounds one fixture operation.
func (faultHooks) StartupTimeout(c *Container) time.Duration { return c.settings.startupTimeout }

// Terminated returns the error of a fault that Terminate overtook and the
// error of an operation on a terminated cluster.
func (faultHooks) Terminated() (native, cluster error) {
	return errNativeTerminated, errClusterTerminated
}

// ClassifyDocker classifies a failed Docker call.
func (faultHooks) ClassifyDocker(ctx context.Context, err error) error {
	return classifyDocker(ctx, err)
}

// NativeFailure describes a native command that exited nonzero.
func (faultHooks) NativeFailure(program string, code int, stdout, stderr []byte) error {
	return nativeFailure(program, code, stdout, stderr)
}

// OnlyMissingHostResource reports an error that only says a container or
// network is already gone.
func (faultHooks) OnlyMissingHostResource(err error) bool { return onlyMissingHostResource(err) }

// ZoneRouter returns the router of zone and the bridge of plane once every
// container on every configured plane's bridge is a router or a completely enrolled member.
func (faultHooks) ZoneRouter(ctx context.Context, c *Container, zone string, plane NetworkPlane) (testcontainers.Container, string, error) {
	return c.boundary.router(ctx, zone, plane)
}

// CheckBlockDeviceOSD checks the default placement and storage before reservation.
func (faultHooks) CheckBlockDeviceOSD(c *Container) error { return c.settings.checkBlockDeviceOSD() }

// AddBlockDeviceOSD adds an OSD on the caller's device-mapper node under the
// caller's lease token (addBlockDeviceOSD). The caller owns the chain.
func (faultHooks) AddBlockDeviceOSD(ctx context.Context, c *Container, hostPath string, major, minor uint32, sizeBytes int64, lease string) (*OSDContainer, error) {
	return c.addBlockDeviceOSD(ctx, osdBlockDevice{hostPath: hostPath, major: major, minor: minor, sizeBytes: sizeBytes}, lease)
}

// JudgeDeviceChain joins the claim table and the owner's evidence for one
// lease (judgeDeviceChain). The evidence function returns what the owner
// observed: the lease and device it saw, and the daemon-stopped,
// borrows-closed and scan-complete facts as 0 (unknown), 1 (no) or 2 (yes).
// The result names the outcome; only "clear" raises no objection.
func (faultHooks) JudgeDeviceChain(ctx context.Context, c *Container, hostPath string, major, minor uint32, sizeBytes int64, lease string,
	evidence func(context.Context) (lease, hostPath string, major, minor uint32, sizeBytes int64, facts [3]uint8, openers int, err error)) (outcome, detail string) {
	device := osdBlockDevice{hostPath: hostPath, major: major, minor: minor, sizeBytes: sizeBytes}
	var owner osdChainLeaseOwner
	if evidence != nil {
		owner = osdChainOwnerFunc(func(ctx context.Context, _ string) (osdChainEvidence, error) {
			l, p, ma, mi, size, facts, openers, err := evidence(ctx)
			if err != nil {
				return osdChainEvidence{}, err
			}
			for _, f := range facts {
				if f > uint8(osdChainYes) {
					return osdChainEvidence{}, errors.New("chain fact out of range")
				}
			}
			return osdChainEvidence{lease: l, device: osdBlockDevice{hostPath: p, major: ma, minor: mi, sizeBytes: size},
				daemonStopped: osdChainFact(facts[0]), borrowsClosed: osdChainFact(facts[1]), scanComplete: osdChainFact(facts[2]), openers: openers}, nil
		})
	}
	v := c.judgeDeviceChain(ctx, device, lease, owner)
	return osdChainOutcomeNames[v.outcome], v.detail
}

// ZoneTargets takes a Docker-only snapshot under the topology lock. Only
// containers from this cluster's daemon roster can become process targets.
// The caller holds Container.mu.
func (faultHooks) ZoneTargets(ctx context.Context, c *Container, zone string, site, mirrorTargets bool) (ZoneLayout, string, []testcontainers.Container, error) {
	if c.closed {
		return ZoneLayout{}, "", nil, errClusterTerminated
	}
	b := c.boundary
	var layout ZoneLayout
	var image string
	if !site {
		if b == nil || !b.settings.declares(zone) {
			return ZoneLayout{}, "", nil, invalidRequest("undeclared zone %q", zone)
		}
		var err error
		layout, err = b.layout(ctx)
		if err != nil {
			return ZoneLayout{}, "", nil, err
		}
		if len(layout.Unzoned) != 0 {
			return ZoneLayout{}, "", nil, invalidRequest("incomplete zone enrollment: %v", layout.Unzoned)
		}
		image = b.settings.helperImage
	}
	roster := map[string]testcontainers.Container{}
	monitors := map[string]bool{}
	add := func(role, _ string, ctr testcontainers.Container) {
		if mirrorTargets && role == "rgw" {
			return
		}
		if ctr != nil {
			id := ctr.GetContainerID()
			roster[id] = ctr
			monitors[id] = role == "mon"
		}
	}
	topology := c.monitorTopology()
	topology.diagnosticDaemons(false, add)
	topology.diagnosticServices(add)
	for _, osd := range c.fleet.osdHandles.each() {
		if !osd.purged {
			add("", "", osd.Container)
		}
	}
	// Mirror clients initiate sessions to native Ceph endpoints. Other
	// mirror clients and gateways are never servers for those sessions.
	if !mirrorTargets {
		r := residents(c)
		if err := clusterutil.LockMutex(ctx, &r.Mutex); err != nil {
			return ZoneLayout{}, "", nil, err
		}
		maps.Copy(roster, r.daemons)
		r.Unlock()
	}
	selected := map[string]bool{}
	for _, z := range layout.Zones {
		if z.Name == zone {
			for _, m := range z.Members {
				selected[m.ContainerID] = true
			}
		}
	}
	var targets []testcontainers.Container
	// Undo runs in reverse. Restore every MON before dynamic addresses.
	ids := slices.Sorted(maps.Keys(roster))
	for _, mon := range []bool{false, true} {
		for _, id := range ids {
			if (site || selected[id]) && monitors[id] == mon {
				targets = append(targets, roster[id])
			}
		}
	}
	return layout, image, targets, nil
}

// EnrollZone repairs the route graph for a restarted daemon without Ceph CLI access.
func (faultHooks) EnrollZone(ctx context.Context, c *Container, ctr testcontainers.Container) error {
	if err := c.boundary.enrollID(ctx, ctr.GetContainerID(), false); err != nil {
		return err
	}
	r := residents(c)
	if err := clusterutil.LockMutex(ctx, &r.Mutex); err != nil {
		return err
	}
	defer r.Unlock()
	for b := range r.peers[ctr.GetContainerID()] {
		if err := b.enrollID(ctx, ctr.GetContainerID(), true); err != nil {
			return err
		}
	}
	return nil
}

// CheckZoneCrash protects outstanding instance faults and captures the
// restart preparation before another endpoint can displace the enrollment.
// The caller holds Container.mu.
func (faultHooks) CheckZoneCrash(ctx context.Context, c *Container, id string) (func(ctx context.Context, verify bool) error, error) {
	name, found, err := c.faults.openInstanceFault(ctx, id)
	if err != nil {
		return nil, err
	}
	if found {
		return nil, invalidRequest("restore the %s before crashing container %s", name, id)
	}
	b := c.boundary
	network := c.staticFacts().NetworkName
	var address netip.Addr
	if b == nil {
		mon := false
		c.monitorTopology().diagnosticDaemons(false, func(role, _ string, ctr testcontainers.Container) {
			if role == "mon" && ctr != nil && ctr.GetContainerID() == id {
				mon = true
			}
		})
		if !mon {
			return nil, nil
		}
	} else {
		if err := clusterutil.LockMutex(ctx, &b.mu); err != nil {
			return nil, err
		}
		defer b.mu.Unlock()
		m := b.enrolled[id]
		if m == nil {
			return nil, invalidRequest("lost zone enrollment for %s", id)
		}
		if !strings.HasPrefix(m.endpoint.name, "mon.") {
			return nil, nil
		}
		address = m.endpoint.addrs[PublicNetworkPlane]
	}
	check := func(_ networkLinkClient, running bool, ep *dockernetwork.EndpointSettings) error {
		if !running || ep == nil || !ep.IPAddress.Is4() || address.IsValid() && ep.IPAddress != address {
			return fmt.Errorf("MON no longer running at %s", address)
		}
		return nil
	}
	endpoint, err := monitorEndpoint(ctx, id, network, check)
	if err != nil {
		return nil, err
	}
	address = endpoint.IPAddress
	recorded := dockerbridge.RestoreEndpoint(endpoint)
	var pending bool
	return func(ctx context.Context, verify bool) error {
		if verify {
			// A retry after an uncertain start can find the container already running.
			_, err := monitorEndpoint(ctx, id, network, check)
			return err
		}
		return pinMonitorEndpoint(ctx, id, network, recorded, &pending)
	}, nil
}
