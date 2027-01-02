package ceph

import (
	"context"
	"fmt"
)

// A block-device OSD runs on a host device that the caller lends to the
// cluster. This comment is the one description of who owns what, and under
// which lock; the other osd_device files and osd_block_device.go refer to it.
//
// Ownership. The caller owns the lease: the backing file, the loop and
// device-mapper chain on it, its identity checks and its release. It keeps the
// whole chain until judgeDeviceChain reports clear. The cluster owns only a
// claim, a record in its claim table that one of its OSDs may hold the device.
// Nothing in package ceph releases, shortens or hands over the lease, and no
// result of it, success or failure, tells the caller to release the chain
// except that clear. A dropped claim says only that no container of this
// cluster can hold the device any more.
//
// Locks. Container.mu guards the claim table, which has no mutex of its own.
// addBlockDeviceOSD takes the topology lock and keeps it through the
// registration, the launch and the wait for the OSD, as AddOSD does. The
// release paths (the removal of an OSD and Terminate) hold it too. The one
// state shared without it is the creation one-shot of the launch recipe, an
// atomic. The caller's evidence about its chain may block on /proc and the
// kernel, so judgeDeviceChain collects it before it takes the lock.

// checkBlockDeviceOSD validates the default placement and storage before
// either the backend attachment or a native registration is spent.
func (o options) checkBlockDeviceOSD() error {
	if err := o.zones.checkOSDZone(""); err != nil {
		return err
	}
	if o.objectStore() != OSDBlueStore {
		return invalidRequest("a block device needs the BlueStore object store")
	}
	if o.osdCapacity != 0 {
		return invalidRequest("bounded filesystem storage cannot use an external block device")
	}
	if o.osdVolumeStorage || o.osdMemorySize != 0 {
		return invalidRequest("a block device cannot be combined with OSD volume storage")
	}
	return nil
}

// addBlockDeviceOSD adds an OSD whose BlueStore main device is the caller's
// device-mapper node, in the cluster's default placement and essential image,
// and waits for it as AddOSD does. An OSD returned with an error is tracked for
// cleanup, and its claim follows the claim table's rules; see osdDeviceClaims.
func (c *Container) addBlockDeviceOSD(ctx context.Context, device osdBlockDevice, lease string) (*OSDContainer, error) {
	if err := c.settings.checkBlockDeviceOSD(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	plan, err := composeOSDOptions(nil)
	if err != nil {
		return nil, err
	}
	config, err := normalizeOSDConfig(resolveOSDDefaults(c.settings, plan.placement))
	if err != nil {
		return nil, err
	}
	if err := c.lockTopologyStep(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	launch, err := c.osdFleet().registerBlockDeviceOSD(ctx, config, c.settings.essentialImage, device, lease)
	if err != nil {
		return launch.osd, err
	}
	return launch.osd, c.osdFleet().bringUpOSD(ctx, launch, nil)
}

// judgeDeviceChain collects the lease owner's evidence without the lock, then
// reads the claim table under the topology lock and joins the two with
// judgeChainRelease. It works on a terminated cluster too: Terminate settles the claims and leaves the table
// readable. A lock that cannot be taken before ctx ends retains the chain.
func (c *Container) judgeDeviceChain(ctx context.Context, device osdBlockDevice, lease string, owner osdChainLeaseOwner) osdChainVerdict {
	ev, evErr := collectChainEvidence(ctx, owner, lease)
	if err := c.lockTopology(ctx); err != nil {
		return osdChainVerdict{outcome: osdChainRetainUnknown, detail: fmt.Sprintf("claim table not read: %v", err)}
	}
	ex := c.fleet.deviceClaims.exclusionOf(lease, device)
	c.mu.Unlock()
	return judgeChainRelease(ex, ev, evErr, lease, device)
}

// osdChainOutcomeNames are the names internal/faulthook reports.
var osdChainOutcomeNames = map[osdChainOutcome]string{
	osdChainRetainUnknown:  "retain-unknown",
	osdChainRetainClaim:    "retain-claim",
	osdChainRetainIdentity: "retain-identity",
	osdChainRetainBusy:     "retain-busy",
	osdChainClear:          "clear",
}
