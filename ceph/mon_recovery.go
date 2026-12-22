package ceph

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/monstore"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
)

// DetachedMonitors owns a single coordinated outage of the cluster's MONs.
// Use Monitors for exclusive store access and Reopen for the whole group.
type DetachedMonitors struct {
	detachedMonitorsLabel
	members   []*DetachedMonitor
	prepared  map[*DetachedOSD]osdStoreIdentity
	keyDigest [sha256.Size]byte
	monmap    []byte
}

// Promote Format to both values and pointers without copying the handle.
type detachedMonitorsLabel struct{}

// Format prints only the handle type to keep keyrings out of logs.
func (detachedMonitorsLabel) Format(f fmt.State, _ rune) {
	_, _ = io.WriteString(f, "DetachedMonitors")
}

// Monitors returns a snapshot of the retained handles in name order.
//
//purpose:handoff
func (g *DetachedMonitors) Monitors() []*DetachedMonitor { return slices.Clone(g.members) }

// DetachMonitors stops every volume-backed MON without removing membership.
// Capture the live monmap and credentials needed for rebuild first. The CLI
// will be unavailable until Reopen. On partial removal terminate the cluster.
// Detached OSDs stay detached.
//
//purpose:condition,lifetime
func (c *Container) DetachMonitors(ctx context.Context) (*DetachedMonitors, error) {
	return c.detachMonitors(ctx, nil)
}

// DetachMonitorsForRecovery checks each supplied detached OSD against live
// quorum before stopping the MONs as in DetachMonitors. Save maps and keys
// first. Only these handles can open OSD tools through the returned group.
// Terminate the cluster after partial detach.
//
//purpose:condition,lifetime
func (c *Container) DetachMonitorsForRecovery(ctx context.Context, stores ...*DetachedOSD) (*DetachedMonitors, error) {
	if len(stores) == 0 {
		return nil, invalidRequest("recovery needs detached OSDs")
	}
	return c.detachMonitors(ctx, stores)
}

func (c *Container) detachMonitors(ctx context.Context, stores []*DetachedOSD) (*DetachedMonitors, error) {
	if err := c.lockTopologyStep(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	t := c.monitorTopology()
	mons := t.monitorsLocked()
	if !c.settings.monitorVolume || len(mons) == 0 || len(t.detachedMonitorHandles()) != 0 {
		return nil, invalidRequest("coordinated detach needs all monitors on attached volumes")
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	key, monmap, err := c.monitorReplacementMaterial(ctx)
	if err != nil {
		return nil, err
	}
	status, err := (daemonMaps{c.conn()}).quorum(ctx)
	if err != nil {
		return nil, err
	}
	fsid, err := (osdMap{c.conn()}).fsid(ctx)
	if err != nil {
		return nil, err
	}
	if fsid != status.MonMap.FSID || !status.hasMajority() || len(mons) != len(status.MonMap.Mons) || clientKey(key, "mon.") == "" || len(monmap) == 0 {
		return nil, invalidRequest("incomplete MON recovery material or membership")
	}
	if _, err := monitorBootstrapAddresses(status); err != nil {
		return nil, err
	}
	g := &DetachedMonitors{keyDigest: sha256.Sum256([]byte(clientKey(key, "mon."))), monmap: monmap}
	g.prepared = make(map[*DetachedOSD]osdStoreIdentity, len(stores))
	for _, d := range stores {
		if d == nil || d.cluster != c || d.fsid != fsid {
			return nil, invalidRequest("foreign recovery OSD")
		}
		if _, ok := g.prepared[d]; ok {
			return nil, invalidRequest("duplicate recovery OSD")
		}
		if err := c.osdFleet().checkReopenable(d); err != nil {
			return nil, err
		}
		if err := c.osdFleet().reopenPreflight(ctx, d); err != nil {
			return nil, err
		}
		g.prepared[d] = d.store
	}
	for _, m := range mons {
		name := m.DaemonName
		store := c.monStores.Store(name)
		i := slices.IndexFunc(status.MonMap.Mons, func(member quorumMember) bool { return member.Name == name })
		if i < 0 || store == nil || store.Phase != monstore.Bound || store.Endpoint == nil || store.Attachment == nil || store.Attachment.RemoveRequested || m.Container == nil || store.Attachment.ID != m.GetContainerID() {
			return nil, invalidRequest("monitor %s lacks a current bound store or membership", name)
		}
		g.members = append(g.members, &DetachedMonitor{group: g, cluster: c, name: name, image: m.image, fsid: fsid, member: status.MonMap.Mons[i], store: store, source: m})
	}
	for _, d := range g.members {
		t.recordDetachedMonitor(d)
	}
	for _, d := range g.members {
		if err := c.stopRetainedMonitor(ctx, d, true); err != nil {
			return g, err
		}
	}
	return g, nil
}

// checkGroup verifies the entire generation while the caller holds c.mu.
func (g *DetachedMonitors) checkGroup(c *Container, requireClosed bool) error {
	if requireClosed {
		for d := range g.prepared {
			if d.offlineTool != nil {
				return invalidRequest("close recovery OSD tools first")
			}
		}
	}
	for _, d := range g.members {
		if d.group != g || (requireClosed && d.tool != nil) {
			return invalidRequest("monitor %s has a stale group or outstanding tool", d.name)
		}
		if err := c.currentDetachedMonitor(d); err != nil {
			return err
		}
	}
	return nil
}

// Reopen validates all stores, starts retained generations at their original
// addresses and waits for every member to join the original cluster. Close
// all tools first. A validation failure permits repair after tool cleanup.
// After partial startup terminate the cluster. OSD and manager recovery and
// restoration of lost configuration remain explicit test steps.
//
//purpose:condition,lifetime
func (g *DetachedMonitors) Reopen(ctx context.Context) error {
	if g == nil || len(g.members) == 0 {
		return invalidRequest("Reopen needs detached monitors")
	}
	c := g.members[0].cluster
	if err := c.lockTopologyStep(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if err := g.checkGroup(c, true); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	config, err := monitorJoinConfig(c.bootstrap.rawConfig())
	if err != nil {
		return err
	}
	for _, d := range g.members {
		if err := d.validateRecoveryStore(ctx); err != nil {
			return fmt.Errorf("validate mon.%s: %w", d.name, err)
		}
	}
	for _, d := range g.members {
		join := monitorJoin{name: d.name, config: config, monmap: g.monmap}
		if _, err := d.startRetained(ctx, join, d.image); err != nil {
			return err
		}
	}
	var status QuorumStatus
	if err := clusterutil.Poll(ctx, func() (bool, error) {
		var err error
		status, err = (daemonMaps{c.conn()}).quorum(ctx)
		return err == nil && len(status.QuorumNames) == len(g.members), err
	}); err != nil {
		return fmt.Errorf("wait for recovered MON quorum: %w", err)
	}
	if len(status.MonMap.Mons) != len(g.members) {
		return invalidRequest("recovered MON membership changed")
	}
	for _, d := range g.members {
		if err := d.checkMonmap(status); err != nil {
			return err
		}
		if !slices.Contains(status.QuorumNames, d.name) {
			return invalidRequest("missing quorum member %s", d.name)
		}
	}
	return c.monitorTopology().refreshMonitorConfig(ctx)
}

// A newly rebuilt database carries the supplied map under mkfs until
// first startup. An existing store uses the last committed monmap.
const recoveryStoreCheck = `set -eu
cd /store
test -d store.db && test ! -L store.db || exit 1
test -f keyring && test ! -L keyring || exit 2
if test -e kv_backend || test -L kv_backend; then
 test -f kv_backend && test ! -L kv_backend && test "$(cat kv_backend)" = rocksdb || exit 3
fi
if ceph-kvstore-tool rocksdb store.db exists monmap last_committed >/dev/null; then
 ceph-monstore-tool /store get monmap -- --out /tmp/map >/dev/null
else
 ceph-kvstore-tool rocksdb store.db get mkfs monmap out /tmp/map >/dev/null
fi
cat /tmp/map`

func (d *DetachedMonitor) validateRecoveryStore(ctx context.Context) (err error) {
	tool, err := d.attachTool(ctx, d.image, offlineWorkspace{})
	if tool != nil {
		defer func() { err = errors.Join(err, tool.closeLocked(context.WithoutCancel(ctx))) }()
	}
	if err != nil {
		return err
	}
	run := func(args ...string) ([]byte, error) {
		// Successful offline store reads can emit tens of KiB of RocksDB
		// diagnostics. Bound them separately from the binary monmap.
		r, err := tool.tool.run(ctx, NativeCommand{Argv: args, Timeout: time.Minute, MaxStdout: 1 << 20, MaxStderr: 1 << 20})
		if err != nil {
			return nil, err
		}
		if !r.Complete() || r.ExitCode != 0 {
			return nil, invalidRequest("MON store inspection failed (exit %d)", r.ExitCode)
		}
		return r.Stdout, nil
	}
	data, err := run("sh", "-ec", recoveryStoreCheck)
	if err != nil {
		return err
	}
	if !bytes.Equal(data, d.group.monmap) {
		return invalidRequest("store does not contain the captured monmap")
	}
	key, err := run("cat", "/store/keyring")
	if err != nil {
		return err
	}
	keys := clusterutil.KeyringKeys(key, "mon.")
	if len(keys) != 1 || sha256.Sum256([]byte(keys[0].Value)) != d.group.keyDigest {
		return invalidRequest("MON keyring mismatch")
	}
	return nil
}
