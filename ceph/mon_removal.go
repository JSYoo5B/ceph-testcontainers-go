package ceph

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
)

// monitorRemovalObserveInterval spaces membership reads while a removal runs.
const monitorRemovalObserveInterval = 500 * time.Millisecond

// A removal can be acknowledged before a new map is visible. Keep the
// highest epochs seen on each side of the change, including across retries:
// an old map from before the MON joined would also omit it.
type monitorRemoval struct {
	name               string
	present, absent    uint64
	before, via, reply string
}

func (r *monitorRemoval) observe(s QuorumStatus) bool {
	if s.hasMonitor(r.name) {
		r.present = max(r.present, s.MonMapEpoch)
		return false
	}
	if !s.hasMajority() || s.MonMapEpoch <= r.present || s.MonMapEpoch < r.absent {
		return false
	}
	r.absent = s.MonMapEpoch
	return true
}

func monitorViewSummary(s QuorumStatus) string {
	names := make([]string, 0, len(s.MonMap.Mons))
	for _, m := range s.MonMap.Mons {
		names = append(names, m.Name)
	}
	return fmt.Sprintf("epoch=%d members=%v quorum=%v", s.MonMapEpoch, names, s.QuorumNames)
}

// The leader can acknowledge mon remove before proposing the new map.
// If the dead MON still votes in the old quorum, the ensuing election can
// discard that proposal. Wait for the survivors to elect without it before
// sending the command. Keep the original deadline and poll only reads.
func (dm daemonMaps) survivorQuorum(ctx context.Context, before QuorumStatus, name string) (QuorumStatus, error) {
	var elected QuorumStatus
	err := clusterutil.Poll(ctx, func() (bool, error) {
		current, err := dm.quorum(ctx)
		if err != nil {
			return false, err
		}
		if current.MonMap.FSID != before.MonMap.FSID || current.MonMapEpoch < before.MonMapEpoch ||
			current.ElectionEpoch < before.ElectionEpoch || !current.hasMajority() || slices.Contains(current.QuorumNames, name) {
			return false, fmt.Errorf("no surviving majority without mon.%s: %s", name, monitorViewSummary(current))
		}
		elected = current
		return true, nil
	})
	return elected, err
}

// removeMonitorMember sends one removal. Committing it can drop the CLI
// session. Only a newer majority map from this cluster can settle a lost
// reply. The refresh checks again before publishing any addresses.
func (dm daemonMaps) removeMonitorMember(ctx context.Context, hosts, fsid string, r *monitorRemoval) error {
	control, err := dm.conn.controlContainer(ctx)
	if err != nil {
		return err
	}
	if control == nil {
		return errControlUnavailable
	}
	command, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		var stderr bytes.Buffer
		args := []string{"ceph", "--connect-timeout", "5", "-m", hosts, "mon", "remove", r.name}
		// Only a failure to connect before dispatch allows another connection.
		out, err := reconnectCeph(command, args, func() ([]byte, error) {
			stderr.Reset()
			return commandOnceWithStderr(command, control, &stderr, args...)
		})
		if err != nil {
			r.reply = "no successful reply"
		} else {
			r.reply = fmt.Sprintf("exit=0 stdout=%q stderr=%q", nativeReason(nativeReasonLines(string(out))), nativeReason(nativeReasonLines(stderr.String())))
		}
		done <- err
	}()
	ticker := time.NewTicker(monitorRemovalObserveInterval)
	defer ticker.Stop()
	for {
		select {
		case err := <-done:
			r.via = "CLI"
			return err
		case <-ticker.C:
			status, err := dm.quorum(command)
			if err != nil || status.MonMap.FSID != fsid || !r.observe(status) {
				continue
			}
			cancel()
			_ = <-done
			r.via = "membership " + monitorViewSummary(status)
			return nil
		}
	}
}

// Read each survivor's local map through its shared socket. The topology
// lock is already held, so LocalStatus cannot be called here. These samples
// explain a disagreeing quorum_status but never authorize cleanup.
func (t monitorTopology) survivorViews(ctx context.Context, removedName, fsid string) string {
	var views []string
	for _, mon := range t.monitorsLocked() {
		name := mon.DaemonName
		if name == removedName || mon.Container == nil || t.removedMonitors[name] != nil {
			continue
		}
		if local, err := t.localMonitorStatus(ctx, name, fsid); err == nil {
			views = append(views, fmt.Sprintf("mon.%s epoch=%d members=%v quorum=%v", name, local.MonMapEpoch, local.Members, local.QuorumNames))
			continue
		}
		views = append(views, "mon."+name+" unavailable")
	}
	return strings.Join(views, ", ")
}

// removeMonitor implements MonitorContainer.Remove, which documents the behavior. The caller
// checks the handle under the topology lock.
func (c *Container) removeMonitor(ctx context.Context, handle *MonitorContainer) error {
	if err := c.lockTopologyStep(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if err := c.monitorTopology().retireMonitor(ctx, handle); err != nil {
		return err
	}
	c.disarmClock(handle.DaemonName)
	return nil
}

// retireMonitor kills the MON of handle while a majority quorum survives
// without it, removes it from the native membership, terminates its container,
// refreshes the monitor configuration of the survivors and drops it from the
// membership. The caller holds c.mu and has admitted the call.
func (t monitorTopology) retireMonitor(ctx context.Context, handle *MonitorContainer) error {
	name := handle.DaemonName
	mon, err := t.currentMonitor(handle)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, t.settings.startupTimeout)
	defer cancel()
	var status QuorumStatus
	if err := clusterutil.Poll(ctx, func() (bool, error) {
		current, err := daemonMaps{t.conn}.quorum(ctx)
		if err != nil {
			return false, err
		}
		if len(current.MonMap.Mons) == 0 {
			return false, errors.New("native monitor membership map is empty")
		}
		if current.MonMapEpoch == 0 || current.MonMap.FSID == "" {
			return false, errors.New("native monitor membership lacks its epoch or FSID")
		}
		status = current
		return true, nil
	}); err != nil {
		return fmt.Errorf("inspect monitor %s membership before removal: %w", name, err)
	}
	removal := t.removedMonitors[name]
	dispatch := status.hasMonitor(name) && (removal == nil || removal.absent == 0)
	if dispatch {
		if t.settings.zones.stretch() {
			membership, err := readStretchMonMap(ctx, t.conn)
			if err != nil {
				return err
			}
			if err := membership.checkRemoval(name); err != nil {
				return err
			}
		}
		if _, safe := status.quorumWithout(name); !safe {
			return invalidRequest("removing this monitor would lose quorum; add a replacement first")
		}
	}
	if t.fenceNative != nil && mon.Container != nil {
		if err := t.fenceNative(ctx, mon.GetContainerID()); err != nil {
			return fmt.Errorf("settle monitor %s native commands: %w", name, err)
		}
	}
	// Stop the MON before it leaves the membership, as Ceph's manual removal
	// procedure does. Committing the removal renumbers the survivors' ranks,
	// and each of them then drops every client session. A warm client hunts
	// again from a monmap that still lists the removed MON. If that MON still
	// runs, it can authenticate the client and go away before the session is
	// ready: the client keeps it as its session, its messenger retries the
	// gone address forever, and the keepalive timeout, which needs the
	// session's features, never fires. A killed MON authenticates nobody, so
	// the client settles on a survivor. The surviving majority was checked
	// above and elects without it.
	if mon.Container != nil {
		if err := t.killMonitor(ctx, mon.Container); err != nil {
			return fmt.Errorf("stop monitor %s before its removal: %w", name, err)
		}
	}
	if removal == nil {
		removal = &monitorRemoval{name: name, before: monitorViewSummary(status), via: "preflight", reply: "not sent"}
	}
	removal.observe(status)
	if dispatch {
		status, err = (daemonMaps{t.conn}).survivorQuorum(ctx, status, name)
		if err != nil {
			return fmt.Errorf("wait for quorum after stopping monitor %s: %w", name, err)
		}
		removal.observe(status)
	}
	if dispatch && status.hasMonitor(name) {
		// The removed MON no longer runs; the CLI hunts only the survivors.
		survivors := status.withoutMonitor(name)
		hosts, err := monitorBootstrapAddresses(survivors)
		if err != nil {
			return fmt.Errorf("select surviving monitors before removing %s: %w", name, err)
		}
		removal.before = monitorViewSummary(status)
		if err := (daemonMaps{t.conn}).removeMonitorMember(ctx, hosts, status.MonMap.FSID, removal); err != nil {
			return fmt.Errorf("remove monitor %s from native membership: %w", name, err)
		}
	}
	// An election can discard an acknowledged proposal. Only a fresh
	// Remove may try again, and only until a majority confirms absence.
	// After that the same name may belong to another MON.
	if t.removedMonitors == nil {
		t.removedMonitors = make(map[string]*monitorRemoval)
	}
	t.removedMonitors[name] = removal
	// A failed AddMonitor can own a descriptor before any container or map
	// member exists. Membership can also be gone after a previous removal
	// succeeded but Docker cleanup failed. Neither case changes quorum.
	if mon.Container != nil {
		if err := mon.Terminate(ctx); !onlyMissingHostResource(err) {
			return fmt.Errorf("terminate removed monitor %s container: %w", name, classifyDispatched(ctx, err))
		}
	}
	// Removing a MON can elect a new leader after the membership command has
	// committed. Keep cleanup ownership until a fresh native view confirms the
	// remaining quorum and the control client's bootstrap addresses are copied.
	if err := t.refreshMonitorConfigAfterRemoval(ctx, name); err != nil {
		return fmt.Errorf("refresh control configuration after removing monitor %s: %w", name, err)
	}
	// A removed MON never comes back on its store: the record is released
	// once nothing mounts the volume, and kept with the handle for a retry
	// while that is uncertain. A later MON of the same name gets a new store.
	if err := t.monStores.Retire(ctx, name); err != nil {
		return fmt.Errorf("release the store of removed monitor %s: %w", name, err)
	}
	delete(t.removedMonitors, name)
	// MON a is the embedded first container until a replacement moved it
	// into the roster (replaceMonitor).
	if t.roster.monitor(name) == mon {
		t.roster.dropMonitor(name)
	} else if name == "a" {
		t.markFirstMonitorTerminated()
	}
	return nil
}
