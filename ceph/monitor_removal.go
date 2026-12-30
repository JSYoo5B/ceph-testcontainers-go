package ceph

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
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
		return invalidRequest("ceph control container is unavailable")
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
		result, err := supervised.Command(ctx, t.conn.cliContainer(), "monitor removal status", monitorQuorumProcessTimeout,
			adminSocketStdoutLimit, adminSocketStderrLimit, "ceph", "--admin-daemon", adminSocketPath("mon."+name), "mon_status")
		if err == nil && result.ExitCode == 0 {
			if local, err := decodeMonitorLocalStatus(result.Stdout, name, fsid); err == nil {
				views = append(views, fmt.Sprintf("mon.%s epoch=%d members=%v quorum=%v", name, local.MonMapEpoch, local.Members, local.QuorumNames))
				continue
			}
		}
		views = append(views, "mon."+name+" unavailable")
	}
	return strings.Join(views, ", ")
}
