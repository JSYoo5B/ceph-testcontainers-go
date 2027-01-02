package ceph

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

// MonitorLocalStatus is one monitor's view at the time of mon_status.
// Generation identifies the container and its start, and is opaque.
// Members lists native monmap names indexed by rank. QuorumNames resolves
// the ranks this monitor reports against that same map. A non-nil empty
// list means the monitor explicitly reported no quorum.
type MonitorLocalStatus struct {
	FSID          string
	Name          string
	Generation    string
	State         string
	ElectionEpoch uint64
	MonMapEpoch   uint64
	Members       []string
	QuorumNames   []string
}

// LocalStatus reads mon_status from this monitor's admin socket under the
// earlier of the caller's deadline and the cluster startup timeout. It
// needs no quorum. A stale handle, unavailable monitor, generation change,
// wrong responder or incomplete report returns an error and no sample.
// A single local view can reflect an election in progress. Neither an
// empty quorum here nor a failed read establishes a cluster-wide outage.
// Compare repeated samples from independent peers and check client outcomes
// separately. A restart between calls changes Generation.
//
//purpose:observation
func (m *MonitorContainer) LocalStatus(ctx context.Context) (MonitorLocalStatus, error) {
	const op = "MonitorContainer.LocalStatus"
	c, err := m.cluster(op)
	if err != nil {
		return MonitorLocalStatus{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	fsid, err := c.watchOriginalFSID(ctx, op)
	if err != nil {
		return MonitorLocalStatus{}, err
	}
	before, err := c.runningDaemonIdentity(ctx, m)
	if err != nil {
		return MonitorLocalStatus{}, err
	}
	data, err := m.AdminSocket(ctx, "mon_status")
	if err != nil {
		return MonitorLocalStatus{}, err
	}
	status, err := decodeMonitorLocalStatus(data, m.DaemonName, fsid)
	if err != nil {
		return MonitorLocalStatus{}, err
	}
	after, err := c.runningDaemonIdentity(ctx, m)
	if errors.Is(err, errDaemonNotRunning) {
		return MonitorLocalStatus{}, fmt.Errorf("monitor stopped during mon_status: %w", ErrSampleChanged)
	}
	if err != nil {
		return MonitorLocalStatus{}, err
	}
	if err := ctx.Err(); err != nil {
		return MonitorLocalStatus{}, err
	}
	if before == "" || before != after {
		return MonitorLocalStatus{}, fmt.Errorf("monitor generation changed during mon_status: %w", ErrSampleChanged)
	}
	status.Generation = before
	return status, nil
}

// localMonitorStatus reads the shared socket through the control container.
// The caller holds the topology lock, so it cannot call LocalStatus.
func (t monitorTopology) localMonitorStatus(ctx context.Context, name, fsid string) (MonitorLocalStatus, error) {
	control := t.conn.cliContainer()
	if err := admitControl(ctx, control); err != nil {
		return MonitorLocalStatus{}, err
	}
	result, err := supervised.Command(ctx, control, "monitor local status", monitorQuorumProcessTimeout,
		adminSocketStdoutLimit, adminSocketStderrLimit, "ceph", "--admin-daemon", adminSocketPath("mon."+name), "mon_status")
	if err != nil {
		return MonitorLocalStatus{}, err
	}
	if result.ExitCode != 0 {
		return MonitorLocalStatus{}, fmt.Errorf("mon_status: %w", nativeFailure("ceph", result.ExitCode, result.Stdout, result.Stderr))
	}
	return decodeMonitorLocalStatus(result.Stdout, name, fsid)
}

func decodeMonitorLocalStatus(data []byte, name, fsid string) (MonitorLocalStatus, error) {
	var native struct {
		Name          string  `json:"name"`
		Rank          *int    `json:"rank"`
		State         string  `json:"state"`
		ElectionEpoch *uint64 `json:"election_epoch"`
		Quorum        []int   `json:"quorum"`
		MonMap        struct {
			FSID  string  `json:"fsid"`
			Epoch *uint64 `json:"epoch"`
			Mons  []struct {
				Name string `json:"name"`
				Rank *int   `json:"rank"`
			} `json:"mons"`
		} `json:"monmap"`
	}
	if err := decodeNativeReport(data, &native); err != nil {
		return MonitorLocalStatus{}, err
	}
	if native.Name != name || name == "" || native.MonMap.FSID != fsid || fsid == "" {
		return MonitorLocalStatus{}, errors.New("mon_status responder or cluster identity mismatch")
	}
	if native.Rank == nil || strings.TrimSpace(native.State) == "" || native.ElectionEpoch == nil || native.MonMap.Epoch == nil || len(native.MonMap.Mons) == 0 || native.Quorum == nil {
		return MonitorLocalStatus{}, errors.New("incomplete mon_status report")
	}
	members := make([]string, len(native.MonMap.Mons))
	names := make(map[string]bool)
	for _, member := range native.MonMap.Mons {
		if member.Rank == nil || *member.Rank < 0 || *member.Rank >= len(members) || members[*member.Rank] != "" || strings.TrimSpace(member.Name) == "" || names[member.Name] {
			return MonitorLocalStatus{}, errors.New("invalid mon_status membership")
		}
		members[*member.Rank] = member.Name
		names[member.Name] = true
	}
	// A joining monitor can report rank -1 before entering its monmap.
	rank := *native.Rank
	if rank < -1 || rank >= len(members) || (rank >= 0 && members[rank] != name) {
		return MonitorLocalStatus{}, errors.New("inconsistent mon_status responder rank")
	}
	quorum := make([]string, len(native.Quorum))
	seen := make(map[int]bool)
	for i, r := range native.Quorum {
		if r < 0 || r >= len(members) || seen[r] {
			return MonitorLocalStatus{}, errors.New("invalid mon_status quorum ranks")
		}
		quorum[i] = members[r]
		seen[r] = true
	}
	return MonitorLocalStatus{FSID: fsid, Name: name, State: native.State, ElectionEpoch: *native.ElectionEpoch, MonMapEpoch: *native.MonMap.Epoch, Members: members, QuorumNames: quorum}, nil
}
