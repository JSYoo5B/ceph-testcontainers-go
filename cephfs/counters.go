package cephfs

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// MDSCounterSnapshot records the native filesystem and active rank
// assignment that bracketed a counter read.
type MDSCounterSnapshot struct {
	FilesystemID   int64
	FilesystemName string
	Active         MDSDaemonStatus
	ceph.CounterSnapshot
}

// MDSCounters samples one group from the owned active MDS at rank.
// Both tell commands address its GID. A change of assignment observed
// across them returns ceph.ErrCounterChanged. A handoff and return between
// FSMap reads may be invisible. Use a new baseline after any handoff.
//
//purpose:observation
func (fs *Filesystem) MDSCounters(ctx context.Context, rank int, group string) (MDSCounterSnapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	status, err := fs.MDSStatus(ctx)
	if err != nil {
		return MDSCounterSnapshot{}, err
	}
	active, ok := activeMDSAtRank(status, rank)
	if !ok || !active.Owned || rank < 0 {
		return MDSCounterSnapshot{}, servicehook.Invalid(fmt.Errorf("no owned active MDS at rank %d", rank))
	}
	var daemon *MDS
	for _, candidate := range fs.MDSs() {
		if candidate.ID == active.Name {
			daemon = candidate
			break
		}
	}
	if daemon == nil {
		return MDSCounterSnapshot{}, ceph.ErrCounterChanged
	}
	target := "mds." + strconv.FormatUint(active.GID, 10)
	snapshot, err := servicehook.Counters(ctx, daemon.Container, "mds."+active.Name, group, func(ctx context.Context, args ...string) ([]byte, error) {
		return fs.base().Cluster().Ceph(ctx, append([]string{"tell", target}, args...)...)
	})
	if err != nil {
		return MDSCounterSnapshot{}, err
	}
	current, err := fs.MDSStatus(ctx)
	if err != nil {
		return MDSCounterSnapshot{}, err
	}
	if !sameCounterRank(status, active, current) {
		return MDSCounterSnapshot{}, ceph.ErrCounterChanged
	}
	return MDSCounterSnapshot{FilesystemID: status.FilesystemID, FilesystemName: status.FilesystemName, Active: active, CounterSnapshot: snapshot}, nil
}

func sameCounterRank(before *FilesystemStatus, active MDSDaemonStatus, after *FilesystemStatus) bool {
	current, ok := activeMDSAtRank(after, active.Rank)
	return ok && before.FilesystemID == after.FilesystemID && before.FilesystemName == after.FilesystemName && active == current
}
