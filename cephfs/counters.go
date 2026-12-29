package cephfs

import (
	"context"
	"fmt"
	"strconv"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/testcontainers/testcontainers-go"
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
// If the daemon lacks counter schema, mds_server uses one unlabeled row
// from perf schema and perf dump. Other groups return ceph.ErrNotImplemented
// on such a daemon.
// All tell commands address its GID, and the snapshot's ContainerID and
// StartedAt describe the container that the filesystem created for that
// daemon. A rank without an owned active MDS, or an owned MDS whose exported
// descriptor was edited, is refused with ceph.ErrInvalidRequest before any
// counter read. A change of assignment observed across the reads returns
// ceph.ErrSampleChanged. A handoff and return between FSMap reads may be
// invisible. Use a new baseline after any handoff.
//
// The FSMap reads before and after the sample, the topology lock and the
// ownership check use ctx; the counter commands have at most 30 seconds.
//
//purpose:observation
func (fs *Filesystem) MDSCounters(ctx context.Context, rank int, group string) (MDSCounterSnapshot, error) {
	status, err := fs.MDSStatus(ctx)
	if err != nil {
		return MDSCounterSnapshot{}, err
	}
	active, ok := activeMDSAtRank(status, rank)
	if !ok || !active.Owned || rank < 0 {
		return MDSCounterSnapshot{}, servicehook.Invalid(fmt.Errorf("no owned active MDS at rank %d", rank))
	}
	daemon, err := fs.fleet().ownedCounterMDS(ctx, active.Name)
	if err != nil {
		return MDSCounterSnapshot{}, err
	}
	target := "mds." + strconv.FormatUint(active.GID, 10)
	snapshot, err := servicehook.Counters(ctx, daemon, "mds."+active.Name, group, func(ctx context.Context, args ...string) ([]byte, error) {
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
		return MDSCounterSnapshot{}, ceph.ErrSampleChanged
	}
	return MDSCounterSnapshot{FilesystemID: status.FilesystemID, FilesystemName: status.FilesystemName, Active: active, CounterSnapshot: snapshot}, nil
}

// ownedCounterMDS returns the container that this filesystem created for the
// owned MDS named name. It selects by the creation identity, not by the
// exported descriptor, and refuses with ceph.ErrInvalidRequest a daemon that
// checkOwnedMDS refuses, such as one whose descriptor was edited.
func (f mdsFleet) ownedCounterMDS(ctx context.Context, name string) (testcontainers.Container, error) {
	c := f.core.Cluster()
	if c == nil {
		return nil, errNilCluster
	}
	if err := servicehook.LockTopology(ctx, c); err != nil {
		return nil, err
	}
	defer servicehook.Unlock(c)
	for _, owned := range f.mds.roster.members() {
		i := owned.identity
		if i == nil || i.removed || i.name != name {
			continue
		}
		if err := f.checkOwnedMDS(i.descriptor, i); err != nil {
			return nil, servicehook.Invalid(fmt.Errorf("mds.%s is not an unedited owned MDS of cephfs %q: %w", name, f.core.Name(), err))
		}
		return i.container, nil
	}
	return nil, servicehook.Invalid(fmt.Errorf("mds.%s is not an owned MDS of cephfs %q", name, f.core.Name()))
}

func sameCounterRank(before *FilesystemStatus, active MDSDaemonStatus, after *FilesystemStatus) bool {
	current, ok := activeMDSAtRank(after, active.Rank)
	return ok && before.FilesystemID == after.FilesystemID && before.FilesystemName == after.FilesystemName && active == current
}
