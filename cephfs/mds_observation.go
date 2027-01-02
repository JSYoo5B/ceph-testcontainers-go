package cephfs

import (
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

func invalidMDSObservation(format string, args ...any) error {
	return servicehook.Invalid(fmt.Errorf(format, args...))
}

// checkRankUnchanged returns an error matching ceph.ErrSampleChanged unless the
// FSMap read after a sample still has before, the active daemon of its rank
// when the sample started. read names the sample in the error.
func checkRankUnchanged(read string, status *FilesystemStatus, before MDSDaemonStatus, current *FilesystemStatus) error {
	after, ok := activeMDSAtRank(current, before.Rank)
	if !ok {
		return fmt.Errorf("%w: MDS rank %d changed during %s read from %+v to no active daemon", ceph.ErrSampleChanged, before.Rank, read, before)
	}
	if status.FilesystemID != current.FilesystemID || status.FilesystemName != current.FilesystemName || before != after {
		return fmt.Errorf("%w: MDS rank %d changed during %s read from %+v to %+v", ceph.ErrSampleChanged, before.Rank, read, before, after)
	}
	return nil
}

func activeMDSAtRank(status *FilesystemStatus, rank int) (MDSDaemonStatus, bool) {
	for _, d := range status.Active {
		if d.Rank == rank && d.State == "up:active" && d.GID != 0 && d.Name != "" {
			return d, true
		}
	}
	return MDSDaemonStatus{}, false
}
