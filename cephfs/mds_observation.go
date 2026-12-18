package cephfs

import (
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

func invalidMDSObservation(format string, args ...any) error {
	return servicehook.Invalid(fmt.Errorf(format, args...))
}

func activeMDSAtRank(status *FilesystemStatus, rank int) (MDSDaemonStatus, bool) {
	for _, d := range status.Active {
		if d.Rank == rank && d.State == "up:active" && d.GID != 0 && d.Name != "" {
			return d, true
		}
	}
	return MDSDaemonStatus{}, false
}
