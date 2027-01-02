package cephfs

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

func (f mdsFleet) retireMDS(ctx context.Context, candidate MDSDaemonStatus) error {
	c := f.core.Cluster()
	var daemon *MDS
	daemons, err := f.mdsSnapshot(ctx)
	if err != nil {
		return err
	}
	for _, owned := range daemons {
		if owned.ID == candidate.Name {
			daemon = owned
			break
		}
	}
	if daemon == nil || !candidate.Owned || candidate.GID == 0 || (candidate.State != "up:standby" && candidate.State != "up:standby-replay") {
		return servicehook.Invalid(errors.New("refuse to retire an unowned or non-standby MDS"))
	}
	if err := servicehook.LockTopology(ctx, c); err != nil {
		return err
	}
	err = servicehook.FenceNative(ctx, c, daemon.GetContainerID())
	servicehook.Unlock(c)
	if err != nil {
		return fmt.Errorf("fence surplus mds.%s: %w", daemon.ID, err)
	}
	grace := 5 * time.Second
	if err := daemon.Stop(ctx, &grace); err != nil {
		return fmt.Errorf("stop surplus mds.%s: %w", daemon.ID, servicehook.ClassifyExec(ctx, err))
	}
	if _, err := c.Ceph(ctx, "mds", "fail", strconv.FormatUint(candidate.GID, 10)); err != nil {
		return fmt.Errorf("remove surplus mds.%s generation %d: %w", daemon.ID, candidate.GID, err)
	}
	if err := clusterutil.Poll(ctx, func() (bool, error) {
		data, err := c.Ceph(ctx, "fs", "dump", "--format", "json")
		if err != nil {
			return false, err
		}
		absent, err := cephFSMDSAbsent(data, candidate.Name, candidate.GID)
		if err == nil && !absent {
			err = fmt.Errorf("mds.%s generation %d is still in the FSMap", candidate.Name, candidate.GID)
		}
		return absent, err
	}); err != nil {
		return fmt.Errorf("wait for surplus mds.%s to leave FSMap: %w", daemon.ID, err)
	}
	if err := daemon.Terminate(ctx); !servicehook.OnlyMissingHostResource(err) {
		return fmt.Errorf("terminate surplus mds.%s: %w", daemon.ID, servicehook.ClassifyExec(ctx, err))
	}
	servicehook.Lock(c)
	f.unpublishMDS(daemon)
	created := f.mds.credentials[daemon.ID]
	servicehook.Unlock(c)
	if !created {
		return nil
	}
	if err := deleteMDSKey(ctx, c, daemon.ID); err != nil {
		return fmt.Errorf("remove surplus mds.%s credentials: %w", daemon.ID, err)
	}
	servicehook.Lock(c)
	delete(f.mds.credentials, daemon.ID)
	servicehook.Unlock(c)
	return nil
}

func cephFSMDSRetirementCandidate(status *FilesystemStatus, daemons []*MDS, active int) *MDSDaemonStatus {
	if !cephFSMDSSettled(status, active, len(daemons)) {
		return nil
	}
	for _, candidates := range [][]MDSDaemonStatus{status.Standby, status.StandbyReplay} {
		for i := len(daemons) - 1; i >= 0; i-- {
			for _, candidate := range candidates {
				if candidate.Name == daemons[i].ID && candidate.Owned && candidate.GID != 0 {
					return &candidate
				}
			}
		}
	}
	return nil
}

func cephFSMDSAbsent(data []byte, name string, gid uint64) (bool, error) {
	fsmap, err := fsbase.DecodeFSMap(data)
	if err != nil {
		return false, fmt.Errorf("decode FSMap while retiring MDS: %w", err)
	}
	return !fsmap.HasDaemon(name, gid), nil
}
