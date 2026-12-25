package cephfs

import (
	"context"
	"errors"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/testcontainers/testcontainers-go"
)

// AdminSocket runs one ceph --admin-daemon command on this owned MDS and
// returns stdout. Pass one word per argument, for example "session", "ls".
// A nonzero exit returns stdout and an error. The earlier of the caller's
// deadline and the cluster startup timeout bounds the command.
//
// Unlike MON, MGR and OSD, the MDS runs the CLI in its own container.
// Its image needs ceph and python3, both present in the cephfs role image.
// A stopped or paused MDS is refused immediately. If it stops or pauses
// during execution, the error may contain a *ceph.NativeCommandUnstoppedError.
// Retry its Stop with a fresh context when the container runs again or has
// been removed. MDS removal and cluster termination cancel outstanding
// commands. A failed removal can leave the instance fenced against new
// commands until cleanup is retried.
//
//purpose:native
func (daemon *MDS) AdminSocket(ctx context.Context, args ...string) ([]byte, error) {
	if daemon == nil || daemon.identity == nil || daemon.identity.fleet.core == nil {
		return nil, errMDSUnavailable
	}
	i := daemon.identity
	f := i.fleet
	c := f.core.Cluster()
	if c == nil {
		return nil, errNilCluster
	}
	return servicehook.AdminSocket(ctx, c, "mds."+i.name, func(ctx context.Context) (testcontainers.Container, error) {
		return f.adminSocketContainer(ctx, daemon)
	}, args...)
}

// adminSocketContainer resolves the original instance under the cluster lock.
func (f mdsFleet) adminSocketContainer(ctx context.Context, daemon *MDS) (testcontainers.Container, error) {
	i := daemon.identity
	if err := f.checkOwnedMDS(daemon, i); err != nil {
		return nil, err
	}
	if i.removed || i.replacement != nil {
		return nil, servicehook.Invalid(errors.New("MDS was removed or replaced"))
	}
	state, err := i.container.State(ctx)
	if err != nil {
		return nil, servicehook.ClassifyExec(ctx, err)
	}
	if state == nil || !state.Running || state.Paused {
		return nil, servicehook.Invalid(errors.New("admin socket requires a running, unpaused MDS"))
	}
	return i.container, nil
}
