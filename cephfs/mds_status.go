package cephfs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// daemons is MDSs.
func (f mdsFleet) daemons() []*MDS {
	if f.core.Cluster() != nil {
		servicehook.Lock(f.core.Cluster())
		defer servicehook.Unlock(f.core.Cluster())
	}
	return f.mds.roster.snapshot()
}

// MDSs returns a snapshot of this filesystem's owned daemons in creation order.
// This local snapshot waits for concurrent topology edits to finish.
// Its slice-only signature cannot report cancellation or distinguish it
// from an empty inventory.
//
//purpose:observation
func (fs *Filesystem) MDSs() []*MDS {
	if fs == nil {
		return nil
	}
	return fs.fleet().daemons()
}

// MDSStatus reads one native FSMap, so rank ownership and standby state come
// from the same epoch. The registered handle and its captured filesystem and
// original pool IDs must still match. Active ranks include external daemons
// with Owned=false; standby lists contain only this fixture's daemons with matching affinity.
// A nil filesystem, a terminated cluster, a filesystem that was removed or
// has no native identity, one that a complete FSMap no longer lists and one
// recreated under the same name are ceph.ErrInvalidRequest.
//
//purpose:observation
func (fs *Filesystem) MDSStatus(ctx context.Context) (*FilesystemStatus, error) {
	if fs == nil {
		return nil, errNilCluster
	}
	return fs.fleet().status(ctx)
}

// WaitReady waits for all configured ranks to be owned and active and all
// configured standbys to register. Replay mode also waits for journal followers.
// After a standby takes over a failed active daemon, use MDSStatus to check
// recovered ranks or restart a daemon before WaitReady; readiness includes the
// requested standby capacity.
//
// The wait ends with its context or after the cluster's startup timeout, and
// its error names the daemons that it last saw. A removed or recreated
// filesystem and a terminated cluster end it at once with
// ceph.ErrInvalidRequest.
//
//purpose:observation
func (fs *Filesystem) WaitReady(ctx context.Context) error {
	if fs == nil {
		return errNilCluster
	}
	return fs.fleet().waitReady(ctx)
}

// mdsSnapshot bounds topology admission for context-taking operations. It keeps
// descriptor identity and creation order, including retained cleanup handles.
func (f mdsFleet) mdsSnapshot(ctx context.Context) ([]*MDS, error) {
	if f.core.Cluster() == nil {
		return nil, errNilCluster
	}
	if err := servicehook.LockTopology(ctx, f.core.Cluster()); err != nil {
		return nil, err
	}
	defer servicehook.Unlock(f.core.Cluster())
	return f.mds.roster.snapshot(), nil
}

func cephFSMDSSettled(status *FilesystemStatus, active, owned int) bool {
	if status == nil || active < 1 || status.MaxMDS != active || len(status.Active) != active || len(status.Active)+len(status.Standby)+len(status.StandbyReplay) != owned {
		return false
	}
	return ownedActiveRanks(status.Active)
}

// ownedActiveRanks reports whether active holds ranks 0, 1, ... in order,
// each by an owned daemon with a GID.
func ownedActiveRanks(active []MDSDaemonStatus) bool {
	for rank, daemon := range active {
		if daemon.Rank != rank || !daemon.Owned || daemon.GID == 0 {
			return false
		}
	}
	return true
}

// status is MDSStatus.
func (f mdsFleet) status(ctx context.Context) (*FilesystemStatus, error) {
	sample, _, err := f.readMDSStatus(ctx)
	if err != nil {
		return nil, err
	}
	return &sample.status, nil
}

// readMDSStatus is one status read: the owner sample, refused before any
// native command when it already refuses the filesystem, then one FSMap,
// resolved against the creation identity. It returns the decoded FSMap too.
func (f mdsFleet) readMDSStatus(ctx context.Context) (mdsSample, fsbase.FSMap, error) {
	if f.core.Cluster() == nil {
		return mdsSample{}, fsbase.FSMap{}, errNilCluster
	}
	owner, err := f.ownerSample(ctx)
	if err != nil {
		return mdsSample{}, fsbase.FSMap{}, fmt.Errorf("snapshot owned CephFS MDSs: %w", err)
	}
	if err := checkMDSOwner(f.core.Name(), owner); err != nil {
		return mdsSample{}, fsbase.FSMap{}, err
	}
	data, err := f.readFSMap(ctx)
	if err != nil {
		return mdsSample{}, fsbase.FSMap{}, fmt.Errorf("read cephfs MDS status: %w", err)
	}
	return resolveMDSStatus(f.core.Name(), owner, data)
}

// checkMDSOwner refuses an owner sample that no FSMap can make readable: a
// terminated cluster, a filesystem that is no longer registered and one
// without a native identity, each as ceph.ErrInvalidRequest.
func checkMDSOwner(name string, owner mdsOwnerSample) error {
	switch {
	case !owner.open:
		return servicehook.Invalid(errors.New("the cluster is terminated"))
	case !owner.registered:
		return servicehook.Invalid(fmt.Errorf("cephfs %q was removed or this handle no longer owns it", name))
	case owner.native == nil:
		return servicehook.Invalid(fmt.Errorf("cephfs %q has no confirmed creation identity", name))
	}
	return nil
}

// resolveMDSStatus checks one read against the filesystem's creation
// identity and decodes it, returning the status sample and the FSMap. A
// refused owner state, a filesystem absent from a complete FSMap and an
// identity change are ceph.ErrInvalidRequest: a later read cannot undo them.
// A decode failure or an incomplete FSMap is a plain error.
func resolveMDSStatus(name string, owner mdsOwnerSample, data []byte) (mdsSample, fsbase.FSMap, error) {
	if err := checkMDSOwner(name, owner); err != nil {
		return mdsSample{}, fsbase.FSMap{}, err
	}
	native := owner.native
	topology, err := decodeCephFSMDSTopology(data, name, owner.daemons)
	if errors.Is(err, errFilesystemAbsent) {
		if err := checkWatchedFSMap(data, name); err != nil {
			return mdsSample{}, fsbase.FSMap{}, err
		}
		return mdsSample{}, fsbase.FSMap{}, servicehook.Invalid(fmt.Errorf("cephfs %q (FSMap ID %d) is absent from the FSMap: the filesystem was removed", name, native.ID))
	}
	if err != nil {
		return mdsSample{}, fsbase.FSMap{}, err
	}
	if topology.status.FilesystemID != native.ID || topology.metadataPool != native.MetadataPool || topology.defaultPool != native.DefaultPool {
		if err := checkWatchedFSMap(data, name); err != nil {
			return mdsSample{}, fsbase.FSMap{}, err
		}
		return mdsSample{}, fsbase.FSMap{}, servicehook.Invalid(fmt.Errorf("cephfs %q now has FSMap ID %d with metadata pool %d and default data pool %d instead of %d, %d and %d: recreated under the same name",
			name, topology.status.FilesystemID, topology.metadataPool, topology.defaultPool, native.ID, native.MetadataPool, native.DefaultPool))
	}
	return mdsSample{epoch: topology.epoch, mdsMapEpoch: topology.mdsMapEpoch, status: *topology.status}, topology.fsmap, nil
}

// mdsOwnerSample is the owner side of one MDS status read, captured in one
// topology lock section before the FSMap is read: the owned daemons in
// creation order, whether the cluster is open and still registers this
// filesystem, and the native identity captured at creation (nil before it is
// captured).
type mdsOwnerSample struct {
	daemons          []*MDS
	open, registered bool
	native           *fsbase.NativeIdentity
}

// ownerSample takes the topology lock through ctx, captures the owner side of
// a status read and releases the lock before it returns. native is a copy
// without the pool attachments.
func (f mdsFleet) ownerSample(ctx context.Context) (mdsOwnerSample, error) {
	c := f.core.Cluster()
	if c == nil {
		return mdsOwnerSample{}, errNilCluster
	}
	if err := servicehook.LockTopology(ctx, c); err != nil {
		return mdsOwnerSample{}, err
	}
	defer servicehook.Unlock(c)
	sample := mdsOwnerSample{daemons: f.mds.roster.snapshot(), open: !servicehook.Closed(c), registered: f.core.Registered()}
	if native := f.core.Native(); native != nil {
		sample.native = &fsbase.NativeIdentity{ID: native.ID, MetadataPool: native.MetadataPool, DefaultPool: native.DefaultPool}
	}
	return sample, nil
}

// readFSMap reads the native FSMap without any fixture lock.
func (f mdsFleet) readFSMap(ctx context.Context) ([]byte, error) {
	return f.core.Cluster().Ceph(ctx, "fs", "dump", "--format", "json")
}

// pollStatus reads the MDS status until settled returns nil or ctx ends. The
// error that settled returns says what the wait last saw. A refused read ends
// the wait at once, because a later read cannot undo a removed or recreated
// filesystem or a terminated cluster. Every other failure is retried.
func (f mdsFleet) pollStatus(ctx context.Context, settled func(*FilesystemStatus) error) error {
	var refused error
	err := clusterutil.Poll(ctx, func() (bool, error) {
		status, err := f.status(ctx)
		if errors.Is(err, ceph.ErrInvalidRequest) {
			refused = err
			return true, nil
		}
		if err == nil {
			err = settled(status)
		}
		return err == nil, err
	})
	if refused != nil {
		return refused
	}
	return err
}

// describeMDSs is what a wait reports about the daemons that it last saw.
func describeMDSs(status *FilesystemStatus) string {
	return fmt.Sprintf("active=%v standby=%v replay=%v max_mds=%d", status.Active, status.Standby, status.StandbyReplay, status.MaxMDS)
}

// waitReady is WaitReady.
func (f mdsFleet) waitReady(ctx context.Context) error {
	if f.core.Cluster() == nil {
		return errNilCluster
	}
	ctx, cancel := context.WithTimeout(ctx, servicehook.StartupTimeout(f.core.Cluster()))
	defer cancel()
	if err := f.pollStatus(ctx, func(status *FilesystemStatus) error {
		if err := servicehook.LockTopology(ctx, f.core.Cluster()); err != nil {
			return err
		}
		config := *f.config
		servicehook.Unlock(f.core.Cluster())
		if !cephFSMDSReady(status, config) {
			return fmt.Errorf("cephfs %q is not ready: %s", f.core.Name(), describeMDSs(status))
		}
		return nil
	}); err != nil {
		return fmt.Errorf("wait for cephfs MDS topology: %w", err)
	}
	return nil
}

func cephFSMDSReady(status *FilesystemStatus, config Config) bool {
	if status.MaxMDS != config.ActiveMDS || len(status.Active) != config.ActiveMDS || len(status.Standby)+len(status.StandbyReplay) != config.StandbyMDS || !ownedActiveRanks(status.Active) {
		return false
	}
	wantedReplay := 0
	if config.StandbyReplay {
		wantedReplay = min(config.ActiveMDS, config.StandbyMDS)
	}
	seenRanks := make(map[int]bool, len(status.StandbyReplay))
	for _, daemon := range status.StandbyReplay {
		if !daemon.Owned || daemon.GID == 0 || daemon.Rank < 0 || daemon.Rank >= config.ActiveMDS || seenRanks[daemon.Rank] {
			return false
		}
		seenRanks[daemon.Rank] = true
	}
	return len(status.StandbyReplay) == wantedReplay
}

// mdsStatus is the public status of one decoded FSMap daemon entry.
func mdsStatus(info fsbase.MDSInfo) MDSDaemonStatus {
	return MDSDaemonStatus{Name: info.Name, Rank: info.Rank, GID: info.GID, State: info.State, Owned: info.Owned}
}

// errFilesystemAbsent is the decode error of an FSMap that does not hold the
// named filesystem.
var errFilesystemAbsent = errors.New("is absent from FSMap")

// mdsTopology is the MDS status of one filesystem together with the native
// evidence of the same FSMap: the FSMap and MDSMap epochs and the
// filesystem's metadata and default data pool IDs (-1 when the map lists no
// data pool).
type mdsTopology struct {
	epoch, mdsMapEpoch        uint64
	metadataPool, defaultPool int64
	status                    *FilesystemStatus
	fsmap                     fsbase.FSMap
}

// decodeCephFSMDSTopology decodes one FSMap into the named filesystem's MDS
// status, with daemons as the owned roster. An FSMap without the filesystem
// is errFilesystemAbsent.
func decodeCephFSMDSTopology(data []byte, name string, daemons []*MDS) (mdsTopology, error) {
	fsmap, err := fsbase.DecodeFSMap(data)
	if err != nil {
		return mdsTopology{}, fmt.Errorf("decode cephfs MDS status: %w", err)
	}
	for _, filesystem := range fsmap.Filesystems {
		if filesystem.MDSMap.Name == name && filesystem.MDSMap.Info == nil {
			return mdsTopology{}, fmt.Errorf("decode cephfs FSMap: mds info of cephfs %q is missing", name)
		}
	}
	owned := make(map[string]bool, len(daemons))
	for _, daemon := range daemons {
		if daemon != nil && daemon.FilesystemName == name {
			owned[daemon.ID] = true
		}
	}
	for _, filesystem := range fsmap.Filesystems {
		if filesystem.MDSMap.Name != name {
			continue
		}
		status := &FilesystemStatus{FilesystemName: name, FilesystemID: filesystem.ID, MaxMDS: filesystem.MDSMap.MaxMDS}
		for _, info := range filesystem.MDSMap.Info {
			info.Owned = owned[info.Name]
			switch info.State {
			case "up:active":
				status.Active = append(status.Active, mdsStatus(info))
			case "up:standby-replay":
				if info.Owned && info.JoinFSCID == filesystem.ID {
					status.StandbyReplay = append(status.StandbyReplay, mdsStatus(info))
				}
			}
		}
		for _, info := range fsmap.Standbys {
			if owned[info.Name] && info.State == "up:standby" && info.JoinFSCID == filesystem.ID {
				info.Owned = true
				status.Standby = append(status.Standby, mdsStatus(info))
			}
		}
		less := func(a, b MDSDaemonStatus) int {
			if a.Rank != b.Rank {
				return cmp.Compare(a.Rank, b.Rank)
			}
			return cmp.Compare(a.Name, b.Name)
		}
		slices.SortFunc(status.Active, less)
		slices.SortFunc(status.Standby, less)
		slices.SortFunc(status.StandbyReplay, less)
		topology := mdsTopology{epoch: fsmap.Epoch, mdsMapEpoch: filesystem.MDSMap.Epoch,
			metadataPool: filesystem.MDSMap.MetadataPool, defaultPool: -1, status: status, fsmap: fsmap}
		if len(filesystem.MDSMap.DataPools) > 0 {
			topology.defaultPool = filesystem.MDSMap.DataPools[0]
		}
		return topology, nil
	}
	return mdsTopology{}, fmt.Errorf("cephfs filesystem %q %w", name, errFilesystemAbsent)
}
