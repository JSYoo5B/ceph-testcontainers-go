package snapschedule

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// SnapshotListing is one listing of a leased directory's snapshots together
// with the state of its schedule, which was the same before and after the
// listing.
//
// FilesystemID and Inode identify the filesystem and the directory. A lease
// does not record the inode, so compare it between listings to notice a
// directory that was removed and created again.
//
// Status is the schedule's state on both sides of the listing. Names are all
// entries of the directory's .snap, sorted, including manual snapshots and
// those of parent directories. A name does not prove who took the snapshot,
// even when it starts with "scheduled-".
type SnapshotListing struct {
	FilesystemID int64
	Inode        uint64
	Status       Status
	Names        []string
}

// SnapshotListing lists the directory's snapshots between two reads of the
// module's schedule status, so that a test can compare the names with the
// counters and times that belong to them. Unlike Snapshots, it returns every
// name and refuses a listing that it cannot tie to the lease's schedule alone.
// It gives no verdict on retention.
//
// An error matching ceph.ErrSampleChanged means that the schedule's state or
// the directory's inode changed during the reads: list again. An error matching
// ceph.ErrInvalidRequest means that a later call cannot succeed as things
// stand: the filesystem was removed or replaced, the lease was restored or its
// add never confirmed, the module no longer lists the schedule or lists a
// replacement, or the directory has another schedule, of any repeat, whose
// snapshots would share the listing and the retention. Any other error is a
// failed or incomplete read and says nothing about the snapshots. A path that
// is a symlink or no directory is one, because its inode would not be that of
// the listed directory.
//
// The module records a snapshot after it created the directory entry, so a
// listing can hold a name newer than Status.Last. It also prunes after it
// counted the creation, so a listing can hold a name about to be pruned.
// A replacement schedule with the same repeat, start and creation second is
// indistinguishable from the lease's, and so is a snapshot that was removed and
// created again under the same name.
//
//purpose:observation
func (l *Lease) SnapshotListing(ctx context.Context) (*SnapshotListing, error) {
	ctx, done, err := l.begin(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	// Restore changes these under the admission that this read holds.
	switch {
	case l.restored:
		return nil, l.listingRefused(errors.New("the lease was restored"))
	case l.added == "":
		return nil, l.listingRefused(errors.New("the lease's add was never confirmed: restore the lease"))
	}
	before, err := l.soleStatus(ctx)
	if err != nil {
		return nil, err
	}
	control, err := l.filesystem.Cluster().ClientContainer(ctx)
	if err != nil {
		return nil, fmt.Errorf("select the CephFS CLI container: %w", err)
	}
	data, err := servicehook.Command(ctx, control, "python3", "-c", snapshotInodeListScript, l.filesystem.Name(), l.owned.path)
	if err != nil {
		return nil, fmt.Errorf("list the snapshots of %s: %w", l.owned.path, err)
	}
	inode, names, err := parseSnapshotListing(data)
	if err != nil {
		return nil, fmt.Errorf("list the snapshots of %s: %w", l.owned.path, err)
	}
	after, err := l.soleStatus(ctx)
	if err != nil {
		return nil, err
	}
	if !sameProgress(before, after) {
		return nil, fmt.Errorf("the snapshot schedule %s of %s changed during the listing, from active=%t created=%d pruned=%d last=%s retention=%v to active=%t created=%d pruned=%d last=%s retention=%v: %w",
			l.owned.repeat, l.owned.path, before.Active, before.Created, before.Pruned, before.Last.Format(nativeTime), before.Retention,
			after.Active, after.Created, after.Pruned, after.Last.Format(nativeTime), after.Retention, ceph.ErrSampleChanged)
	}
	return &SnapshotListing{FilesystemID: l.filesystemID, Inode: inode, Status: after, Names: names}, nil
}

// soleStatus reads the lease's schedule and refuses a directory with any other
// schedule and a row that lacks what a listing is compared with, which Status
// and Watch report as they are; the caller holds the admission.
func (l *Lease) soleStatus(ctx context.Context) (Status, error) {
	listed, err := statuses(ctx, l.filesystem.Volumes(), l.owned.path)
	if err != nil {
		return Status{}, err
	}
	// match compares repeats, so a row without one would pass for a schedule
	// that disappeared.
	for _, row := range listed {
		if row.Schedule == "" {
			return Status{}, fmt.Errorf("the snapshot schedule status of %s has a row without its repeat", l.owned.path)
		}
	}
	status, err := l.match(listed)
	if err != nil {
		return Status{}, err
	}
	if status == nil {
		return Status{}, l.listingRefused(fmt.Errorf("the module no longer lists the lease's schedule, added %s", l.added))
	}
	for _, other := range listed {
		if other.Schedule != l.owned.repeat {
			return Status{}, l.listingRefused(fmt.Errorf("the directory also has the schedule %s starting %s, which shares its snapshots and retention", other.Schedule, other.start))
		}
	}
	if taken := status.Created > 0; status.Created < 0 || status.Pruned < 0 || taken == status.First.IsZero() || taken == status.Last.IsZero() {
		return Status{}, fmt.Errorf("the snapshot schedule status of %s is incomplete: created=%d pruned=%d first=%s last=%s", l.owned.path,
			status.Created, status.Pruned, status.First.Format(nativeTime), status.Last.Format(nativeTime))
	}
	return *status, nil
}

func (l *Lease) listingRefused(err error) error {
	return servicehook.Invalid(fmt.Errorf("list the snapshots of schedule %s of %s: %w", l.owned.repeat, l.owned.path, err))
}

// sameProgress compares what the module changes in a schedule's status.
func sameProgress(a, b Status) bool {
	return a.Active == b.Active && a.Created == b.Created && a.Pruned == b.Pruned &&
		a.First.Equal(b.First) && a.Last.Equal(b.Last) && maps.Equal(a.Retention, b.Retention)
}

// parseSnapshotListing reads the output of snapshotInodeListScript.
func parseSnapshotListing(data []byte) (uint64, []string, error) {
	var listing struct {
		Before uint64    `json:"before"`
		After  uint64    `json:"after"`
		Names  *[]string `json:"names"`
	}
	if err := json.Unmarshal(data, &listing); err != nil {
		return 0, nil, fmt.Errorf("decode the snapshot listing: %w", err)
	}
	if listing.Before == 0 || listing.After == 0 || listing.Names == nil {
		return 0, nil, errors.New("the snapshot listing lacks its names or the directory's inode")
	}
	if listing.Before != listing.After {
		return 0, nil, fmt.Errorf("the directory's inode changed from %d to %d: %w", listing.Before, listing.After, ceph.ErrSampleChanged)
	}
	slices.Sort(*listing.Names)
	return listing.After, *listing.Names, nil
}

// snapshotInodeListScript prints the entries of the .snap directory of the
// directory named by its second argument, and that directory's inode before
// and after the listing. The listing follows a symlink at the end of the path,
// while the inode would be the symlink's own, so both reads require a directory.
var snapshotInodeListScript = fsbase.LibCephFSScript(`import json, stat
def inode():
    s = fs.statx(args[0], cephfs.CEPH_STATX_INO | cephfs.CEPH_STATX_MODE, cephfs.AT_SYMLINK_NOFOLLOW)
    if not stat.S_ISDIR(s['mode']): raise ValueError('expected directory')
    return s['ino']
before = inode()
handle = fs.opendir((args[0].rstrip("/") + "/.snap").encode())
names = []
entry = fs.readdir(handle)
while entry:
    name = entry.d_name.decode()
    if name not in (".", ".."):
        names.append(name)
    entry = fs.readdir(handle)
fs.closedir(handle)
print(json.dumps({"before": before, "after": inode(), "names": names}))
`)
