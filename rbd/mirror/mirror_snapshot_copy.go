package mirror

import (
	"context"
	"fmt"
	"math"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
	"github.com/testcontainers/testcontainers-go"
)

// SnapshotCheckpoint identifies one mirror snapshot of a source image and the
// image pair that replicates it. Read it once with Container.SnapshotCheckpoint
// and keep it unchanged across the outage, restart and retries that the test
// exercises. SnapshotID belongs to the source image: the destination's copy
// has an ID of its own, and equal numbers on the two sites mean nothing.
type SnapshotCheckpoint struct {
	Pool, SourceNamespace, DestinationNamespace, Name string
	GlobalID, SourceImageID, DestinationImageID       string
	// SourceMirrorUUID is the mirror UUID of the source pool, which the
	// destination records with each copy. It is not the UUID of a peer.
	SourceMirrorUUID string
	SnapshotID       uint64
}

// SnapshotCopy is what the destination image listed for one checkpoint.
//
// LocalID is the copy's snapshot ID on the destination, or 0 when the listing
// has no such copy. An absent copy says nothing about the past: rbd-mirror
// also removes a completed copy once a later one supersedes it. Complete is the
// native completion flag, nil when the listing lacks it. Unresolved counts the
// mirror snapshots that the listing did not identify, such as one whose
// details rbd could not read, or a demoted form of this checkpoint. While
// there are any, an absent copy is not established.
type SnapshotCopy struct {
	Checkpoint SnapshotCheckpoint
	LocalID    uint64
	Complete   *bool
	Unresolved int
}

// SnapshotCheckpoint confirms that snapshotID is a finished primary mirror
// snapshot of the source image and returns its identity. snapshotID is the
// number that rbd mirror image snapshot printed ("Snapshot ID: 7"); it is
// never guessed from the listing. The link must use snapshot mode, the
// destination image must be enrolled already, and the source must be primary
// and the destination not. An unlisted, unfinished or demoted snapshot is an
// error. It needs no receiver and creates nothing.
//
// Only the link's configured namespace pair is covered, not one bound with
// BindNamespace. The bounds and the errors are those of ImageStatus.
//
//purpose:observation
func (m *Container) SnapshotCheckpoint(ctx context.Context, imageName string, snapshotID uint64) (SnapshotCheckpoint, error) {
	if err := validateRBDMirrorObservedImage(imageName); err != nil {
		return SnapshotCheckpoint{}, err
	}
	if snapshotID == 0 {
		return SnapshotCheckpoint{}, rbdImageRefusal("RBD mirror checkpoint needs the source snapshot ID")
	}
	var checkpoint SnapshotCheckpoint
	err := m.observeSnapshots(ctx, imageName, nil, func(ctx context.Context, o *rbdImageObservation) error {
		rows, err := readRBDMirrorSnapshots(ctx, m.pair.sourceClient, o.pool, o.sourceNS, o.result.SourceImageID)
		if err != nil {
			return err
		}
		if err := checkPrimarySnapshot(rows, snapshotID); err != nil {
			return err
		}
		checkpoint = m.checkpointOf(o, snapshotID)
		return nil
	})
	if err != nil {
		return SnapshotCheckpoint{}, err
	}
	return checkpoint, nil
}

// SnapshotCopy reads the destination's copy of checkpoint. The copy is the
// non-primary mirror snapshot that names the checkpoint's source mirror UUID
// and source snapshot ID; its position, number and timestamp are not used. The
// image pair, the pools and the namespace mapping must still be the
// checkpoint's: a replaced image, enrolled or not yet, and a destination whose
// mirroring was disabled since are errors that IsObservationGuard reports,
// never another image's copy. So are two copies of one checkpoint and a
// malformed listing. A checkpoint of another link is ceph.ErrInvalidRequest. A
// failed or truncated read is an error, never an absent copy.
//
// It reads both clusters, so it cannot answer while the source is down. It
// needs no running receiver: the copy is stored in the destination image. A
// receiver that restarts continues a copy that already holds objects under the
// same LocalID, but deletes one without any, unless it is the image's first,
// and starts a new one.
//
// A complete copy proves neither the destination's bytes nor that a promotion
// is safe: a continued copy can keep one object's previous bytes (Ceph Tracker
// 83225). The bounds are those of ImageStatus.
//
//purpose:observation
func (m *Container) SnapshotCopy(ctx context.Context, checkpoint SnapshotCheckpoint) (SnapshotCopy, error) {
	if err := validateRBDMirrorObservedImage(checkpoint.Name); err != nil {
		return SnapshotCopy{}, err
	}
	if checkpoint.SnapshotID == 0 || checkpoint.SourceMirrorUUID == "" || checkpoint.GlobalID == "" || checkpoint.SourceImageID == "" || checkpoint.DestinationImageID == "" {
		return SnapshotCopy{}, rbdImageRefusal("RBD mirror checkpoint lacks an identity")
	}
	var result SnapshotCopy
	err := m.observeSnapshots(ctx, checkpoint.Name, &checkpoint, func(ctx context.Context, o *rbdImageObservation) error {
		rows, err := readRBDMirrorSnapshots(ctx, m.pair.destinationClient, o.pool, o.destNS, o.result.DestinationImageID)
		if err != nil {
			return err
		}
		result, err = selectSnapshotCopy(rows, checkpoint)
		return err
	})
	if err != nil {
		return SnapshotCopy{}, err
	}
	return result, nil
}

func (m *Container) checkpointOf(o *rbdImageObservation, snapshotID uint64) SnapshotCheckpoint {
	return SnapshotCheckpoint{
		Pool: o.pool, SourceNamespace: o.sourceNS, DestinationNamespace: o.destNS, Name: o.name,
		GlobalID: o.result.GlobalID, SourceImageID: o.result.SourceImageID, DestinationImageID: o.result.DestinationImageID,
		SourceMirrorUUID: m.pair.policyIdentities.source.base.MirrorUUID, SnapshotID: snapshotID,
	}
}

// snapshotImagePolicy reads the link's original pair like originalImagePolicy,
// but a snapshot listing is evidence during an enrollment transition too, so
// it neither ends the read there nor refuses a state change with unchanged
// identities.
type snapshotImagePolicy struct{ originalImagePolicy }

func (snapshotImagePolicy) settled(rbdObservedInfo, rbdObservedInfo) bool { return false }
func (snapshotImagePolicy) allowsTransition(a, b rbdObservedInfo) bool {
	return namespaceImagePolicy{}.allowsTransition(a, b)
}

// observeSnapshots runs read between two checks of the link's pools, policies
// and image pair, under the fixture gate. With pinned, the link and the pair
// must also be that checkpoint's.
func (m *Container) observeSnapshots(ctx context.Context, imageName string, pinned *SnapshotCheckpoint, read func(context.Context, *rbdImageObservation) error) error {
	if m == nil {
		return rbdImageRefusal("RBD mirror fixture is unavailable")
	}
	if err := clusterutil.LockMutex(ctx, &m.mu); err != nil {
		return err
	}
	defer m.mu.Unlock()
	ctx, cancel := rbdGateContext(ctx)
	defer cancel()
	if m.closed || m.pair.sourceClient == nil || m.pair.destinationClient == nil || m.pair.config.Source == nil || m.pair.config.Destination == nil {
		return rbdImageRefusal("RBD mirror fixture is unavailable or terminated")
	}
	if m.pair.poolIdentities == nil || m.pair.policyIdentities == nil {
		return rbdImageGuardError("RBD mirror pool and policies are not confirmed")
	}
	if mode, err := normalizeRBDMirrorMode(m.pair.config.Mode); err != nil || mode != ModeSnapshot {
		return rbdImageRefusal("RBD mirror snapshots need a link in snapshot mode")
	}
	o := m.imageObservation(imageName, nil, nil)
	o.policy = snapshotImagePolicy{}
	var pair rbdImageContinuity
	if pinned != nil {
		link := m.checkpointOf(o, pinned.SnapshotID)
		if link.Pool != pinned.Pool || link.SourceNamespace != pinned.SourceNamespace || link.DestinationNamespace != pinned.DestinationNamespace || link.SourceMirrorUUID != pinned.SourceMirrorUUID {
			return rbdImageRefusal("RBD mirror checkpoint belongs to another link")
		}
		pair = rbdImageContinuity{sourceID: pinned.SourceImageID, globalID: pinned.GlobalID, destinationID: pinned.DestinationImageID, enrolled: true}
	}
	source, destination, _, err := o.readSites(ctx, nil)
	// A failed read still reports the identities it reached. A replacement that
	// they prove must not pass for a retryable failure.
	if changed := pair.admit(o.result, "after the checkpoint"); changed != nil {
		return changed
	}
	if err != nil {
		return err
	}
	if !source.Primary || destination.Primary {
		return rbdImageGuardError("RBD mirror snapshots need a primary source and a non-primary destination")
	}
	if err := read(ctx, o); err != nil {
		return err
	}
	return o.confirm(ctx, source, destination)
}

// rbdMirrorSnapshotRow is one snapshot of rbd snap ls --all. Its pointers
// tell an omitted field from a zero one: rbd prints only the namespace type
// when it cannot read a mirror snapshot's details.
type rbdMirrorSnapshotRow struct {
	ID        *uint64 `json:"id"`
	Namespace *struct {
		Type              *string `json:"type"`
		State             *string `json:"state"`
		Complete          *bool   `json:"complete"`
		PrimaryMirrorUUID *string `json:"primary_mirror_uuid"`
		PrimarySnapID     *uint64 `json:"primary_snap_id"`
	} `json:"namespace"`
}

// readRBDMirrorSnapshots lists the snapshots of the image with imageID, not of
// whichever image has the name now.
func readRBDMirrorSnapshots(ctx context.Context, client testcontainers.Container, pool, namespace, imageID string) ([]rbdMirrorSnapshotRow, error) {
	args := []string{"rbd", "snap", "ls", "--all", "--pool", pool, "--image-id", imageID, "--format", "json"}
	if namespace != "" {
		args = append(args, "--namespace", namespace)
	}
	data, err := rbdObservedRead.exec(ctx, client, "list RBD mirror snapshots", args...)
	if err != nil {
		return nil, err
	}
	return decodeRBDMirrorSnapshots(data)
}

func decodeRBDMirrorSnapshots(data []byte) ([]rbdMirrorSnapshotRow, error) {
	var rows []rbdMirrorSnapshotRow
	if err := strictjson.Decode(data, &rows, strictjson.Options{MaxBytes: 4 << 20, RejectNull: true}); err != nil {
		return nil, rbdImageGuardError("decode RBD mirror snapshots: " + err.Error())
	}
	seen := make(map[uint64]bool, len(rows))
	for _, row := range rows {
		if row.ID == nil || *row.ID == 0 || seen[*row.ID] || row.Namespace == nil || row.Namespace.Type == nil {
			return nil, rbdImageGuardError("decode RBD mirror snapshots: missing or duplicate snapshot identity")
		}
		seen[*row.ID] = true
		if *row.Namespace.Type == "" || !validSnapshotOrigin(row.Namespace.PrimaryMirrorUUID, row.Namespace.PrimarySnapID) {
			return nil, rbdImageGuardError("decode RBD mirror snapshots: malformed namespace type or origin")
		}
	}
	return rows, nil
}

// noSnapshot is Ceph's CEPH_NOSNAP, the ID of no snapshot.
const noSnapshot = math.MaxUint64 - 1

// validSnapshotOrigin reports whether the present fields can name the primary
// snapshot that a mirror snapshot was copied from. A forced promotion leaves an
// orphan, which names none: an empty mirror UUID with CEPH_NOSNAP. An omitted
// field is missing evidence, not a malformed one.
func validSnapshotOrigin(mirrorUUID *string, snapID *uint64) bool {
	if mirrorUUID != nil && snapID != nil && *mirrorUUID == "" && *snapID == noSnapshot {
		return true
	}
	return (mirrorUUID == nil || canonicalRBDUUID(*mirrorUUID)) && (snapID == nil || *snapID != 0 && *snapID != noSnapshot)
}

func checkPrimarySnapshot(rows []rbdMirrorSnapshotRow, id uint64) error {
	for _, row := range rows {
		if *row.ID != id {
			continue
		}
		ns := row.Namespace
		switch {
		case *ns.Type != "mirror" || ns.State != nil && *ns.State != "primary":
			return rbdImageGuardError(fmt.Sprintf("RBD source snapshot %d is not a primary mirror snapshot", id))
		case ns.State == nil || ns.Complete == nil || !*ns.Complete:
			return rbdImagePendingError(fmt.Sprintf("RBD source snapshot %d is not reported complete", id))
		}
		return nil
	}
	return rbdImageGuardError(fmt.Sprintf("RBD source image has no snapshot %d", id))
}

func selectSnapshotCopy(rows []rbdMirrorSnapshotRow, checkpoint SnapshotCheckpoint) (SnapshotCopy, error) {
	result := SnapshotCopy{Checkpoint: checkpoint}
	for _, row := range rows {
		ns := row.Namespace
		if *ns.Type != "mirror" {
			continue
		}
		// A primary snapshot of the destination's own primary time names no
		// source, demoted or not.
		named := ns.PrimaryMirrorUUID != nil && ns.PrimarySnapID != nil
		selected := named && *ns.PrimaryMirrorUUID == checkpoint.SourceMirrorUUID && *ns.PrimarySnapID == checkpoint.SnapshotID
		switch {
		case ns.State == nil:
			result.Unresolved++
		case *ns.State == "primary" || *ns.State == "demoted" && !selected:
		case *ns.State != "non-primary" || !named:
			result.Unresolved++
		case selected:
			if result.LocalID != 0 {
				return SnapshotCopy{}, rbdImageGuardError("RBD destination image has two copies of the checkpoint")
			}
			result.LocalID, result.Complete = *row.ID, ns.Complete
		}
	}
	return result, nil
}
