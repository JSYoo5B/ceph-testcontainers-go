package krbd

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

// ownedImage is the state of the image that Run creates.
type ownedImage struct {
	// started is set once a create was issued, after the reserved name was
	// found free; uncertain while no image ID is tied to the fixture.
	started, uncertain bool
	// succeeded is set when the create or clone reported success, so the
	// image under the reserved name is the one it made.
	succeeded bool
	reserved  string
	removed   bool
	// moving is set while a trash move by name has an outcome that the
	// owned image ID in the trash has not confirmed.
	moving string
	// kept is the unresolved outcome of an earlier removal. A later removal
	// returns it and changes nothing, also when a failed helper removal
	// makes Terminate run again.
	kept error
}

// prepareImage creates the image of the filesystem mode: it checks that the
// destination name is free and, for a clone, captures the source's IDs,
// creates the image under the reserved name, reads its ID and renames it
// to Config.Image.
func (c *Container) prepareImage(ctx context.Context) error {
	const op = "create the filesystem image"
	config, f := c.config, c.plan
	if err := c.checkRegistration(ctx, f.kind, f.Source != nil); err != nil {
		return err
	}
	if f.Source == nil {
		if err := c.formatterCapability(ctx, f.kind, f.FormatImage, string(f.FormatterMode)); err != nil {
			return err
		}
	}
	taken, err := c.findImage(ctx, op, config.Pool, config.Namespace, config.Image, "")
	if err != nil {
		return err
	}
	if taken != nil {
		return invalidRequest(op, "image %s already exists with ID %s: Run creates the image of a filesystem fixture itself and never adopts or formats an existing one; nothing was created",
			imageSpec(config.Pool, config.Namespace, config.Image), taken.ID)
	}
	var parent *SnapshotSource
	if f.Source != nil {
		if parent, err = c.sourceIdentity(ctx); err != nil {
			return err
		}
	}
	// The reserved name carries the record ID and must be free before the
	// create: an image found under it afterwards is the fixture's evidence
	// that its own create made it.
	reservedName := reservedPrefix + c.RecordID
	reserved := imageSpec(config.Pool, config.Namespace, reservedName)
	if squatter, err := c.findImage(ctx, op, config.Pool, config.Namespace, reservedName, ""); err != nil {
		return err
	} else if squatter != nil {
		return invalidRequest(op, "the reserved name %s is taken by image %s, which is not the fixture's; nothing was created", reserved, squatter.ID)
	}
	c.owned = ownedImage{started: true, uncertain: true, reserved: reservedName}
	c.Prepared = PreparedImage{Pool: config.Pool, Namespace: config.Namespace, Name: reservedName, Parent: parent}
	var create []string
	if parent == nil {
		create = []string{"create", "--size", strconv.Itoa(f.SizeMiB), reserved}
	} else {
		create = []string{"clone", imageSpec(parent.Pool, parent.Namespace, parent.Image) + "@" + parent.Snapshot, reserved}
	}
	result, err := c.rbd(ctx, op, create...)
	if err != nil {
		return errors.Join(err, fmt.Errorf("the outcome of rbd %s is unknown; Terminate reports and keeps any image under the reserved name %s", create[0], reserved))
	}
	if result.ExitCode == eexist {
		// A definite collision: the image under the reserved name was made
		// by someone else after the check, and is never the fixture's.
		c.owned.uncertain, c.owned.removed = false, true
		return invalidRequest(op, "rbd %s found the reserved name %s taken by another image; nothing was created, and that image is not the fixture's", create[0], reserved)
	}
	if result.ExitCode != 0 {
		// A failed create may leave a partial image, which no reply ties to
		// the fixture: Terminate reports and keeps it.
		return createFailure(op, create[0], result)
	}
	c.owned.succeeded = true
	created, err := c.findImage(ctx, op, config.Pool, config.Namespace, c.owned.reserved, "")
	if err != nil {
		return err
	}
	if created == nil {
		return fmt.Errorf("rbd %s exited 0 but %s does not exist; Terminate reports any image that appears under it", create[0], reserved)
	}
	if err := c.claim(op, created); err != nil {
		return err
	}
	renamed, err := c.rbd(ctx, op, "rename", reserved, imageSpec(config.Pool, config.Namespace, config.Image))
	if err != nil {
		return errors.Join(err, errors.New("the outcome of the rename is unknown; Terminate removes the image by its ID"))
	}
	if renamed.ExitCode == eexist {
		return invalidRequest(op, "image %s was created by someone else while Run prepared its own; Terminate removes only the fixture's image %s",
			imageSpec(config.Pool, config.Namespace, config.Image), created.ID)
	}
	if renamed.ExitCode != 0 {
		return fmt.Errorf("%w; Terminate removes the image by its ID", rbdFailure(op, "rename", renamed))
	}
	// rbd renames by name: the image now under the destination must be the
	// owned ID.
	moved, err := c.findImage(ctx, op, config.Pool, config.Namespace, "", created.ID)
	if err != nil {
		return err
	}
	if moved == nil || moved.Name != config.Image {
		return invalidRequest(op, "after the rename the fixture's image %s is not %s; Terminate removes only that ID", created.ID,
			imageSpec(config.Pool, config.Namespace, config.Image))
	}
	c.Prepared.Name = config.Image
	if parent != nil {
		return c.verifyClone(ctx)
	}
	return nil
}

// claim records the image under the reserved name as the owned image after
// the fixture's create or clone reported success. Its evidence is that
// reply, the reserved name, which carries the record ID and was free right
// before the create, and the parent that the operation gives the image:
// none for a create, the captured source for a clone. An image without that
// evidence is not claimed and stays.
func (c *Container) claim(op string, found *imageInfo) error {
	o, source := &c.owned, c.Prepared.Parent
	switch {
	case source == nil && found.Parent != nil,
		source != nil && (found.Parent == nil || found.Parent.ID != source.ImageID || found.Parent.Snapshot != source.Snapshot):
		return retained(op, "the image %s under the reserved name %s does not have the parent that the fixture's %s gives it", found.ID,
			imageSpec(c.Prepared.Pool, c.Prepared.Namespace, o.reserved), map[bool]string{true: "create", false: "clone"}[source == nil])
	}
	c.Prepared.ID, o.uncertain = found.ID, false
	return nil
}

// retained reports an image that the fixture keeps because it cannot tie
// the image's identity to its own operation. It matches
// kernelclient.ErrUnresolved.
func retained(op, format string, args ...any) error {
	return fmt.Errorf("%s: %w: %s; it stays and was not changed", op, kernelclient.ErrUnresolved, fmt.Sprintf(format, args...))
}

// createFailure classifies a create or clone that rbd refused.
func createFailure(op, verb string, result supervised.Result) error {
	kind := ceph.ErrNativeFailure
	stderr := string(result.Stderr)
	switch {
	case strings.Contains(stderr, "must be protected") || strings.Contains(stderr, "not protected"):
		kind = ceph.ErrInvalidRequest
	case result.ExitCode == enoent:
		kind = ceph.ErrInvalidRequest
	}
	if kind == ceph.ErrNativeFailure {
		return fmt.Errorf("%w; Terminate reports any partial image under the reserved name", rbdFailure(op, verb, result))
	}
	return &ceph.OperationError{Kind: kind, Op: op, Err: fmt.Errorf("rbd %s exited %d: %s; Terminate reports any partial image under the reserved name",
		verb, result.ExitCode, lastLine(result.Stderr))}
}

// sourceIdentity reads the native IDs of the source image and snapshot and
// checks them against the caller's pins.
func (c *Container) sourceIdentity(ctx context.Context) (*SnapshotSource, error) {
	const op = "read the source snapshot"
	s := *c.plan.Source
	spec := imageSpec(s.Pool, s.Namespace, s.Image)
	image, err := c.findImage(ctx, op, s.Pool, s.Namespace, s.Image, "")
	if err != nil {
		return nil, err
	}
	if image == nil {
		return nil, invalidRequest(op, "source image %s does not exist; nothing was created", spec)
	}
	if s.ImageID != "" && image.ID != s.ImageID {
		return nil, invalidRequest(op, "source image %s has ID %s, not the pinned %s: it was replaced; nothing was created", spec, image.ID, s.ImageID)
	}
	snapshotID, err := c.snapshotID(ctx, op, filesystemListing, spec, s.Snapshot)
	if err != nil {
		return nil, err
	}
	switch {
	case snapshotID == 0:
		return nil, invalidRequest(op, "source image %s has no snapshot %q; nothing was created", spec, s.Snapshot)
	case s.SnapshotID != 0 && snapshotID != s.SnapshotID:
		return nil, invalidRequest(op, "source snapshot %s@%s has ID %d, not the pinned %d: it was replaced; nothing was created", spec, s.Snapshot, snapshotID, s.SnapshotID)
	}
	s.ImageID, s.SnapshotID = image.ID, snapshotID
	return &s, nil
}

// verifyClone requires the clone to be the fixture's image with the
// captured source as its parent, and the source snapshot to keep its ID.
func (c *Container) verifyClone(ctx context.Context) error {
	const op = "verify the clone"
	p := c.Prepared
	child, err := c.findImage(ctx, op, p.Pool, p.Namespace, p.Name, "")
	if err != nil {
		return err
	}
	switch {
	case child == nil || child.ID != p.ID:
		return invalidRequest(op, "the clone %s is gone or was replaced", imageSpec(p.Pool, p.Namespace, p.Name))
	case child.Parent == nil:
		return invalidRequest(op, "the clone %s has no parent: its dependency on the source was lost", imageSpec(p.Pool, p.Namespace, p.Name))
	case child.Parent.ID != p.Parent.ImageID || child.Parent.Pool != p.Parent.Pool || child.Parent.Namespace != p.Parent.Namespace || child.Parent.Snapshot != p.Parent.Snapshot:
		return invalidRequest(op, "the clone's parent is %s/%s/%s (ID %s) @%s, not the captured source %s@%s (ID %s)", child.Parent.Pool, child.Parent.Namespace,
			child.Parent.Image, child.Parent.ID, child.Parent.Snapshot, imageSpec(p.Parent.Pool, p.Parent.Namespace, p.Parent.Image), p.Parent.Snapshot, p.Parent.ImageID)
	}
	snapshotID, err := c.snapshotID(ctx, op, filesystemListing, imageSpec(p.Parent.Pool, p.Parent.Namespace, p.Parent.Image), p.Parent.Snapshot)
	if err != nil {
		return err
	}
	if snapshotID != p.Parent.SnapshotID {
		return invalidRequest(op, "the source snapshot %s now has ID %d, not %d: it was replaced while it was cloned", p.Parent.Snapshot, snapshotID, p.Parent.SnapshotID)
	}
	return nil
}
