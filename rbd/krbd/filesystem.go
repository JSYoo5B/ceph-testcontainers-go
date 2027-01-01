package krbd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelowner"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/krbdconfig"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/google/uuid"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// Filesystem selects how Run prepares a mounted filesystem. Use Ext4, XFS or Btrfs,
// by value or non-nil pointer. WithConfig copies the configuration and snapshot source.
// A nil interface selects raw mapping. Other implementations are refused.
type Filesystem interface{ filesystem() }

func (Ext4) filesystem() {}

// XFS selects a single-device, whole-image XFS filesystem. SizeMiB,
// FormatImage, UID, GID and Mode have the same meanings as on Ext4.
// Use a formatter with mkfs.xfs, GNU dd and writable temporary space for
// a sparse filesystem image. Allow enough space for the default geometry
// (for example 512 MiB with xfsprogs 6.6). For a clone set only Source.
// The seed must be cleanly unmounted before taking its snapshot. Clones
// mount with nouuid so two children can retain the same on-disk UUID.
// Ownership still depends on the image, mapping and mount identities.
type XFS struct {
	SizeMiB     int
	FormatImage string
	UID, GID    int
	Mode        fs.FileMode
	Source      *SnapshotSource
}

func (XFS) filesystem() {}

// Btrfs selects a whole-device, single-member Btrfs top-level tree.
// Fields have the same meaning as on Ext4. Use mkfs.btrfs in FormatImage
// and allow space for metadata (512 MiB with btrfs-progs 6.2).
// For a clean snapshot set only Source. The engine must support temporary
// FSIDs. Run neither formats clones nor changes their on-disk UUIDs.
type Btrfs struct {
	SizeMiB     int
	FormatImage string
	UID, GID    int
	Mode        fs.FileMode
	Source      *SnapshotSource
}

func (Btrfs) filesystem() {}

func btrfsCommand(id string, _ int) string {
	return "mkfs.btrfs -q -K -U " + id + " " + formatDevice + " </dev/null 2>&1"
}

// Ext4 configures the filesystem mode of Run: a fresh ext4
// filesystem on a new image (SizeMiB and FormatImage), or the ext4
// filesystem of an existing snapshot in a new clone of it (Source). Either
// way the new image is Config.Image in Config.Pool and Config.Namespace,
// which must not exist yet, and the fixture owns it, its mapping and its
// mount until Terminate.
type Ext4 struct {
	// SizeMiB is the size of a fresh image in MiB. It excludes Source.
	SizeMiB int
	// FormatImage is the image of the container that formats a fresh
	// image. It needs sh, sleep and mkfs.ext4, and the container gets the owned
	// device only: no privilege, network, credential or other device. The
	// Ceph role images have no mkfs.ext4; any image with e2fsprogs does.
	FormatImage string
	// UID and GID own the root directory of a fresh filesystem and Mode is
	// its permission bits; zero is 0o755. A consumer that runs as UID can
	// write to the root directory without privilege. They must be zero with
	// Source: a clone keeps its snapshot's owners and permissions.
	UID, GID int
	Mode     fs.FileMode
	// Source selects a clone of an existing snapshot that holds a
	// whole-device ext4 filesystem. Nothing is formatted in this mode.
	Source *SnapshotSource
}

// SnapshotSource is an existing snapshot of the fixture cluster. The caller
// prepares it, makes its filesystem consistent, protects it when the
// cluster's clone format needs that, and keeps it until every clone of it
// is terminated: Run neither protects, unprotects, flattens nor removes it,
// and changes no image feature.
type SnapshotSource struct {
	// Pool is the snapshot's RBD pool, Namespace the optional RBD
	// namespace, Image the image and Snapshot the snapshot name.
	Pool, Namespace, Image, Snapshot string
	// ImageID and SnapshotID, when set, pin the source that the caller
	// prepared: Run refuses an image or snapshot that now has another ID
	// under the same names. Run fills them in PreparedImage.Parent.
	ImageID    string
	SnapshotID uint64
}

// PreparedImage is the image that Run created in filesystem mode.
type PreparedImage struct {
	// Pool, Namespace and Name locate the image; ID is its native image ID,
	// which Terminate removes it by.
	Pool, Namespace, Name, ID string
	// Parent is the source snapshot of a clone, with the native IDs that Run
	// verified as the clone's parent, and nil for a fresh image.
	Parent *SnapshotSource
}

const (
	formatDevice = "/dev/xvdb"
	// reservedPrefix names an image while Run creates it: the record ID
	// makes the name the fixture's own, so an image under it is the
	// fixture's even when the reply of its creation was lost.
	reservedPrefix = "ctg-fs-"
)

// The errno values that rbd reports, as its exit code unless noted.
const (
	// enoent is a missing image, pool or namespace.
	enoent = 2
	// enxio is an image with features that the kernel client does not
	// support.
	enxio = 6
	// ebusy is an image that is still in use, such as by a watcher.
	ebusy = 16
	// eexist is a taken name.
	eexist = 17
	// enotsupp is the kernel-internal ENOTSUPP. rbd device map prints it in
	// full and exits with its low byte.
	enotsupp = 524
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

// filesystemPlan separates the image lifecycle inputs from type-specific
// formatting. The value is a private copy, including the source identity.
type filesystemPlan struct {
	value         Filesystem
	kind          string
	SizeMiB       int
	FormatImage   string
	Mode          fs.FileMode
	UID, GID      int
	Source        *SnapshotSource
	formatCommand func(string, int) string
}

func filesystemOf(value any) (filesystemPlan, error) {
	switch f := value.(type) {
	case *Btrfs:
		if f != nil {
			return filesystemOf(*f)
		}
	case Btrfs:
		f.Source = copySource(f.Source)
		return filesystemPlan{value: f, kind: "btrfs", SizeMiB: f.SizeMiB, FormatImage: f.FormatImage, Mode: f.Mode, UID: f.UID, GID: f.GID, Source: f.Source, formatCommand: btrfsCommand}, nil
	case *XFS:
		if f != nil {
			return filesystemOf(*f)
		}
	case XFS:
		f.Source = copySource(f.Source)
		return filesystemPlan{value: f, kind: "xfs", SizeMiB: f.SizeMiB, FormatImage: f.FormatImage, Mode: f.Mode, UID: f.UID, GID: f.GID, Source: f.Source, formatCommand: xfsCommand}, nil
	case *Ext4:
		if f != nil {
			return filesystemOf(*f)
		}
	case Ext4:
		f.Source = copySource(f.Source)
		return filesystemPlan{value: f, kind: "ext4", SizeMiB: f.SizeMiB, FormatImage: f.FormatImage, Mode: f.Mode, UID: f.UID, GID: f.GID, Source: f.Source, formatCommand: ext4Command}, nil
	}
	return filesystemPlan{}, fmt.Errorf("unsupported or nil filesystem configuration %T", value)
}

func copySource(source *SnapshotSource) *SnapshotSource {
	if source == nil {
		return nil
	}
	copied := *source
	return &copied
}

// Direct mkfs.xfs tries to set the block device sector size. Keep the
// formatter unprivileged by staging a sparse regular file in its own layer.
// Only a new blank mapping may receive the sparse copy. Leave the source
// in the container so interruption needs no extra cleanup operation.
func xfsCommand(id string, sizeMiB int) string {
	return fmt.Sprintf(`set -e
mkdir /tmp/krbd-%[1]s
cd /tmp/krbd-%[1]s
mkfs.xfs -q -K -m uuid=%[1]s -d file=1,name=volume,size=%[2]dm </dev/null
dd if=volume of=%[3]s bs=1M conv=sparse,fsync`, id, sizeMiB, formatDevice)
}

func ext4Command(id string, _ int) string {
	return "mkfs.ext4 -q -U " + id + " -E nodiscard " + formatDevice + " </dev/null 2>&1"
}

func init() {
	krbdconfig.Requirements = func(value any) (string, string, bool, error) {
		if value == nil {
			return "", "", false, nil
		}
		f, err := filesystemOf(value)
		if err != nil {
			return "", "", false, err
		}
		return f.kind, f.FormatImage, f.Source != nil, f.validate()
	}
}

// validateFilesystem decodes and checks the filesystem of config.
func validateFilesystem(config Config) (filesystemPlan, error) {
	switch {
	case config.Snapshot != "":
		return filesystemPlan{}, errors.New("Filesystem excludes Snapshot; a snapshot is cloned through Source")
	case config.ReadOnly:
		return filesystemPlan{}, errors.New("Filesystem excludes ReadOnly")
	}
	plan, err := filesystemOf(config.Filesystem)
	if err != nil {
		return filesystemPlan{}, err
	}
	return plan, plan.validate()
}

func (f filesystemPlan) validate() error {
	switch {
	case f.Mode&^fs.ModePerm != 0:
		return fmt.Errorf("filesystem Mode %v has bits other than permissions", f.Mode)
	case f.UID < 0 || f.GID < 0:
		return errors.New("UID and GID must not be negative")
	}
	if f.Source == nil {
		switch {
		case f.kind == "btrfs" && f.SizeMiB < 128:
			return errors.New("Btrfs requires at least 128 MiB")
		case f.SizeMiB <= 0:
			return errors.New("SizeMiB must be positive for a fresh filesystem")
		case f.FormatImage == "":
			return errors.New("FormatImage is required for a fresh filesystem")
		}
		return nil
	}
	s := f.Source
	switch {
	case f.SizeMiB != 0 || f.FormatImage != "":
		return errors.New("snapshot Source excludes SizeMiB and FormatImage: a clone is never formatted")
	case f.UID != 0 || f.GID != 0 || f.Mode != 0:
		return errors.New("snapshot Source excludes UID, GID and Mode: a clone keeps its snapshot's owners")
	case !naming.ExistingPool.MatchString(s.Pool):
		return fmt.Errorf("invalid source pool name %q", s.Pool)
	case s.Namespace != "" && !naming.PoolResource.MatchString(s.Namespace):
		return fmt.Errorf("invalid source namespace name %q", s.Namespace)
	case !naming.PoolResource.MatchString(s.Image):
		return fmt.Errorf("invalid source image name %q", s.Image)
	case !naming.PoolResource.MatchString(s.Snapshot):
		return fmt.Errorf("invalid source snapshot name %q", s.Snapshot)
	}
	return nil
}

func imageSpec(pool, namespace, image string) string {
	if namespace != "" {
		return pool + "/" + namespace + "/" + image
	}
	return pool + "/" + image
}

func poolArgs(pool, namespace string) []string {
	args := []string{"--pool", pool}
	if namespace != "" {
		args = append(args, "--namespace", namespace)
	}
	return args
}

// rbd runs the rbd CLI in the helper as the fixture's client.
func (c *Container) rbd(ctx context.Context, op string, args ...string) (supervised.Result, error) {
	if c.runRBD != nil {
		return c.runRBD(args)
	}
	argv := append([]string{"rbd", "--id", c.config.Client.User()}, args...)
	result, err := supervised.Command(ctx, c.Container, "rbd "+args[0], time.Minute, 1<<20, 8<<10, argv...)
	if err != nil {
		return result, kernelowner.Classify(ctx, op, err)
	}
	return result, nil
}

func rbdFailure(op, command string, result supervised.Result) error {
	return &ceph.OperationError{Kind: ceph.ErrNativeFailure, Op: op, Err: fmt.Errorf("%s: %w", command, servicehook.NativeFailure("rbd", result.ExitCode, nil, []byte(lastLine(result.Stderr))))}
}

// A failed mount or ownership syscall has no command exit status.
func kernelFailure(op string, format string, args ...any) error {
	return &ceph.OperationError{Kind: ceph.ErrNativeFailure, Op: op, Err: fmt.Errorf(format, args...)}
}

func invalidRequest(op string, format string, args ...any) error {
	return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: op, Err: fmt.Errorf(format, args...)}
}

// imageInfo is the part of rbd info that the fixture checks.
type imageInfo struct {
	Name   string `json:"name"`
	ID     string `json:"id"`
	Parent *struct {
		Pool      string `json:"pool"`
		Namespace string `json:"pool_namespace"`
		Image     string `json:"image"`
		ID        string `json:"id"`
		Snapshot  string `json:"snapshot"`
		Trash     bool   `json:"trash"`
	} `json:"parent"`
}

// readInfo runs rbd info for an image by name, or by ID when id is set.
func (c *Container) readInfo(ctx context.Context, op, pool, namespace, name, id string) (supervised.Result, error) {
	args := []string{"info", "--format", "json"}
	if id != "" {
		args = append(append(args, poolArgs(pool, namespace)...), "--image-id", id)
	} else {
		args = append(args, imageSpec(pool, namespace, name))
	}
	return c.rbd(ctx, op, args...)
}

func decodeInfo(op, image string, result supervised.Result) (*imageInfo, error) {
	if result.ExitCode != 0 {
		return nil, rbdFailure(op, "info "+image, result)
	}
	var out imageInfo
	if err := json.Unmarshal(result.Stdout, &out); err != nil || out.ID == "" {
		return nil, fmt.Errorf("%s: invalid rbd info output", op)
	}
	return &out, nil
}

// info reads an image that must exist, by name or by ID when id is set.
func (c *Container) info(ctx context.Context, op, pool, namespace, name, id string) (*imageInfo, error) {
	result, err := c.readInfo(ctx, op, pool, namespace, name, id)
	if err != nil {
		return nil, err
	}
	return decodeInfo(op, imageSpec(pool, namespace, name)+id, result)
}

// findImage reads an image like info, and returns nil for an image that
// does not exist.
func (c *Container) findImage(ctx context.Context, op, pool, namespace, name, id string) (*imageInfo, error) {
	result, err := c.readInfo(ctx, op, pool, namespace, name, id)
	if err != nil {
		return nil, err
	}
	if result.ExitCode == enoent {
		image := name
		if id != "" {
			image = "with id " + id
		}
		if missingImageScope(result, pool, namespace) || slices.Contains(strings.Split(string(result.Stderr), "\n"), "rbd: error opening image "+image+": (2) No such file or directory") {
			return nil, nil
		}
	}
	return decodeInfo(op, imageSpec(pool, namespace, name)+id, result)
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
		if err := c.formatterCapability(ctx, f.kind, f.FormatImage); err != nil {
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
	snapshotID, err := c.snapshotID(ctx, op, s.Pool, s.Namespace, s.Image, s.Snapshot)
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

// snapshotID returns the ID of the user snapshot name of an image, or 0.
func (c *Container) snapshotID(ctx context.Context, op, pool, namespace, image, name string) (uint64, error) {
	spec := imageSpec(pool, namespace, image)
	result, err := c.rbd(ctx, op, "snap", "ls", "--format", "json", spec)
	if err != nil {
		return 0, err
	}
	var list []struct {
		ID   uint64 `json:"id"`
		Name string `json:"name"`
	}
	if result.ExitCode != 0 {
		return 0, rbdFailure(op, "snap ls "+spec, result)
	}
	if err := json.Unmarshal(result.Stdout, &list); err != nil {
		return 0, fmt.Errorf("decode rbd snap ls %s: %w", spec, err)
	}

	for _, snap := range list {
		if snap.Name == name {
			return snap.ID, nil
		}
	}
	return 0, nil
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
	snapshotID, err := c.snapshotID(ctx, op, p.Parent.Pool, p.Parent.Namespace, p.Parent.Image, p.Parent.Snapshot)
	if err != nil {
		return err
	}
	if snapshotID != p.Parent.SnapshotID {
		return invalidRequest(op, "the source snapshot %s now has ID %d, not %d: it was replaced while it was cloned", p.Parent.Snapshot, snapshotID, p.Parent.SnapshotID)
	}
	return nil
}

// checkRegistration refuses an engine kernel without the selected filesystem type
// before anything is created: a mount of an unregistered type would ask the
// kernel for a module.
func (c *Container) checkRegistration(ctx context.Context, kind string, clone bool) error {
	result, err := supervised.Command(ctx, c.Container, kind+" probe", 30*time.Second, 64<<10, 8<<10, krbdconfig.RegistrationProbe(kind, clone)...)
	if err != nil {
		return kernelowner.Classify(ctx, operation, err)
	}
	registered, err := krbdconfig.Registered(kind, result.ExitCode, result.Stdout)
	if err != nil {
		return fmt.Errorf("%s: %s probe: %w", operation, kind, servicehook.NativeFailure("cat", result.ExitCode, nil, result.Stderr))
	}
	if registered {
		return nil
	}
	if kind == "btrfs" && clone {
		return &ceph.OperationError{Kind: ceph.ErrEnvironmentUnavailable, Op: operation, Err: errors.New("Btrfs or temporary FSID support unavailable; nothing was created")}
	}
	return &ceph.OperationError{Kind: ceph.ErrEnvironmentUnavailable, Op: operation, Err: fmt.Errorf("the engine kernel has no %s filesystem type registered; nothing was created and no module was requested", kind)}
}

// formatterOptions run a formatter container: no network and an idle main
// process for the execs. With a device, the device is at formatDevice and
// the main process holds it open on descriptor 3 for the container's whole
// life, so the device cannot be unmapped, nor its numbers reused, while the
// formatter can still write to it.
func formatterOptions(device string) []testcontainers.ContainerCustomizer {
	entrypoint := []string{"sleep", "infinity"}
	if device != "" {
		entrypoint = []string{"sh", "-c", "exec 3<>" + formatDevice + " && exec sleep infinity"}
	}
	return []testcontainers.ContainerCustomizer{
		testcontainers.WithEntrypoint(entrypoint...),
		testcontainers.WithCmd(),
		testcontainers.WithHostConfigModifier(func(h *container.HostConfig) {
			h.NetworkMode = "none"
			if device != "" {
				h.Devices = append(h.Devices, container.DeviceMapping{PathOnHost: device, PathInContainer: formatDevice, CgroupPermissions: "rwm"})
			}
		}),
	}
}

// startFormatter starts a formatter container of img and keeps it as a
// fixture resource until dropFormatters removes it: a formatter that could
// not be removed is removed again by Terminate before the device is
// released.
func (c *Container) startFormatter(ctx context.Context, img, device string) (testcontainers.Container, error) {
	ctr, err := testcontainers.Run(ctx, img, formatterOptions(device)...)
	if ctr != nil {
		c.formatters = append(c.formatters, ctr)
	}
	if err != nil {
		return nil, formatterStartError(ctx, err)
	}
	return ctr, nil
}

// Only a missing entrypoint identifies an image problem. Docker may
// return a partial container for other startup failures as well.
func formatterStartError(ctx context.Context, err error) error {
	const op = "format the filesystem image"
	if ctx.Err() == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
		for _, tool := range []string{"sh", "sleep"} {
			if strings.Contains(err.Error(), `exec: "`+tool+`": executable file not found`) {
				return &ceph.OperationError{Kind: ceph.ErrImageCapability, Op: op, Capability: tool, Err: err}
			}
		}
	}
	return kernelowner.Classify(ctx, op, err)
}

// dropFormatters removes the formatter containers, including any process
// that an interrupted exec left in them, and keeps those it could not
// remove.
func (c *Container) dropFormatters(ctx context.Context) error {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	var kept []testcontainers.Container
	var errs []error
	for _, ctr := range c.formatters {
		if err := ctr.Terminate(cleanup); err != nil {
			kept = append(kept, ctr)
			errs = append(errs, fmt.Errorf("remove the formatter %s: %w", ctr.GetContainerID(), err))
		}
	}
	c.formatters = kept
	return errors.Join(errs...)
}

// execFormatter runs script in a formatter and returns its exit code and
// output.
func execFormatter(ctx context.Context, ctr testcontainers.Container, script string, limit time.Duration) (int, string, error) {
	execCtx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	code, reader, err := ctr.Exec(execCtx, []string{"sh", "-c", script}, tcexec.Multiplexed())
	if err != nil {
		return 0, "", err
	}
	data, _ := io.ReadAll(io.LimitReader(reader, 64<<10))
	return code, strings.TrimSpace(string(data)), nil
}

// formatterCapability checks the selected mkfs tool before image creation.
func (c *Container) formatterCapability(ctx context.Context, kind, img string) (err error) {
	ctr, err := c.startFormatter(ctx, img, "")
	defer func() { err = errors.Join(err, c.dropFormatters(ctx)) }()
	if err != nil {
		return err
	}
	code, out, err := execFormatter(ctx, ctr, krbdconfig.FormatterProbe(kind), time.Minute)
	if err != nil {
		return kernelowner.Classify(ctx, "format the filesystem image", err)
	}
	if code != 0 && code != krbdconfig.FormatterMissing {
		return fmt.Errorf("formatter lookup: %w", servicehook.NativeFailure("sh", code, nil, []byte(out)))
	}
	if code != 0 {
		return &ceph.OperationError{Kind: ceph.ErrImageCapability, Op: "format the filesystem image", Capability: krbdconfig.FormatterTools(kind),
			Err: fmt.Errorf("the formatter image %s lacks %s (exit %d: %s); nothing was created", img, krbdconfig.FormatterTools(kind), code, out)}
	}
	return nil
}

// prepareFilesystem formats a fresh image and mounts the filesystem.
func (c *Container) prepareFilesystem(ctx context.Context) error {
	f := c.plan
	spec := map[string]any{}
	if f.Source == nil {
		id := uuid.NewString()
		if err := c.format(ctx, f, id); err != nil {
			return err
		}
		mode := f.Mode
		if mode == 0 {
			mode = 0o755
		}
		spec = map[string]any{"uuid": id, "owner": map[string]int{"uid": f.UID, "gid": f.GID, "mode": int(mode)}}
	}
	return c.mount(ctx, spec)
}

// format starts a formatter container that holds the owned device open,
// checks under the engine lock that the formatter holds the record's own
// mapping and that it is blank, and then formats it with the filesystem
// UUID id. Neither formatter is forced. The formatter is removed before
// format returns, or by Terminate before the device is released.
func (c *Container) format(ctx context.Context, f filesystemPlan, id string) (err error) {
	const op = "format the filesystem image"
	ctr, err := c.startFormatter(ctx, f.FormatImage, c.Device.Path)
	defer func() { err = errors.Join(err, c.dropFormatters(ctx)) }()
	if err != nil {
		return err
	}
	// The main process opens the device right after it starts. The wait
	// needs only the shell's own test and arithmetic, and the sleep that
	// the formatter's entrypoint already requires: -ef compares the device
	// node that the main process holds with the formatter's device node.
	held, _, err := execFormatter(ctx, ctr, "i=0; while [ \"$i\" -lt 100 ]; do [ /proc/1/fd/3 -ef "+formatDevice+" ] && exit 0; sleep 0.1; i=$((i+1)); done; exit 1",
		time.Minute)
	if err != nil {
		return kernelowner.Classify(ctx, op, err)
	}
	if held != 0 {
		return fmt.Errorf("the formatter could not hold the device open: %w; nothing was formatted", servicehook.NativeFailure("sh", held, nil, nil))
	}
	inspected, err := ctr.Inspect(ctx)
	if err != nil {
		return kernelowner.Classify(ctx, op, err)
	}
	if inspected.State == nil || !inspected.State.Running || inspected.State.Pid == 0 {
		return errors.New("the formatter could not hold the device open; nothing was formatted")
	}
	reply, err := kernelowner.Run(ctx, c.Container, op, lockWait, "blank", c.RecordID, strconv.Itoa(inspected.State.Pid), seconds(lockWait))
	if err != nil {
		return kernelowner.Classify(ctx, op, err)
	}
	if reply.Status != kernelowner.StatusOK {
		return kernelowner.Refusal(op, reply)
	}
	code, out, err := execFormatter(ctx, ctr, f.formatCommand(id, f.SizeMiB), c.config.Timeout)
	if err != nil {
		return errors.Join(kernelowner.Classify(ctx, op, err), fmt.Errorf("the outcome of mkfs.%s is unknown; Terminate releases the owned image", f.kind))
	}
	if code != 0 {
		return fmt.Errorf("%s: %w", op, servicehook.NativeFailure("mkfs."+f.kind, code, nil, []byte(out)))
	}
	return nil
}

// mount mounts the filesystem of the owned device through owner.py and
// confirms it in the engine daemon's mount namespace.
func (c *Container) mount(ctx context.Context, spec map[string]any) error {
	const op = "mount the filesystem"
	f := c.plan
	spec["fstype"] = f.kind
	if f.kind == "xfs" && f.Source != nil {
		spec["clone"] = true
	}
	encoded, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	reply, err := kernelowner.Run(ctx, c.Container, op, lockWait+kernelowner.ReleaseBound(c.config.Timeout)+time.Minute, "fsmount", c.RecordID, string(encoded),
		seconds(lockWait))
	if err != nil {
		return errors.Join(kernelowner.Classify(ctx, op, err), errors.New("the outcome of the mount is unknown; Terminate decides by the owner record"))
	}
	switch reply.Status {
	case kernelowner.StatusOK:
	case kernelowner.StatusFailed:
		return kernelFailure(op, "%s; nothing is mounted", reply.Message)
	case kernelowner.StatusRefused:
		return kernelowner.Refusal(op, reply)
	default:
		return fmt.Errorf("%s: %s", op, reply.Message)
	}
	var mounted struct {
		Native     kernelowner.RBDMount `json:"native"`
		OwnerError string               `json:"owner_error"`
	}
	if err := reply.Decode(&mounted); err != nil {
		return fmt.Errorf("%s: decode the mount: %w", op, err)
	}
	c.Mount, c.mounted = kernelclient.RBDMount(mounted.Native), true
	if mounted.OwnerError != "" {
		return kernelFailure(op, "the filesystem is mounted, but its root directory's owner and mode were not set: %s", mounted.OwnerError)
	}
	return nil
}

// requireMount refuses op while the fixture holds no confirmed filesystem
// mount. The caller holds c.mu.
func (c *Container) requireMount(op string) error {
	if !c.mounted || c.released || c.helperOff {
		return invalidRequest(op, "the fixture holds no confirmed filesystem mount")
	}
	return nil
}

// WithMount hands the mounted filesystem of a filesystem fixture to a
// separately started consumer container at target: a bind mount whose
// source is the mount point in the engine daemon's mount namespace, so the
// consumer needs no Ceph or filesystem tool, credential, device or
// privilege. Run the consumer as the configured UID to write to the root
// directory. The consumer's bind keeps the filesystem mounted and the
// device mapped: Terminate the consumer before the fixture, and before
// Remount.
//
//purpose:handoff
func (c *Container) WithMount(target string) testcontainers.CustomizeRequestOption {
	return func(req *testcontainers.GenericContainerRequest) error {
		c.mu.Lock()
		defer c.mu.Unlock()
		const op = "hand off the RBD filesystem"
		if err := c.requireMount(op); err != nil {
			return err
		}
		if !path.IsAbs(target) {
			return invalidRequest(op, "target %q is not absolute", target)
		}
		bind := mount.Mount{Type: mount.TypeBind, Source: c.Mount.MountPoint, Target: target,
			BindOptions: &mount.BindOptions{Propagation: mount.PropagationRPrivate}}
		return testcontainers.WithHostConfigModifier(func(host *container.HostConfig) {
			host.Mounts = append(host.Mounts, bind)
		})(req)
	}
}

// Remount unmounts the filesystem of a filesystem fixture and mounts the
// same device again, without formatting it: the mount is refused unless the
// device still carries the filesystem UUID of the confirmed mount. A test
// uses it to detach and reattach the SUT's data. While a consumer holds the
// mount, the unmount is refused with an error that matches
// kernelclient.ErrUnresolved and nothing changes. On success Mount
// describes the new mount. If the unmount succeeds but the next mount
// fails, only Terminate remains. Remount cannot retry without a confirmed
// mount.
//
//purpose:condition,lifetime
func (c *Container) Remount(ctx context.Context) error {
	if err := clusterutil.LockMutex(ctx, &c.mu); err != nil {
		return err
	}
	defer c.mu.Unlock()
	const op = "remount the RBD filesystem"
	if err := c.requireMount(op); err != nil {
		return err
	}
	reply, err := kernelowner.Run(ctx, c.Container, op, lockWait+kernelowner.ReleaseBound(c.config.Timeout), "fsumount", c.RecordID, seconds(lockWait))
	if err != nil {
		return kernelowner.Classify(ctx, op, err)
	}
	if reply.Status != kernelowner.StatusOK {
		return kernelowner.Refusal(op, reply)
	}
	var result kernelowner.Verdict
	if err := reply.Decode(&result); err != nil {
		return err
	}
	if kernelclient.Outcome(result.Outcome) != kernelclient.OutcomeReleased {
		mounted, device := c.Mount, c.Device
		return &kernelclient.UnresolvedError{Op: op, Resources: []kernelclient.Resource{{ID: c.RecordID, Kind: kernelclient.KindRBDMapping,
			Outcome: kernelclient.Outcome(result.Outcome), Detail: result.Detail, RBDMapping: &device, RBDMount: &mounted, Holders: holders(result.Holders)}}}
	}
	c.mounted = false
	return c.mount(ctx, map[string]any{"uuid": c.Mount.UUID})
}

// ObserveMount reads the filesystem mount of a filesystem fixture again
// from the engine daemon's mount namespace, with every other mount of its
// superblock, such as a consumer's bind of it. It fails with
// ceph.ErrInvalidRequest when the mount is gone, was moved from its point
// or is under another mount there.
//
//purpose:observation,native
func (c *Container) ObserveMount(ctx context.Context) (*kernelclient.RBDMount, []kernelclient.Holder, error) {
	if err := clusterutil.LockMutex(ctx, &c.mu); err != nil {
		return nil, nil, err
	}
	defer c.mu.Unlock()
	const op = "observe the RBD filesystem mount"
	if err := c.requireMount(op); err != nil {
		return nil, nil, err
	}
	reply, err := kernelowner.Run(ctx, c.Container, op, lockWait, "observe", c.RecordID, seconds(lockWait))
	if err != nil {
		return nil, nil, kernelowner.Classify(ctx, op, err)
	}
	if reply.Status != kernelowner.StatusOK {
		return nil, nil, kernelowner.Refusal(op, reply)
	}
	var observed kernelowner.Observation
	if err := reply.Decode(&observed); err != nil {
		return nil, nil, err
	}
	if observed.FS == nil {
		return nil, nil, invalidRequest(op, "the owner record holds no confirmed filesystem mount")
	}
	if observed.FS.State != "present" || observed.FS.Current == nil {
		return nil, holders(observed.FS.Holders), invalidRequest(op, "the mount at %s is %s", c.Mount.MountPoint, observed.FS.State)
	}
	current := kernelclient.RBDMount(*observed.FS.Current)
	current.MountPoint, current.UUID = c.Mount.MountPoint, c.Mount.UUID
	return &current, holders(observed.FS.Holders), nil
}

// removeImage removes the image that Run created, by its ID, after its
// mapping is gone. rbd moves an image to the trash only by name, so it moves
// the owned image under the name that its ID has right now and requires the
// owned ID in the trash afterwards; it removes the trash entry by that ID.
// What it cannot tie to the fixture's own operation it reports and leaves:
// an image under the reserved name after a create whose outcome is unknown,
// and the owned image after a move whose outcome the owned ID in the trash
// did not confirm. It never restores or removes another entry.
func (c *Container) removeImage(ctx context.Context) (err error) {
	const op = "remove the filesystem image"
	o := &c.owned
	if !o.started || o.removed {
		return nil
	}
	if o.kept != nil {
		return o.kept
	}
	defer func() {
		if errors.Is(err, kernelclient.ErrUnresolved) {
			o.kept = err
		}
	}()
	if o.uncertain {
		if err := c.resolveCreate(ctx, op); err != nil || o.removed {
			return err
		}
	}
	p := c.Prepared
	trash, err := c.trash(ctx, op, p.Pool, p.Namespace)
	if err != nil {
		return err
	}
	if o.removed {
		return nil
	}
	if !slices.ContainsFunc(trash, func(e trashEntry) bool { return e.ID == p.ID }) {
		if err := c.trashOwned(ctx, op); err != nil || o.removed {
			return err
		}
	}
	o.moving = ""
	removed, err := c.rbd(ctx, op, append(append([]string{"trash", "rm"}, poolArgs(p.Pool, p.Namespace)...), "--image-id", p.ID)...)
	if err != nil {
		return err
	}
	if removed.ExitCode != 0 {
		return fmt.Errorf("%w; the image stays in the trash", rbdFailure(op, "trash rm "+p.ID, removed))
	}
	o.removed = true
	return nil
}

// resolveCreate ties the image under the reserved name to the fixture after
// a create whose image ID Run did not read. Only a create that reported
// success makes the image there the fixture's; after a create whose outcome
// is unknown or failed, an image or a partial entry under the reserved name
// is reported and kept.
func (c *Container) resolveCreate(ctx context.Context, op string) error {
	o, p := &c.owned, c.Prepared
	spec := imageSpec(p.Pool, p.Namespace, o.reserved)
	found, err := c.findImage(ctx, op, p.Pool, p.Namespace, o.reserved, "")
	if err != nil {
		return err
	}
	if found != nil && o.succeeded {
		return c.claim(op, found)
	}
	if found != nil {
		return retained(op, "the create of %s has no known outcome, and the image %s under that name cannot be tied to it", spec, found.ID)
	}
	listed, err := c.rbd(ctx, op, append([]string{"ls"}, poolArgs(p.Pool, p.Namespace)...)...)
	if err != nil {
		return err
	}
	if missingImageScope(listed, p.Pool, p.Namespace) {
		o.uncertain, o.removed = false, true
		return nil
	}
	if listed.ExitCode != 0 {
		return rbdFailure(op, "ls", listed)
	}
	if slices.Contains(strings.Fields(string(listed.Stdout)), o.reserved) {
		return retained(op, "the name %s is listed without an image that rbd info opens, as an interrupted create leaves it, and no ID ties it to the fixture", spec)
	}
	o.uncertain, o.removed = false, true
	return nil
}

// Exit status 2 alone can also mean a missing keyring or monitor map.
func missingImageScope(result supervised.Result, pool, namespace string) bool {
	if result.ExitCode != enoent {
		return false
	}
	for line := range strings.Lines(string(result.Stderr)) {
		line = strings.TrimSpace(line)
		if line == "rbd: error opening pool '"+pool+"': (2) No such file or directory" ||
			line == "rbd: error opening default pool '"+pool+"'" ||
			(namespace != "" && line == "rbd: namespace '"+namespace+"' does not exist.") {
			return true
		}
	}
	return false
}

type trashEntry struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

// trash lists the trash of a pool namespace.
func (c *Container) trash(ctx context.Context, op, pool, namespace string) ([]trashEntry, error) {
	listed, err := c.rbd(ctx, op, append([]string{"trash", "ls", "--format", "json"}, poolArgs(pool, namespace)...)...)
	if err != nil {
		return nil, err
	}
	if missingImageScope(listed, pool, namespace) {
		c.owned.removed = true
		return nil, nil
	}
	var entries []trashEntry
	if listed.ExitCode != 0 {
		return nil, rbdFailure(op, "trash ls", listed)
	}
	if err := json.Unmarshal(listed.Stdout, &entries); err != nil {
		return nil, fmt.Errorf("decode rbd trash ls: %w", err)
	}

	return entries, nil
}

// trashMoveFailure classifies an rbd trash mv that exited nonzero. librbd
// refuses with EBUSY before it moves anything, such as while the kernel
// client's watch outlives the unmap briefly, so the image stays where it was
// and the move is retried until expired. Any other failure can come after
// librbd added the trash entry and before it removed the image's name, so
// the move has no known outcome. known reports whether the outcome is known.
func trashMoveFailure(op, spec, id string, moved supervised.Result, expired bool) (retry, known bool, err error) {
	if moved.ExitCode != ebusy {
		return false, false, retained(op, "rbd trash mv %s exited %d: %s; the move of the fixture's image %s has no known outcome and may have left its trash entry; trash entries of that name were not restored",
			spec, moved.ExitCode, lastLine(moved.Stderr), id)
	}
	if expired {
		return false, true, fmt.Errorf("%w; the image %s stays", rbdFailure(op, "trash mv "+spec, moved), id)
	}
	return true, true, nil
}

// trashOwned moves the owned image to the trash under the name that its ID
// has now, and requires the owned ID in the trash afterwards: the move of
// that name then moved the owned image. A move whose outcome is unknown, or
// one after which the owned ID is not in the trash, cannot be attributed:
// it may have moved another image that took the name. The image and every
// trash entry then stay as they are, and this and every later call report
// it.
func (c *Container) trashOwned(ctx context.Context, op string) error {
	o, p := &c.owned, c.Prepared
	current, err := c.findImage(ctx, op, p.Pool, p.Namespace, "", p.ID)
	if err != nil {
		return err
	}
	if current == nil {
		o.removed = true
		return nil
	}
	if o.moving != "" {
		return retained(op, "an earlier move of %s to the trash has no known outcome, and the fixture's image %s is %s; trash entries of that name were not restored",
			imageSpec(p.Pool, p.Namespace, o.moving), p.ID, current.Name)
	}
	spec := imageSpec(p.Pool, p.Namespace, current.Name)
	deadline := time.Now().Add(time.Minute)
	for {
		o.moving = current.Name
		moved, err := c.rbd(ctx, op, "trash", "mv", spec)
		if err != nil {
			return err
		}
		if moved.ExitCode == 0 {
			break
		}
		retry, known, err := trashMoveFailure(op, spec, p.ID, moved, time.Now().After(deadline))
		if known {
			o.moving = ""
		}
		if !retry {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s: %w", op, ctx.Err())
		case <-time.After(2 * time.Second):
		}
	}
	after, err := c.trash(ctx, op, p.Pool, p.Namespace)
	if err != nil {
		return err
	}
	if o.removed {
		return nil
	}
	if !slices.ContainsFunc(after, func(e trashEntry) bool { return e.ID == p.ID }) {
		return retained(op, "rbd trash mv %s moved an image other than the fixture's %s; trash entries of that name were not restored", spec, p.ID)
	}
	return nil
}
