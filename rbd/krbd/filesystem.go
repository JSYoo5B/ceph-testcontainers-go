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
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelowner"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/google/uuid"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/mount"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// Filesystem configures the filesystem mode of Run: a fresh ext4
// filesystem on a new image (SizeMiB and FormatImage), or the ext4
// filesystem of an existing snapshot in a new clone of it (Source). Either
// way the new image is Config.Image in Config.Pool and Config.Namespace,
// which must not exist yet, and the fixture owns it, its mapping and its
// mount until Terminate.
type Filesystem struct {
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
	// enoent and eexist are the exit codes of rbd for a missing image and
	// a taken name.
	enoent = 2
	eexist = 17
	ebusy  = 16
)

// ownedImage is the state of the image that Run creates.
type ownedImage struct {
	// started is set once a create was issued, after the reserved name was
	// found free; uncertain while its outcome is unknown, with id empty.
	started, uncertain bool
	reserved           string
	removed            bool
}

func validateFilesystem(config Config) error {
	f := config.Filesystem
	switch {
	case config.Snapshot != "":
		return errors.New("Filesystem excludes Snapshot; a snapshot is cloned through Filesystem.Source")
	case config.ReadOnly:
		return errors.New("Filesystem excludes ReadOnly")
	case f.Mode&^fs.ModePerm != 0:
		return fmt.Errorf("Filesystem.Mode %v has bits other than permissions", f.Mode)
	case f.UID < 0 || f.GID < 0:
		return errors.New("Filesystem.UID and GID must not be negative")
	}
	if f.Source == nil {
		switch {
		case f.SizeMiB <= 0:
			return errors.New("Filesystem.SizeMiB must be positive for a fresh filesystem")
		case f.FormatImage == "":
			return errors.New("Filesystem.FormatImage is required for a fresh filesystem")
		}
		return nil
	}
	s := f.Source
	switch {
	case f.SizeMiB != 0 || f.FormatImage != "":
		return errors.New("Filesystem.Source excludes SizeMiB and FormatImage: a clone is never formatted")
	case f.UID != 0 || f.GID != 0 || f.Mode != 0:
		return errors.New("Filesystem.Source excludes UID, GID and Mode: a clone keeps its snapshot's owners")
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
	argv := append([]string{"rbd", "--id", c.config.Client.User()}, args...)
	result, err := supervised.Command(ctx, c.Container, "rbd "+args[0], time.Minute, 1<<20, 8<<10, argv...)
	if err != nil {
		return result, kernelowner.Classify(ctx, op, err)
	}
	return result, nil
}

func nativeFailure(op string, format string, args ...any) error {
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

// info reads an image by name, or by ID when id is set. It returns nil for
// an image that does not exist.
func (c *Container) info(ctx context.Context, op, pool, namespace, name, id string) (*imageInfo, error) {
	args := []string{"info", "--format", "json"}
	if id != "" {
		args = append(append(args, poolArgs(pool, namespace)...), "--image-id", id)
	} else {
		args = append(args, imageSpec(pool, namespace, name))
	}
	result, err := c.rbd(ctx, op, args...)
	if err != nil {
		return nil, err
	}
	if result.ExitCode == enoent {
		return nil, nil
	}
	if result.ExitCode != 0 {
		return nil, nativeFailure(op, "rbd info %s%s exited %d: %s", imageSpec(pool, namespace, name), id, result.ExitCode, lastLine(result.Stderr))
	}
	var out imageInfo
	if err := json.Unmarshal(result.Stdout, &out); err != nil || out.ID == "" {
		return nil, fmt.Errorf("%s: invalid rbd info output", op)
	}
	return &out, nil
}

// prepareImage creates the image of the filesystem mode: it checks that the
// destination name is free and, for a clone, captures the source's IDs,
// creates the image under the reserved name, reads its ID and renames it
// to Config.Image.
func (c *Container) prepareImage(ctx context.Context) error {
	const op = "create the filesystem image"
	config, f := c.config, c.config.Filesystem
	if err := c.ext4Registered(ctx); err != nil {
		return err
	}
	if f.Source == nil {
		if err := c.formatterCapability(ctx, f.FormatImage); err != nil {
			return err
		}
	}
	taken, err := c.info(ctx, op, config.Pool, config.Namespace, config.Image, "")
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
	if squatter, err := c.info(ctx, op, config.Pool, config.Namespace, reservedName, ""); err != nil {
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
		return errors.Join(err, fmt.Errorf("the outcome of rbd %s is unknown; Terminate removes an image under the reserved name %s", create[0], reserved))
	}
	if result.ExitCode == eexist {
		// A definite collision: the image under the reserved name was made
		// by someone else after the check, and is never the fixture's.
		c.owned.uncertain, c.owned.removed = false, true
		return invalidRequest(op, "rbd %s found the reserved name %s taken by another image; nothing was created, and that image is not the fixture's", create[0], reserved)
	}
	created, err := c.info(ctx, op, config.Pool, config.Namespace, c.owned.reserved, "")
	if err != nil {
		return err
	}
	if err := c.claim(op, created); err != nil {
		return err
	}
	if result.ExitCode != 0 {
		return createFailure(op, create[0], result, created != nil)
	}
	if created == nil {
		return nativeFailure(op, "rbd %s exited 0 but %s does not exist", create[0], reserved)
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
		return nativeFailure(op, "rbd rename exited %d: %s; Terminate removes the image by its ID", renamed.ExitCode, lastLine(renamed.Stderr))
	}
	c.Prepared.Name = config.Image
	if parent != nil {
		return c.verifyClone(ctx)
	}
	return nil
}

// claim records the image found under the reserved name after the
// fixture's own create as the owned image. Its ownership evidence is the
// reserved name, which carries the record ID and was free right before the
// create, and the image's parent: none for a create, and none or the
// captured source for a clone, whose parent is attached after the image is
// created. An image without that evidence is not claimed and stays.
func (c *Container) claim(op string, found *imageInfo) error {
	o := &c.owned
	if found == nil {
		o.uncertain, o.removed = false, true
		return nil
	}
	source := c.Prepared.Parent
	switch {
	case source == nil && found.Parent != nil,
		source != nil && found.Parent != nil && (found.Parent.ID != source.ImageID || found.Parent.Snapshot != source.Snapshot):
		o.uncertain, o.removed = false, true
		return invalidRequest(op, "the image %s under the reserved name %s does not have the parent of the fixture's %s, so it is not claimed and stays",
			found.ID, imageSpec(c.Prepared.Pool, c.Prepared.Namespace, o.reserved), map[bool]string{true: "create", false: "clone"}[source == nil])
	}
	c.Prepared.ID, o.uncertain = found.ID, false
	return nil
}

// createFailure classifies a create or clone that rbd refused.
func createFailure(op, verb string, result supervised.Result, partial bool) error {
	kind := ceph.ErrNativeFailure
	stderr := string(result.Stderr)
	switch {
	case strings.Contains(stderr, "must be protected") || strings.Contains(stderr, "not protected"):
		kind = ceph.ErrInvalidRequest
	case result.ExitCode == enoent:
		kind = ceph.ErrInvalidRequest
	}
	left := "nothing was created"
	if partial {
		left = "a partial image is left under the reserved name for Terminate"
	}
	return &ceph.OperationError{Kind: kind, Op: op, Err: fmt.Errorf("rbd %s exited %d: %s; %s", verb, result.ExitCode, lastLine(result.Stderr), left)}
}

// sourceIdentity reads the native IDs of the source image and snapshot and
// checks them against the caller's pins.
func (c *Container) sourceIdentity(ctx context.Context) (*SnapshotSource, error) {
	const op = "read the source snapshot"
	s := *c.config.Filesystem.Source
	spec := imageSpec(s.Pool, s.Namespace, s.Image)
	image, err := c.info(ctx, op, s.Pool, s.Namespace, s.Image, "")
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
	if result.ExitCode != 0 || json.Unmarshal(result.Stdout, &list) != nil {
		return 0, nativeFailure(op, "rbd snap ls %s exited %d: %s", spec, result.ExitCode, lastLine(result.Stderr))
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
	child, err := c.info(ctx, op, p.Pool, p.Namespace, p.Name, "")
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

// ext4Registered refuses an engine kernel without the ext4 filesystem type
// before anything is created: a mount of an unregistered type would ask the
// kernel for a module.
func (c *Container) ext4Registered(ctx context.Context) error {
	result, err := supervised.Command(ctx, c.Container, "ext4 probe", 30*time.Second, 64<<10, 8<<10, "cat", "/proc/filesystems")
	if err != nil {
		return kernelowner.Classify(ctx, operation, err)
	}
	for _, line := range strings.Split(string(result.Stdout), "\n") {
		if f := strings.Fields(line); len(f) > 0 && f[len(f)-1] == "ext4" {
			return nil
		}
	}
	return &ceph.OperationError{Kind: ceph.ErrEnvironmentUnavailable, Op: operation,
		Err: errors.New("the engine kernel has no ext4 filesystem type registered; nothing was created and no module was requested")}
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
		return nil, &ceph.OperationError{Kind: ceph.ErrImageCapability, Op: "format the filesystem image", Capability: "sh and sleep", Err: err}
	}
	return ctr, nil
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

// formatterCapability checks that FormatImage has mkfs.ext4 before anything
// is created.
func (c *Container) formatterCapability(ctx context.Context, img string) (err error) {
	ctr, err := c.startFormatter(ctx, img, "")
	defer func() { err = errors.Join(err, c.dropFormatters(ctx)) }()
	if err != nil {
		return err
	}
	code, out, err := execFormatter(ctx, ctr, "command -v mkfs.ext4", time.Minute)
	if err != nil {
		return kernelowner.Classify(ctx, "format the filesystem image", err)
	}
	if code != 0 {
		return &ceph.OperationError{Kind: ceph.ErrImageCapability, Op: "format the filesystem image", Capability: "mkfs.ext4",
			Err: fmt.Errorf("the formatter image %s has no mkfs.ext4 (exit %d: %s); nothing was created", img, code, out)}
	}
	return nil
}

// prepareFilesystem formats a fresh image and mounts the filesystem.
func (c *Container) prepareFilesystem(ctx context.Context) error {
	f := c.config.Filesystem
	spec := map[string]any{}
	if f.Source == nil {
		id := uuid.NewString()
		if err := c.format(ctx, id); err != nil {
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
// UUID id. mkfs.ext4 runs without -F, so it refuses a device that is in
// use. The formatter is removed before format returns, or by Terminate
// before the device is released.
func (c *Container) format(ctx context.Context, id string) (err error) {
	const op = "format the filesystem image"
	ctr, err := c.startFormatter(ctx, c.config.Filesystem.FormatImage, c.Device.Path)
	defer func() { err = errors.Join(err, c.dropFormatters(ctx)) }()
	if err != nil {
		return err
	}
	// The main process opens the device right after it starts.
	held, _, err := execFormatter(ctx, ctr, "for i in $(seq 100); do [ \"$(readlink /proc/1/fd/3)\" = "+formatDevice+" ] && exit 0; sleep 0.1; done; exit 1",
		time.Minute)
	if err != nil {
		return kernelowner.Classify(ctx, op, err)
	}
	if held != 0 {
		return nativeFailure(op, "the formatter could not hold the device open; nothing was formatted")
	}
	inspected, err := ctr.Inspect(ctx)
	if err != nil {
		return kernelowner.Classify(ctx, op, err)
	}
	if inspected.State == nil || !inspected.State.Running || inspected.State.Pid == 0 {
		return nativeFailure(op, "the formatter could not hold the device open; nothing was formatted")
	}
	reply, err := kernelowner.Run(ctx, c.Container, op, lockWait, "blank", c.RecordID, strconv.Itoa(inspected.State.Pid), seconds(lockWait))
	if err != nil {
		return kernelowner.Classify(ctx, op, err)
	}
	if reply.Status != kernelowner.StatusOK {
		return kernelowner.Refusal(op, reply)
	}
	code, out, err := execFormatter(ctx, ctr, "mkfs.ext4 -q -U "+id+" -E nodiscard "+formatDevice+" </dev/null 2>&1", c.config.Timeout)
	if err != nil {
		return errors.Join(kernelowner.Classify(ctx, op, err), errors.New("the outcome of mkfs.ext4 is unknown; Terminate releases the owned image"))
	}
	if code != 0 {
		return nativeFailure(op, "mkfs.ext4 exited %d: %s", code, out)
	}
	return nil
}

// mount mounts the filesystem of the owned device through owner.py and
// confirms it in the engine daemon's mount namespace.
func (c *Container) mount(ctx context.Context, spec map[string]any) error {
	const op = "mount the filesystem"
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
		return nativeFailure(op, "%s; nothing is mounted", reply.Message)
	case kernelowner.StatusRefused:
		return kernelowner.Refusal(op, reply)
	default:
		return fmt.Errorf("%s: %s", op, reply.Message)
	}
	var mounted struct {
		Native     kernelclient.RBDMount `json:"native"`
		OwnerError string                `json:"owner_error"`
	}
	if err := reply.Decode(&mounted); err != nil {
		return fmt.Errorf("%s: decode the mount: %w", op, err)
	}
	c.Mount, c.mounted = mounted.Native, true
	if mounted.OwnerError != "" {
		return nativeFailure(op, "the filesystem is mounted, but its root directory's owner and mode were not set: %s", mounted.OwnerError)
	}
	return nil
}

// WithMount hands the mounted filesystem of a filesystem fixture to a
// separately started consumer container at target: a bind mount whose
// source is the mount point in the engine daemon's mount namespace, so the
// consumer needs no Ceph or filesystem tool, credential, device or
// privilege. Run the consumer as Filesystem.UID to write to the root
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
		if !c.mounted || c.released || c.helperOff {
			return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: op, Err: errors.New("the fixture holds no confirmed filesystem mount")}
		}
		if !path.IsAbs(target) {
			return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: op, Err: fmt.Errorf("target %q is not absolute", target)}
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
// describes the new mount.
//
//purpose:condition,lifetime
func (c *Container) Remount(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	const op = "remount the RBD filesystem"
	if !c.mounted || c.released || c.helperOff {
		return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: op, Err: errors.New("the fixture holds no confirmed filesystem mount")}
	}
	reply, err := kernelowner.Run(ctx, c.Container, op, lockWait+kernelowner.ReleaseBound(c.config.Timeout), "fsumount", c.RecordID, seconds(lockWait))
	if err != nil {
		return kernelowner.Classify(ctx, op, err)
	}
	if reply.Status != kernelowner.StatusOK {
		return kernelowner.Refusal(op, reply)
	}
	var result struct {
		Outcome kernelclient.Outcome  `json:"outcome"`
		Detail  string                `json:"detail"`
		Holders []kernelclient.Holder `json:"holders"`
	}
	if err := reply.Decode(&result); err != nil {
		return err
	}
	if result.Outcome != kernelclient.OutcomeReleased {
		mounted, device := c.Mount, c.Device
		return &kernelclient.UnresolvedError{Op: op, Resources: []kernelclient.Resource{{ID: c.RecordID, Kind: kernelclient.KindRBDMapping,
			Outcome: result.Outcome, Detail: result.Detail, RBD: &device, Mount: &mounted, Holders: result.Holders}}}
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
	c.mu.Lock()
	defer c.mu.Unlock()
	const op = "observe the RBD filesystem mount"
	if !c.mounted || c.released || c.helperOff {
		return nil, nil, &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: op, Err: errors.New("the fixture holds no confirmed filesystem mount")}
	}
	reply, err := kernelowner.Run(ctx, c.Container, op, lockWait, "observe", c.RecordID, seconds(lockWait))
	if err != nil {
		return nil, nil, kernelowner.Classify(ctx, op, err)
	}
	if reply.Status != kernelowner.StatusOK {
		return nil, nil, kernelowner.Refusal(op, reply)
	}
	var observed struct {
		FS *struct {
			State   string                 `json:"state"`
			Current *kernelclient.RBDMount `json:"current"`
			Holders []kernelclient.Holder  `json:"holders"`
		} `json:"fs"`
	}
	if err := reply.Decode(&observed); err != nil {
		return nil, nil, err
	}
	if observed.FS == nil {
		return nil, nil, &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: op, Err: errors.New("the owner record holds no confirmed filesystem mount")}
	}
	if observed.FS.State != "present" || observed.FS.Current == nil {
		return nil, observed.FS.Holders, &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: op, Err: fmt.Errorf("the mount at %s is %s", c.Mount.MountPoint, observed.FS.State)}
	}
	current := *observed.FS.Current
	current.MountPoint, current.UUID = c.Mount.MountPoint, c.Mount.UUID
	return &current, observed.FS.Holders, nil
}

// removeImage removes the image that Run created, by its ID, after its
// mapping is gone. rbd moves an image to the trash only by name: it moves
// the image under its current name, unless the owned ID is already in the
// trash from an earlier attempt, and removes the trash entry with the owned
// ID.
func (c *Container) removeImage(ctx context.Context) error {
	const op = "remove the filesystem image"
	o, p := &c.owned, c.Prepared
	if !o.started || o.removed {
		return nil
	}
	if o.uncertain {
		// An image under the reserved name, which was free before the
		// create, is the one whose create reply was lost.
		created, err := c.info(ctx, op, p.Pool, p.Namespace, o.reserved, "")
		if err != nil {
			return err
		}
		if created == nil {
			return c.removePartial(ctx, op)
		}
		if err := c.claim(op, created); err != nil || o.removed {
			return err
		}
		p = c.Prepared
	}
	before, err := c.trash(ctx, op, p.Pool, p.Namespace)
	if err != nil {
		return err
	}
	// A move whose reply was lost left the image in the trash: it is removed
	// from there by its ID.
	if !slices.ContainsFunc(before, func(e trashEntry) bool { return e.ID == p.ID }) {
		if err := c.trashOwned(ctx, op, before); err != nil || o.removed {
			return err
		}
	}
	removed, err := c.rbd(ctx, op, append(append([]string{"trash", "rm"}, poolArgs(p.Pool, p.Namespace)...), "--image-id", p.ID)...)
	if err != nil {
		return err
	}
	if removed.ExitCode != 0 {
		return nativeFailure(op, "rbd trash rm %s exited %d: %s; the image stays in the trash", p.ID, removed.ExitCode, lastLine(removed.Stderr))
	}
	o.removed = true
	return nil
}

// removePartial removes what a create whose outcome was lost left under the
// reserved name without an image that rbd info can open: rbd lists the name
// once the create has added it, before the image header exists. The
// reserved name was free before the fixture's create, so a name listed
// there without an image is the fixture's partial create; rbd rm removes
// what it has.
func (c *Container) removePartial(ctx context.Context, op string) error {
	o, p := &c.owned, c.Prepared
	listed, err := c.rbd(ctx, op, append([]string{"ls"}, poolArgs(p.Pool, p.Namespace)...)...)
	if err != nil {
		return err
	}
	if listed.ExitCode != 0 {
		return nativeFailure(op, "rbd ls exited %d: %s", listed.ExitCode, lastLine(listed.Stderr))
	}
	if !slices.Contains(strings.Fields(string(listed.Stdout)), o.reserved) {
		o.uncertain, o.removed = false, true
		return nil
	}
	spec := imageSpec(p.Pool, p.Namespace, o.reserved)
	removed, err := c.rbd(ctx, op, "rm", "--no-progress", spec)
	if err != nil {
		return err
	}
	if removed.ExitCode != 0 && removed.ExitCode != enoent {
		return nativeFailure(op, "rbd rm of the partial image %s exited %d: %s; it stays", spec, removed.ExitCode, lastLine(removed.Stderr))
	}
	o.uncertain, o.removed = false, true
	return nil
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
	var entries []trashEntry
	if listed.ExitCode != 0 || json.Unmarshal(listed.Stdout, &entries) != nil {
		return nil, nativeFailure(op, "rbd trash ls exited %d: %s", listed.ExitCode, lastLine(listed.Stderr))
	}
	return entries, nil
}

// trashOwned moves the owned image to the trash under its current name.
// before is the trash before the move: an entry that the move added with
// another ID is an image that took the name meanwhile and is restored,
// while entries that were already in the trash stay as they are.
func (c *Container) trashOwned(ctx context.Context, op string, before []trashEntry) error {
	o, p := &c.owned, c.Prepared
	current, err := c.info(ctx, op, p.Pool, p.Namespace, "", p.ID)
	if err != nil {
		return err
	}
	if current == nil {
		o.removed = true
		return nil
	}
	spec := imageSpec(p.Pool, p.Namespace, current.Name)
	deadline := time.Now().Add(time.Minute)
	for {
		moved, err := c.rbd(ctx, op, "trash", "mv", spec)
		if err != nil {
			return err
		}
		if moved.ExitCode == 0 {
			break
		}
		// The kernel client's watch can outlive the unmap briefly.
		if moved.ExitCode != ebusy || time.Now().After(deadline) {
			return nativeFailure(op, "rbd trash mv %s exited %d: %s; the image %s stays", spec, moved.ExitCode, lastLine(moved.Stderr), p.ID)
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
	var restored []string
	trashed := false
	for _, entry := range after {
		if entry.ID == p.ID {
			trashed = true
		}
		if entry.ID == p.ID || entry.Name != current.Name || slices.ContainsFunc(before, func(e trashEntry) bool { return e.ID == entry.ID }) {
			continue
		}
		args := append(append([]string{"trash", "restore"}, poolArgs(p.Pool, p.Namespace)...), "--image-id", entry.ID)
		if r, err := c.rbd(ctx, op, args...); err != nil || r.ExitCode != 0 {
			return errors.Join(err, nativeFailure(op, "an image %s that took the name %s was moved to the trash and could not be restored", entry.ID, current.Name))
		}
		restored = append(restored, entry.ID)
	}
	if !trashed {
		return invalidRequest(op, "the image %s left the name %s before it was moved to the trash; images %v that took the name were restored, and the image stays",
			p.ID, current.Name, restored)
	}
	return nil
}
