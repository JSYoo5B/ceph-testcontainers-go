package krbd

import (
	"errors"
	"fmt"
	"io/fs"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/krbdconfig"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
)

// Filesystem selects how Run prepares a mounted filesystem. Use Ext4, XFS or Btrfs,
// by value or non-nil pointer. WithConfig copies the configuration and snapshot source.
// A nil interface selects raw mapping. Other implementations are refused.
type Filesystem interface{ filesystem() }

func (Ext4) filesystem() {}

// FormatterMode selects how the formatter of a fresh filesystem behaves in one
// Run. Every mode but FormatterNormal injects a fault and needs a FormatImage
// with the fs-format command of fs helper contract 1, such as
// ghcr.io/jsyoo5b/ceph-testcontainers-fs:v1. Run checks this before it creates
// the image and never formats normally when a fault was requested. After a
// fault the fixture that Run returns holds the image and its mapping without a
// mount, for the test to observe until Terminate.
type FormatterMode string

const (
	// FormatterNormal is the zero value: the matching mkfs tool formats the image.
	FormatterNormal FormatterMode = ""
	// FormatterFailBefore fails before the first write, so the image stays
	// blank. Run returns a *ceph.NativeFailure of fs-format with ExitCode 70.
	// Another exit code means that the formatter failed on its own.
	FormatterFailBefore FormatterMode = "fail-before"
	// FormatterFailAfter writes the whole filesystem and then fails. Run
	// returns the same failure as for FormatterFailBefore.
	FormatterFailAfter FormatterMode = "fail-after"
	// FormatterStall waits before the first write until the context of Run
	// ends or Config.Timeout passes, and Run returns that error. The image stays
	// blank. Config.FormatterStalled reports when the wait began.
	FormatterStall FormatterMode = "stall"
)

// XFS selects a single-device, whole-image XFS filesystem. SizeMiB,
// FormatImage, FormatterMode, UID, GID and Mode have the same meanings as on Ext4.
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

	FormatterMode FormatterMode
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

	FormatterMode FormatterMode
}

func (Btrfs) filesystem() {}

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
	// FormatterMode injects a fault into the format of a fresh image. Zero
	// formats normally. It excludes Source.
	FormatterMode FormatterMode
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

// filesystemPlan separates the image lifecycle inputs from type-specific
// formatting. The value is a private copy, including the source identity.
type filesystemPlan struct {
	value         Filesystem
	kind          string
	SizeMiB       int
	FormatImage   string
	FormatterMode FormatterMode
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
		return filesystemPlan{value: f, kind: "btrfs", SizeMiB: f.SizeMiB, FormatImage: f.FormatImage, FormatterMode: f.FormatterMode, Mode: f.Mode, UID: f.UID, GID: f.GID, Source: f.Source, formatCommand: btrfsCommand}, nil
	case *XFS:
		if f != nil {
			return filesystemOf(*f)
		}
	case XFS:
		f.Source = copySource(f.Source)
		return filesystemPlan{value: f, kind: "xfs", SizeMiB: f.SizeMiB, FormatImage: f.FormatImage, FormatterMode: f.FormatterMode, Mode: f.Mode, UID: f.UID, GID: f.GID, Source: f.Source, formatCommand: xfsCommand}, nil
	case *Ext4:
		if f != nil {
			return filesystemOf(*f)
		}
	case Ext4:
		f.Source = copySource(f.Source)
		return filesystemPlan{value: f, kind: "ext4", SizeMiB: f.SizeMiB, FormatImage: f.FormatImage, FormatterMode: f.FormatterMode, Mode: f.Mode, UID: f.UID, GID: f.GID, Source: f.Source, formatCommand: ext4Command}, nil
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

func init() {
	krbdconfig.Requirements = func(value any) (string, string, string, bool, error) {
		if value == nil {
			return "", "", "", false, nil
		}
		f, err := filesystemOf(value)
		if err != nil {
			return "", "", "", false, err
		}
		return f.kind, f.FormatImage, string(f.FormatterMode), f.Source != nil, f.validate()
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
	if config.FormatterStalled != nil && plan.FormatterMode != FormatterStall {
		return filesystemPlan{}, errors.New("FormatterStalled requires FormatterStall")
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
	switch f.FormatterMode {
	case FormatterNormal, FormatterFailBefore, FormatterFailAfter, FormatterStall:
	default:
		return fmt.Errorf("unknown FormatterMode %q", f.FormatterMode)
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
	case f.FormatterMode != FormatterNormal:
		return errors.New("snapshot Source excludes FormatterMode: a clone is never formatted")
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
