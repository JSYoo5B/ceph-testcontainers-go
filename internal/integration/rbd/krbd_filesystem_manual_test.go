package rbd_test

import (
	"context"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
	"github.com/testcontainers/testcontainers-go"
)

// The tests of this batch map through the engine kernel's RBD client and
// mount ext4, XFS or Btrfs in the engine daemon's mount namespace. They load no module:
// an engine without the rbd driver is reported and skipped, and one without
// ext4 fails. Missing XFS or Btrfs fails on hosted runners and skips locally. Formatters use
// debian:bookworm-slim with e2fsprogs or a test build with xfsprogs or btrfs-progs.

func TestKRBDFilesystem(t *testing.T) {
	testgate.Manual(t)
	testKRBDFilesystem(t)
}

func TestHostNetworkKRBDFilesystem(t *testing.T) {
	testgate.Manual(t)
	testKRBDFilesystem(t, ceph.WithHostNetwork())
}

func TestKRBDFilesystemRefusals(t *testing.T) {
	testgate.Manual(t)
	testKRBDFilesystemRefusals(t)
}

func TestKRBDFilesystemFailures(t *testing.T) {
	testgate.Manual(t)
	testKRBDFilesystemFailures(t)
}

func TestKRBDFilesystemOwnerLoss(t *testing.T) {
	testgate.Manual(t)
	testKRBDFilesystemOwnerLoss(t)
}

func TestKRBDFilesystemClones(t *testing.T) {
	testgate.Manual(t)
	testKRBDFilesystemClones(t)
}

func TestKRBDFilesystemCloneNamespace(t *testing.T) {
	testgate.Manual(t)
	testKRBDFilesystemCloneNamespace(t)
}

func TestHostNetworkKRBDFilesystemClones(t *testing.T) {
	testgate.Manual(t)
	testKRBDFilesystemClones(t, ceph.WithHostNetwork())
}

func TestKRBDFilesystemCloneRefusals(t *testing.T) {
	testgate.Manual(t)
	testKRBDFilesystemCloneRefusals(t)
}

func TestKRBDFilesystemLiveGrowth(t *testing.T) {
	testgate.Manual(t)
	testKRBDFilesystemLiveGrowth(t)
}

// TestKRBDFilesystemXFS exercises only engines that already register XFS.
func TestKRBDFilesystemXFS(t *testing.T) {
	testgate.Manual(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	probe := startContainer(t, ctx, fsConsumerImage)
	if !slices.Contains(strings.Fields(fsMust(t, ctx, probe, "cat /proc/filesystems")), "xfs") {
		if os.Getenv("RUNNER_ENVIRONMENT") == "github-hosted" {
			t.Fatal("the hosted runner must register XFS before the krbd filesystem batch")
		}
		t.Skip("the engine does not register XFS")
	}
	tools := buildFilesystemTools(t, ctx, map[string]string{"Dockerfile": "FROM " + fsToolImage + "\nRUN apt-get update && apt-get install -y --no-install-recommends xfsprogs && rm -rf /var/lib/apt/lists/*\n"})
	version := startContainer(t, ctx, tools)
	t.Logf("KRBD_FS_XFS_VERSION %s", fsMust(t, ctx, version, "uname -r && mkfs.xfs -V && xfs_growfs -V"))
	fresh := krbd.XFS{SizeMiB: 512, FormatImage: tools, UID: 1000, GID: 1000, Mode: 0o750}
	for _, mode := range harness.NetworkModes(t, "bridge", "host") {
		t.Run(mode.Name, func(t *testing.T) {
			var opts []testcontainers.ContainerCustomizer
			if mode.Host {
				opts = append(opts, ceph.WithHostNetwork())
			}
			t.Run("fresh", func(t *testing.T) { checkFreshFilesystem(t, "xfs", fresh, opts...) })
			t.Run("clones", func(t *testing.T) { checkTreeClones(t, tools, "xfs", false, opts...) })
			t.Run("growth", func(t *testing.T) { checkTreeGrowth(t, fresh, fresh.FormatImage, fresh.SizeMiB, opts...) })
			t.Run("owner-loss", func(t *testing.T) { checkFilesystemOwnerLoss(t, fresh, opts...) })
		})
	}
}

// TestKRBDFilesystemBtrfs exercises only engines that already register Btrfs.
func TestKRBDFilesystemBtrfs(t *testing.T) {
	testgate.Manual(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	probe := startContainer(t, ctx, fsConsumerImage)
	if !slices.Contains(strings.Fields(fsMust(t, ctx, probe, "cat /proc/filesystems")), "btrfs") {
		if os.Getenv("RUNNER_ENVIRONMENT") == "github-hosted" {
			t.Fatal("the hosted runner must register Btrfs before the krbd filesystem batch")
		}
		t.Skip("the engine does not register Btrfs")
	}
	tools := buildFilesystemTools(t, ctx, map[string]string{"Dockerfile": "FROM " + fsToolImage + "\nRUN apt-get update && apt-get install -y --no-install-recommends btrfs-progs && rm -rf /var/lib/apt/lists/*\n"})
	version := startContainer(t, ctx, tools)
	t.Logf("KRBD_FS_BTRFS_VERSION %s", fsMust(t, ctx, version, "uname -r && mkfs.btrfs -V && btrfs version"))
	fresh := krbd.Btrfs{SizeMiB: 512, FormatImage: tools, UID: 1000, GID: 1000, Mode: 0o750}
	for _, mode := range harness.NetworkModes(t, "bridge", "host") {
		t.Run(mode.Name, func(t *testing.T) {
			var opts []testcontainers.ContainerCustomizer
			if mode.Host {
				opts = append(opts, ceph.WithHostNetwork())
			}
			t.Run("fresh", func(t *testing.T) { checkFreshFilesystem(t, "btrfs", fresh, opts...) })
			t.Run("clones", func(t *testing.T) { checkTreeClones(t, tools, "btrfs", mode.Host, opts...) })
			t.Run("growth", func(t *testing.T) { checkTreeGrowth(t, fresh, tools, fresh.SizeMiB, opts...) })
			t.Run("owner-loss", func(t *testing.T) { checkFilesystemOwnerLoss(t, fresh, opts...) })
		})
	}
}
