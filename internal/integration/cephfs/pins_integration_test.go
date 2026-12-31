package cephfs_test

import (
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/testcontainers/testcontainers-go"
)

// Pin readback is complemented by native MDS subtree-authority queries. The
// client writes and rereads actual files in fresh Linux libcephfs sessions.
func TestCephFSPins(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		host, network := mode.Host, mode.Name
		t.Run(network, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 16*time.Minute)
			defer cancel()
			opts := []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)), cephfs.WithFilesystems(cephfs.Config{Name: "pins", ActiveMDS: 2})}
			if host {
				opts = append(opts, ceph.WithHostNetwork())
			}
			cluster, client := harness.NewServiceCluster(t, opts...)
			fs := cephfs.Filesystems(cluster)[0]
			if err := fs.WaitReady(ctx); err != nil {
				t.Fatal(err)
			}
			for _, setting := range []ceph.ConfigSetting{
				{Section: "mds", Name: "mds_export_ephemeral_distributed", Value: "true"},
				{Section: "mds", Name: "mds_export_ephemeral_random", Value: "true"},
				{Section: "mds", Name: "mds_export_ephemeral_random_max", Value: "1"},
			} {
				change, err := override.SetConfig(ctx, cluster, setting)
				t.Cleanup(func() {
					cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
					defer stop()
					if err := change.Restore(cleanup); err != nil {
						t.Errorf("restore ephemeral feature configuration: %v", err)
					}
				})
				if err != nil {
					t.Fatal(err)
				}
				cephFSPinWaitConfig(t, ctx, cluster, fs, setting.Name, setting.Value)
			}
			group := createGroupIfSupported(t, ctx, cluster, fs, subvolume.GroupConfig{Name: "export"})
			if group == nil {
				cephFSPinDefaultGroup(t, ctx, cluster, client, fs)
				return
			}
			volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "data", GroupName: group.Name})
			if err != nil {
				t.Fatal(err)
			}
			groupPrior, err := group.PinPolicy(ctx)
			if err != nil {
				t.Fatal(err)
			}
			volumePrior, err := volume.PinPolicy(ctx)
			if err != nil || volumePrior.Path != path.Dir(volume.Path) || volumePrior.Path == volume.Path {
				t.Fatalf("pin query did not address native base directory: %+v error=%v", volumePrior, err)
			}
			for _, kind := range []subvolume.PinType{subvolume.PinDistributed, subvolume.PinRandom} {
				cephFSPinGroupLease(t, ctx, fs, group, subvolume.PinSetting{Type: kind, Value: 0})
				cephFSPinVolumeLease(t, ctx, fs, volume, subvolume.PinSetting{Type: kind, Value: 0})
			}
			control, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "control", GroupName: group.Name})
			if err != nil {
				t.Fatal(err)
			}
			paths := []string{volume.Path, control.Path}
			cephFSPinIO(t, ctx, client, fs.FilesystemName, "write", paths)
			// Without a pin, rank 0 covers both directories through an ancestor.
			// That satisfies no direct expectation, not even one for rank 0.
			groupOnOne, volumeOnZero := cephFSPinOwner(t, ctx, fs, groupPrior, 1), cephFSPinOwner(t, ctx, fs, volumePrior, 0)
			cephFSPinAwaitOwner(t, ctx, cluster, fs, groupOnOne, cephFSPinUncovered)
			cephFSPinAwaitOwner(t, ctx, cluster, fs, volumeOnZero, cephFSPinUncovered)
			groupExport := cephFSPinGroupLease(t, ctx, fs, group, subvolume.PinSetting{Type: subvolume.PinExport, Value: 1})
			cephFSPinWaitAuthority(t, ctx, cluster, fs, map[string]bool{group.Path: true}, 1, subvolume.PinExport)
			cephFSPinAwaitOwner(t, ctx, cluster, fs, groupOnOne, cephFSPinMatched)
			cephFSPinCheckCovered(t, ctx, fs, volume.Path, group.Path, 1)
			cephFSPinCheckCovered(t, ctx, fs, control.Path, group.Path, 1)
			cephFSPinIO(t, ctx, client, fs.FilesystemName, "read", paths)
			// A closer subvolume pin overrides the parent group's rank. Verify
			// actual native authority rather than only the assigned xattr.
			volumeExport := cephFSPinVolumeLease(t, ctx, fs, volume, subvolume.PinSetting{Type: subvolume.PinExport, Value: 0})
			cephFSPinWaitAuthority(t, ctx, cluster, fs, map[string]bool{volumePrior.Path: true}, 0, subvolume.PinExport)
			cephFSPinAwaitOwner(t, ctx, cluster, fs, volumeOnZero, cephFSPinMatched)
			cephFSPinAwaitOwner(t, ctx, cluster, fs, groupOnOne, cephFSPinMatched)
			cephFSPinCheckCovered(t, ctx, fs, volume.Path, volumePrior.Path, 0)
			cephFSPinCheckCovered(t, ctx, fs, control.Path, group.Path, 1)
			cephFSPinIO(t, ctx, client, fs.FilesystemName, "read", paths)
			// Without its own pin, the subvolume follows the group's to rank 1,
			// as a boundary of its own or merged into the group's.
			if err := volumeExport.Restore(ctx); err != nil {
				t.Fatal(err)
			}
			volumeOnOne := volumeOnZero
			volumeOnOne.Rank, volumeOnOne.GID = groupOnOne.Rank, groupOnOne.GID
			cephFSPinAwaitOwner(t, ctx, cluster, fs, volumeOnOne, func(e expect.SubtreeOwnerEvaluation) bool {
				return e.Matched || cephFSPinUncovered(e) && e.Observed.Boundary == group.Path
			})
			cephFSPinAwaitOwner(t, ctx, cluster, fs, groupOnOne, cephFSPinMatched)
			if err := groupExport.Restore(ctx); err != nil {
				t.Fatal(err)
			}
			groupAfter, err := group.PinPolicy(ctx)
			if err != nil || *groupAfter != *groupPrior {
				t.Fatalf("group original export policy/inode not restored: %+v error=%v", groupAfter, err)
			}
			volumeAfter, err := volume.PinPolicy(ctx)
			if err != nil || *volumeAfter != *volumePrior {
				t.Fatalf("subvolume original export policy/inode not restored: %+v error=%v", volumeAfter, err)
			}
			// Removing the pin asks for no migration, so the group may stay on
			// rank 1 or merge into its parent. The reports must agree either way.
			cephFSPinAwaitOwner(t, ctx, cluster, fs, groupOnOne, func(e expect.SubtreeOwnerEvaluation) bool { return e.Matched || cephFSPinUncovered(e) })
			cephFSPinIO(t, ctx, client, fs.FilesystemName, "read", paths)
			for _, kind := range []subvolume.PinType{subvolume.PinDistributed, subvolume.PinRandom} {
				name := string(kind)
				t.Run(name, func(t *testing.T) {
					group, err := subvolume.CreateGroup(ctx, fs, subvolume.GroupConfig{Name: name})
					if err != nil {
						t.Fatal(err)
					}
					prior, err := group.PinPolicy(ctx)
					if err != nil {
						t.Fatal(err)
					}
					cephFSPinGroupLease(t, ctx, fs, group, subvolume.PinSetting{Type: subvolume.PinExport, Value: -1})
					other := subvolume.PinDistributed
					if kind == other {
						other = subvolume.PinRandom
					}
					cephFSPinGroupLease(t, ctx, fs, group, subvolume.PinSetting{Type: other, Value: 0})
					change := cephFSPinGroupLease(t, ctx, fs, group, subvolume.PinSetting{Type: kind, Value: 1})
					var paths []string
					ownedBases := make(map[string]bool)
					for index := range 16 {
						volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: fmt.Sprintf("data-%02d", index), GroupName: group.Name})
						if err != nil {
							t.Fatal(err)
						}
						paths = append(paths, volume.Path)
						ownedBases[path.Dir(volume.Path)] = true
					}
					cephFSPinIO(t, ctx, client, fs.FilesystemName, "write", paths)
					if kind == subvolume.PinDistributed {
						// Distributed pins fragment the group directory itself;
						// its children reside under those dirfrag subtrees. Random
						// pins instead export the descendant directory inodes.
						ownedBases = map[string]bool{group.Path: true}
					}
					cephFSPinWaitAuthority(t, ctx, cluster, fs, ownedBases, -1, kind)
					if kind == subvolume.PinDistributed {
						// The group's fragments are on both ranks, so neither
						// rank owns it, whichever fragment comes first.
						for rank := range 2 {
							cephFSPinAwaitOwner(t, ctx, cluster, fs, cephFSPinOwner(t, ctx, fs, prior, rank), func(e expect.SubtreeOwnerEvaluation) bool {
								return len(e.Mismatches) > 0 && len(e.Mismatches) < len(e.Observed.Fragments) &&
									!slices.ContainsFunc(e.Mismatches, func(m expect.SubtreeOwnerMismatch) bool { return m.Reason != expect.SubtreeOwnerMismatchRank })
							})
						}
					}
					cephFSPinIO(t, ctx, client, fs.FilesystemName, "read", paths)
					if err := change.Restore(ctx); err != nil {
						t.Fatal(err)
					}
					after, err := group.PinPolicy(ctx)
					if err != nil || after.Inode != prior.Inode || (kind == subvolume.PinDistributed && after.Distributed != prior.Distributed) || (kind == subvolume.PinRandom && after.RandomProbability != prior.RandomProbability) {
						t.Fatalf("ephemeral policy restoration changed original field/identity: %+v error=%v", after, err)
					}
					cephFSPinIO(t, ctx, client, fs.FilesystemName, "read", paths)
					t.Logf("native %s pin: owned policy subtrees observed on both active ranks, 16 files retained, original local field restored; distributed pins use group directory fragments and random pins use descendant inodes", kind)
				})
			}
			t.Log("native export pins: parent group rank1 and closer owned subvolume rank0 authority observed, unchanged client bytes and explicit original-value restoration verified")
		})
	}
}

// A live override can still restore its field after a refused removal.
// Recreating both names must allow new overrides without granting the old
// handles authority over the replacements.
func TestCephFSPinRemovalOwnership(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	cluster, _ := harness.NewServiceCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)), cephfs.WithFilesystems(cephfs.Config{Name: "pins"}))
	fs := cephfs.Filesystems(cluster)[0]
	if err := fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	t.Run("outside-value", func(t *testing.T) {
		var target interface {
			OverridePin(context.Context, subvolume.PinSetting) (*subvolume.PinOverrideHandle, error)
			PinPolicy(context.Context) (*subvolume.PinPolicy, error)
			Remove(context.Context) error
		}
		command := "subvolumegroup"
		if group := createGroupIfSupported(t, ctx, cluster, fs, subvolume.GroupConfig{Name: "outside"}); group != nil {
			target = group
		} else {
			volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "outside"})
			if err != nil {
				t.Fatal(err)
			}
			target, command = volume, "subvolume"
		}
		// Three distinct native values distinguish the original policy,
		// the lease's requested pin and the caller's later edit.
		pin, err := target.OverridePin(ctx, subvolume.PinSetting{Type: subvolume.PinRandom, Value: 0.001})
		if err != nil {
			t.Fatal(err)
		}
		harness.MustCeph(t, ctx, cluster, "fs", command, "pin", fs.FilesystemName, "outside", "random", "0.002")
		if err := pin.Restore(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("restore outside edit: %v", err)
		}
		policy, err := target.PinPolicy(ctx)
		if err != nil || policy.RandomProbability != 0.002 {
			t.Fatalf("outside policy: %+v, %v", policy, err)
		}
		if err := target.Remove(ctx); err != nil {
			t.Fatal(err)
		}
	})

	var previous []*subvolume.PinOverrideHandle
	for range 2 {
		group := createGroupIfSupported(t, ctx, cluster, fs, subvolume.GroupConfig{Name: "owned"})
		setting := subvolume.PinSetting{Type: subvolume.PinExport, Value: 0}
		var pins []*subvolume.PinOverrideHandle
		var reads []func(context.Context) (*subvolume.PinPolicy, error)
		if group != nil {
			pins = append(pins, cephFSPinGroupLease(t, ctx, fs, group, setting))
			reads = append(reads, group.PinPolicy)
			if err := group.Remove(ctx); err == nil {
				t.Fatal("removed an empty group with a live override")
			}
		}
		volume, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "data", GroupName: groupNameOf(group)})
		if err != nil {
			t.Fatal(err)
		}
		volumePin := cephFSPinVolumeLease(t, ctx, fs, volume, setting)
		reads = append(reads, volume.PinPolicy)
		if err := volume.Remove(ctx); err == nil {
			t.Fatal("removed a subvolume with a live override")
		}
		for _, old := range previous {
			if err := old.Restore(ctx); err != nil {
				t.Fatal(err)
			}
		}
		for _, read := range reads {
			policy, err := read(ctx)
			if err != nil || policy.ExportRank != 0 {
				t.Fatalf("pin after refused removal or prior lease restore: %+v, %v", policy, err)
			}
		}
		if err := volumePin.Restore(ctx); err != nil {
			t.Fatal(err)
		}
		if err := volume.Remove(ctx); err != nil {
			t.Fatal(err)
		}
		if group != nil {
			if err := pins[0].Restore(ctx); err != nil {
				t.Fatal(err)
			}
			if err := group.Remove(ctx); err != nil {
				t.Fatal(err)
			}
		}
		previous = append(pins, volumePin)
	}
}
