package kernelowner

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// cephfsMounted is a CephFS record's mount as owner.py records it.
const cephfsMounted = "00000000-0000-4000-8000-000000000011"

// dockerd adds the engine daemon to the fake /proc: process 100 in mount
// namespace mnt:[1], whose root holds the engine directory. It returns the
// daemon's mountinfo path.
func (e engine) dockerd(t *testing.T) string {
	t.Helper()
	root := filepath.Join(filepath.Dir(e.root), "engine-root")
	if err := os.MkdirAll(filepath.Join(root, "run/ctg-kernel-clients/mounts"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(e.root, "state/records"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(e.root, "state"), filepath.Join(root, "run/ctg-kernel-clients/state")); err != nil {
		t.Fatal(err)
	}
	e.process(t, "100", "dockerd", "mnt:[1]")
	if err := os.Symlink(root, filepath.Join(e.proc, "100/root")); err != nil {
		t.Fatal(err)
	}
	return filepath.Join(e.proc, "100/mountinfo")
}

// process adds a running process to the fake /proc with an empty mount
// table.
func (e engine) process(t *testing.T, pid, comm, mnt string) {
	t.Helper()
	write(t, filepath.Join(e.proc, pid, "comm"), comm+"\n")
	write(t, filepath.Join(e.proc, pid, "stat"), pid+" ("+comm+") S 1 1 1 0 -1")
	write(t, filepath.Join(e.proc, pid, "mountinfo"), "")
	if err := os.MkdirAll(filepath.Join(e.proc, pid, "ns"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(mnt, filepath.Join(e.proc, pid, "ns/mnt")); err != nil {
		t.Fatal(err)
	}
}

// unreadable replaces a file with a directory, which open(2) refuses
// with EISDIR whatever the test's privileges.
func unreadable(t *testing.T, path string) {
	t.Helper()
	if err := os.RemoveAll(path); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(path, 0o755); err != nil {
		t.Fatal(err)
	}
}

// mountLine is a mountinfo line of a CephFS mount of cluster at the point
// of record id.
func mountLine(mountID, dev, id, cluster string) string {
	return mountAt(mountID, dev, "/run/ctg-kernel-clients/mounts/"+id, cluster)
}

// mountAt is a mountinfo line of a CephFS mount of cluster at point.
func mountAt(mountID, dev, point, cluster string) string {
	return mountID + " 28 " + dev + " / " + point + " rw,relatime shared:1 - ceph 10.0.0.2:3300:/ rw,name=kmount,ms_mode=prefer-crc,fsid=" +
		cluster + ",noshare,acl,mds_namespace=kmount\n"
}

// cephfsRecord writes a CephFS record; a confirmed one describes the mount
// with mount ID 50 and superblock 0:50.
func (e engine) cephfsRecord(t *testing.T, id, phase string) {
	t.Helper()
	point := "/run/ctg-kernel-clients/mounts/" + id
	record := map[string]any{"version": 1, "id": id, "kind": "cephfs", "boot": boot, "phase": phase, "created": "2026-12-10T00:00:00Z", "timeout": 20,
		"point": point, "spec": map[string]any{"fsid": fsid, "user": "kmount", "filesystem": "kmount", "root": "/", "hostname": "ctg-kmount-00000000"}}
	if phase == "confirmed" {
		record["native"] = map[string]any{"mount_id": "50", "dev": "0:50", "root": "/", "point": point, "fstype": "ceph", "source": "10.0.0.2:3300:/",
			"options": "rw,name=kmount,ms_mode=prefer-crc,fsid=" + fsid + ",noshare,acl,mds_namespace=kmount", "hostname": "ctg-kmount-00000000"}
	}
	data, _ := json.Marshal(record)
	write(t, filepath.Join(e.root, "state/records", id+".json"), string(data))
}

func requireKept(t *testing.T, e engine, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if _, err := os.Stat(filepath.Join(e.root, "state/records", id+".json")); err != nil {
			t.Errorf("record %s was not kept: %v", id, err)
		}
	}
}

// TestUnreadableEngineMountsKeepRecord keeps a confirmed mount's record as
// inaccessible when the engine daemon's mount table cannot be read, rather
// than reading the failure as an absent mount.
func TestUnreadableEngineMountsKeepRecord(t *testing.T) {
	e := newEngine(t)
	unreadable(t, e.dockerd(t))
	e.cephfsRecord(t, cephfsMounted, "confirmed")
	if got := verdicts(t, e.run(t, "inspect", "5"))[cephfsMounted]; got["outcome"] != "inaccessible" {
		t.Errorf("inspect: %v", got)
	}
	if got := verdicts(t, e.run(t, "recover", "5"))[cephfsMounted]; got["outcome"] != "inaccessible" || got["action"] != "none" {
		t.Errorf("recover: %v", got)
	}
	requireKept(t, e, cephfsMounted)
}

// TestUnreadableHolderNamespace keeps a mount whose holders cannot all be
// read: a mount namespace whose table is unreadable might still use the
// superblock. A process that exited while it was read does not count.
func TestUnreadableHolderNamespace(t *testing.T) {
	e := newEngine(t)
	write(t, e.dockerd(t), mountLine("50", "0:50", cephfsMounted, fsid))
	e.cephfsRecord(t, cephfsMounted, "confirmed")
	// Process 300 exited: its namespace link is left, its stat is gone.
	e.process(t, "300", "sh", "mnt:[3]")
	if err := os.Remove(filepath.Join(e.proc, "300/stat")); err != nil {
		t.Fatal(err)
	}
	unreadable(t, filepath.Join(e.proc, "300/mountinfo"))
	if got := verdicts(t, e.run(t, "inspect", "5"))[cephfsMounted]; got["outcome"] != "orphaned" {
		t.Fatalf("an exited process made the mount %v", got)
	}

	e.process(t, "200", "consumer", "mnt:[2]")
	unreadable(t, filepath.Join(e.proc, "200/mountinfo"))
	if got := verdicts(t, e.run(t, "inspect", "5"))[cephfsMounted]; got["outcome"] != "inaccessible" || !strings.Contains(got["detail"].(string), "process 200") {
		t.Errorf("an unreadable live namespace made the mount %v", got)
	}
	requireKept(t, e, cephfsMounted)
}

// TestUnreadableBootKeepsRecords keeps every record when the engine
// kernel's boot ID cannot be read, rather than retiring them as stale.
func TestUnreadableBootKeepsRecords(t *testing.T) {
	e := newEngine(t)
	e.device(t, mapping("1", "subject", "client4204"))
	e.record(t, orphaned, "confirmed", boot, mapping("1", "subject", "client4204"))
	unreadable(t, filepath.Join(e.proc, "sys/kernel/random/boot_id"))
	if got := verdicts(t, e.run(t, "recover", "5"))[orphaned]; got["outcome"] != "inaccessible" || got["action"] != "none" {
		t.Errorf("recover: %v", got)
	}
	requireKept(t, e, orphaned)
	if _, err := os.Stat(filepath.Join(e.sys, "bus/rbd/devices/1")); err != nil {
		t.Error("recover unmapped a device without its boot")
	}
}

// TestUnreadableRBDAttributeKeepsRecord keeps a confirmed mapping whose
// sysfs identity cannot be read, rather than reading it as another image;
// a device that disappears while it is read is gone.
func TestUnreadableRBDAttributeKeepsRecord(t *testing.T) {
	e := newEngine(t)
	e.device(t, mapping("1", "subject", "client4204"))
	e.record(t, orphaned, "confirmed", boot, mapping("1", "subject", "client4204"))
	unreadable(t, filepath.Join(e.sys, "bus/rbd/devices/1/client_id"))
	if got := verdicts(t, e.run(t, "inspect", "5"))[orphaned]; got["outcome"] != "inaccessible" {
		t.Errorf("inspect: %v", got)
	}
	requireKept(t, e, orphaned)
}

const otherFSID = "0b75ba8c-fed5-4473-9d33-2f4a4a1b2c3d"

// TestCandidateRequiresClusterIdentity leaves an unconfirmed mount record
// ambiguous when the mount at its point has the intent's names but another
// cluster's FSID, and when two mounts are stacked there.
func TestCandidateRequiresClusterIdentity(t *testing.T) {
	t.Parallel()
	for name, table := range map[string]string{
		"other cluster": mountLine("60", "0:60", cephfsMounted, otherFSID),
		"stacked":       mountLine("60", "0:60", cephfsMounted, fsid) + mountLine("61", "0:61", cephfsMounted, fsid),
	} {
		t.Run(name, func(t *testing.T) {
			e := newEngine(t)
			write(t, e.dockerd(t), table)
			e.cephfsRecord(t, cephfsMounted, "intent")
			if got := verdicts(t, e.run(t, "inspect", "5"))[cephfsMounted]; got["outcome"] != "ambiguous" {
				t.Errorf("inspect: %v", got)
			}
			if got := e.run(t, "umount", cephfsMounted, "5"); got["outcome"] != "ambiguous" {
				t.Errorf("umount: %v", got)
			}
			if got := verdicts(t, e.run(t, "recover", "5"))[cephfsMounted]; got["outcome"] != "ambiguous" || got["action"] != "none" {
				t.Errorf("recover: %v", got)
			}
			requireKept(t, e, cephfsMounted)
		})
	}
	e := newEngine(t)
	write(t, e.dockerd(t), mountLine("60", "0:60", cephfsMounted, fsid))
	e.cephfsRecord(t, cephfsMounted, "intent")
	if got := verdicts(t, e.run(t, "inspect", "5"))[cephfsMounted]; got["outcome"] != "orphaned" {
		t.Errorf("the intent's own mount: %v", got)
	}
}

// TestDisplacedMount keeps a confirmed mount that another mount covers at
// its point as ambiguous, since unmounting the point would remove the
// cover. A mount that took the point after the record's mount went, or a
// reused mount ID and device with another cluster, is not the record's.
func TestDisplacedMount(t *testing.T) {
	e := newEngine(t)
	engineMounts := e.dockerd(t)
	e.cephfsRecord(t, cephfsMounted, "confirmed")
	write(t, engineMounts, mountLine("50", "0:50", cephfsMounted, fsid)+mountLine("60", "0:60", cephfsMounted, otherFSID))
	if got := verdicts(t, e.run(t, "inspect", "5"))[cephfsMounted]; got["outcome"] != "ambiguous" {
		t.Errorf("covered: inspect %v", got)
	}
	if got := verdicts(t, e.run(t, "recover", "5"))[cephfsMounted]; got["outcome"] != "ambiguous" || got["action"] != "none" {
		t.Errorf("covered: recover %v", got)
	}
	requireKept(t, e, cephfsMounted)

	for name, table := range map[string]string{
		"replaced":  mountLine("60", "0:60", cephfsMounted, otherFSID),
		"reused id": mountLine("50", "0:50", cephfsMounted, otherFSID),
	} {
		write(t, engineMounts, table)
		if got := verdicts(t, e.run(t, "inspect", "5"))[cephfsMounted]; got["outcome"] != "released" {
			t.Errorf("%s: inspect %v", name, got)
		}
	}
}

// TestMovedMount keeps a confirmed mount that was moved to another path of
// the engine mount namespace as ambiguous, whether its point is left empty
// or another mount took it, and never unmounts the new path.
func TestMovedMount(t *testing.T) {
	for name, table := range map[string]string{
		"point empty": mountAt("50", "0:50", "/srv/moved", fsid),
		"point taken": mountAt("50", "0:50", "/srv/moved", fsid) + mountLine("60", "0:60", cephfsMounted, otherFSID),
	} {
		t.Run(name, func(t *testing.T) {
			e := newEngine(t)
			write(t, e.dockerd(t), table)
			e.cephfsRecord(t, cephfsMounted, "confirmed")
			if got := verdicts(t, e.run(t, "inspect", "5"))[cephfsMounted]; got["outcome"] != "ambiguous" {
				t.Errorf("inspect: %v", got)
			}
			if got := e.run(t, "umount", cephfsMounted, "5"); got["outcome"] != "ambiguous" {
				t.Errorf("umount: %v", got)
			}
			if got := verdicts(t, e.run(t, "recover", "5"))[cephfsMounted]; got["outcome"] != "ambiguous" || got["action"] != "none" {
				t.Errorf("recover: %v", got)
			}
			requireKept(t, e, cephfsMounted)
		})
	}
}

// TestEngineCopyHoldsSuperblock counts another mount of the record's
// superblock in the engine mount namespace, such as a bind copy, as a
// holder: the superblock lives on after the record's own mount is gone, and
// unmounting the record's point would not release it.
func TestEngineCopyHoldsSuperblock(t *testing.T) {
	copied := mountAt("70", "0:50", "/srv/copy", fsid)
	for name, table := range map[string]string{
		"mount gone":    copied,
		"mount present": mountLine("50", "0:50", cephfsMounted, fsid) + copied,
	} {
		t.Run(name, func(t *testing.T) {
			e := newEngine(t)
			write(t, e.dockerd(t), table)
			e.cephfsRecord(t, cephfsMounted, "confirmed")
			got := verdicts(t, e.run(t, "inspect", "5"))[cephfsMounted]
			if got["outcome"] != "retained" || !strings.Contains(jsonText(got["holders"]), "/srv/copy") {
				t.Errorf("inspect: %v", got)
			}
			if got := e.run(t, "umount", cephfsMounted, "5"); got["outcome"] != "retained" {
				t.Errorf("umount: %v", got)
			}
			if got := verdicts(t, e.run(t, "recover", "5"))[cephfsMounted]; got["outcome"] != "retained" || got["action"] != "none" {
				t.Errorf("recover: %v", got)
			}
			requireKept(t, e, cephfsMounted)
		})
	}
}

// TestUnconfirmedMountElsewhere keeps an unconfirmed mount record whose
// point is empty as ambiguous while a mount matching its intent that no
// other record holds survives elsewhere: moved within the engine mount
// namespace, or in another mount namespace. A matching mount that another
// confirmed record describes does not count.
func TestUnconfirmedMountElsewhere(t *testing.T) {
	const other = "00000000-0000-4000-8000-000000000012"
	for name, setup := range map[string]func(e engine, engineMounts string){
		"moved in the engine": func(e engine, engineMounts string) {
			write(t, engineMounts, mountAt("60", "0:60", "/srv/moved", fsid))
		},
		"another namespace": func(e engine, engineMounts string) {
			e.process(t, "200", "consumer", "mnt:[2]")
			write(t, filepath.Join(e.proc, "200/mountinfo"), mountAt("80", "0:60", "/data", fsid))
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEngine(t)
			setup(e, e.dockerd(t))
			e.cephfsRecord(t, cephfsMounted, "intent")
			if got := verdicts(t, e.run(t, "inspect", "5"))[cephfsMounted]; got["outcome"] != "ambiguous" {
				t.Errorf("inspect: %v", got)
			}
			if got := e.run(t, "umount", cephfsMounted, "5"); got["outcome"] != "ambiguous" {
				t.Errorf("umount: %v", got)
			}
			if got := verdicts(t, e.run(t, "recover", "5"))[cephfsMounted]; got["outcome"] != "ambiguous" || got["action"] != "none" {
				t.Errorf("recover: %v", got)
			}
			requireKept(t, e, cephfsMounted)
		})
	}

	e := newEngine(t)
	engineMounts := e.dockerd(t)
	e.cephfsRecord(t, other, "confirmed")
	e.cephfsRecord(t, cephfsMounted, "intent")
	e.process(t, "200", "consumer", "mnt:[2]")
	write(t, engineMounts, mountLine("50", "0:50", other, fsid))
	write(t, filepath.Join(e.proc, "200/mountinfo"), mountAt("80", "0:50", "/data", fsid))
	if got := verdicts(t, e.run(t, "inspect", "5"))[cephfsMounted]; got["outcome"] != "released" {
		t.Errorf("another record's mount made the intent %v", got)
	}
}

// obsoleteRecord writes a confirmed CephFS record whose mount, with mount
// ID 40 and superblock dev of cluster, is no longer there.
func (e engine) obsoleteRecord(t *testing.T, id, dev, cluster string) {
	t.Helper()
	point := "/run/ctg-kernel-clients/mounts/" + id
	record := map[string]any{"version": 1, "id": id, "kind": "cephfs", "boot": boot, "phase": "confirmed", "created": "2026-12-10T00:00:00Z", "timeout": 20,
		"point": point, "spec": map[string]any{"fsid": cluster, "user": "kmount", "filesystem": "kmount", "root": "/", "hostname": "ctg-kmount-00000001"},
		"native": map[string]any{"mount_id": "40", "dev": dev, "root": "/", "point": point, "fstype": "ceph", "source": "10.0.0.2:3300:/",
			"options": "rw,name=kmount,ms_mode=prefer-crc,fsid=" + cluster + ",noshare,acl,mds_namespace=kmount", "hostname": "ctg-kmount-00000001"}}
	data, _ := json.Marshal(record)
	write(t, filepath.Join(e.root, "state/records", id+".json"), string(data))
}

// TestRecycledDeviceOfObsoleteRecord keeps an unconfirmed mount record
// ambiguous when the mount matching its intent, moved away from its point,
// has the device number that an obsolete record stored: the kernel reuses
// anonymous device numbers, so the stored number claims nothing unless that
// record's mount exists now.
func TestRecycledDeviceOfObsoleteRecord(t *testing.T) {
	const obsolete = "00000000-0000-4000-8000-000000000013"
	for name, cluster := range map[string]string{"other cluster": otherFSID, "same cluster": fsid} {
		t.Run(name, func(t *testing.T) {
			e := newEngine(t)
			write(t, e.dockerd(t), mountAt("60", "0:50", "/srv/moved", fsid))
			e.obsoleteRecord(t, obsolete, "0:50", cluster)
			e.cephfsRecord(t, cephfsMounted, "intent")
			if got := verdicts(t, e.run(t, "inspect", "5"))[cephfsMounted]; got["outcome"] != "ambiguous" {
				t.Errorf("inspect: %v", got)
			}
			if got := e.run(t, "umount", cephfsMounted, "5"); got["outcome"] != "ambiguous" {
				t.Errorf("umount: %v", got)
			}
			if got := verdicts(t, e.run(t, "recover", "5"))[cephfsMounted]; got["outcome"] != "ambiguous" || got["action"] != "none" {
				t.Errorf("recover: %v", got)
			}
			requireKept(t, e, cephfsMounted)
		})
	}
}

// TestRecycledMappingIdentity keeps an unconfirmed mapping record ambiguous
// when a new mapping of its image has the device ID and client ID that
// another record or its own before snapshot stored for a mapping of another
// cluster: neither number alone names a mapping.
func TestRecycledMappingIdentity(t *testing.T) {
	const intent = "00000000-0000-4000-8000-000000000014"
	foreign := mapping("1", "subject", "client4204")
	foreign["cluster_fsid"] = otherFSID
	for name, setup := range map[string]func(e engine){
		"another record": func(e engine) {
			e.record(t, orphaned, "confirmed", boot, foreign)
			e.record(t, intent, "intent", boot, nil)
		},
		"before snapshot": func(e engine) {
			e.record(t, intent, "intent", boot, nil, foreign)
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEngine(t)
			e.device(t, mapping("1", "subject", "client4204"))
			setup(e)
			if got := verdicts(t, e.run(t, "inspect", "5"))[intent]; got["outcome"] != "ambiguous" {
				t.Errorf("inspect: %v", got)
			}
			if got := e.run(t, "unmap", intent, "5"); got["outcome"] != "ambiguous" {
				t.Errorf("unmap: %v", got)
			}
			requireKept(t, e, intent)
		})
	}
}

// TestReplacedPointKept releases a confirmed mount whose point another
// mount took, from umount and from recover, and keeps that point: an rmdir
// from outside the engine's mount namespace would detach the other mount.
func TestReplacedPointKept(t *testing.T) {
	cover := cephfsMounted
	tmpfs := "90 28 0:90 / /run/ctg-kernel-clients/mounts/" + cover + " rw,relatime - tmpfs ctg-cover rw\n"
	for name, args := range map[string][]string{"umount": {"umount", cover, "5"}, "recover": {"recover", "5"}} {
		t.Run(name, func(t *testing.T) {
			e := newEngine(t)
			write(t, e.dockerd(t), tmpfs)
			e.cephfsRecord(t, cover, "confirmed")
			point := filepath.Join(filepath.Dir(e.root), "engine-root/run/ctg-kernel-clients/mounts", cover)
			if err := os.MkdirAll(point, 0o755); err != nil {
				t.Fatal(err)
			}
			reply := e.run(t, args...)
			got := reply
			if name == "recover" {
				got = verdicts(t, reply)[cover]
			}
			if got["outcome"] != "released" {
				t.Errorf("%s: %v", name, got)
			}
			if _, err := os.Stat(point); err != nil {
				t.Errorf("the point that another mount took was removed: %v", err)
			}
		})
	}
}
