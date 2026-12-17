package kernelowner

import (
	"encoding/binary"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// filesystemRecord is a kernel RBD record of a filesystem fixture.
const filesystemRecord = "00000000-0000-4000-8000-000000000021"

const fsUUID = "3f0d3c4e-27a1-4b8e-9a43-0a6c2a7c1b55"

// fsPoint is the record's mount point in the engine mount namespace.
const fsPoint = "/run/ctg-kernel-clients/mounts/" + filesystemRecord

// ext4At is a mountinfo line of the ext4 filesystem of /dev/rbd1 (252:16)
// at point.
func ext4At(mountID, point string) string {
	return ext4With(mountID, point, "rw,relatime")
}

// ext4With is ext4At with the superblock options options, which ext4
// changes itself, as when it grows online.
func ext4With(mountID, point, options string) string {
	return mountID + " 28 252:16 / " + point + " rw,relatime shared:1 - ext4 /dev/rbd1 " + options + "\n"
}

// filesystemFixture writes the mapping of /dev/rbd1, the engine daemon and
// a confirmed kernel RBD record whose filesystem mount is in phase (none
// for no mount). It returns the engine's mountinfo path.
func filesystemFixture(t *testing.T, e engine, phase string) string {
	t.Helper()
	engineMounts := e.dockerd(t)
	m := mapping("1", "volume", "client4204")
	e.device(t, m)
	record := map[string]any{"version": 1, "id": filesystemRecord, "kind": "krbd", "boot": boot, "phase": "confirmed", "created": "2026-12-10T00:00:00Z",
		"timeout": 20, "spec": map[string]any{"fsid": fsid, "user": "kernel-rbd", "pool": "krbd", "image": "volume"}, "native": m}
	e.blockDevice(t, "1", ext4Image(4096, fsUUID))
	switch phase {
	case "confirmed":
		record["fs"] = map[string]any{"phase": "confirmed", "fstype": "ext4", "uuid": fsUUID, "native": map[string]any{"mount_id": "90", "dev": "252:16", "root": "/", "point": fsPoint,
			"fstype": "ext4", "source": "/dev/rbd1", "options": "rw,relatime", "uuid": fsUUID}}
	case "intent":
		record["fs"] = map[string]any{"phase": "intent", "fstype": "ext4", "point": fsPoint, "uuid": fsUUID}
	}
	data, _ := json.Marshal(record)
	write(t, filepath.Join(e.root, "state/records", filesystemRecord+".json"), string(data))
	return engineMounts
}

func loadRecord(t *testing.T, e engine) map[string]any {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(e.root, "state/records", filesystemRecord+".json"))
	if err != nil {
		t.Fatal(err)
	}
	var record map[string]any
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatal(err)
	}
	return record
}

// TestFilesystemMountDecidesFirst judges a kernel RBD record by its
// filesystem mount while one is left: a mount nobody else holds is
// orphaned, also after ext4 changed its superblock options, a consumer's
// bind keeps it retained, a covered or moved mount is
// ambiguous, and only a mount that is gone lets the mapping decide. A
// release never unmaps a device whose filesystem it could not unmount.
func TestFilesystemMountDecidesFirst(t *testing.T) {
	for name, tc := range map[string]struct {
		engineTable, consumerTable string
		inspect                    string
	}{
		"mounted":        {ext4At("90", fsPoint), "", "orphaned"},
		"grown":          {ext4With("90", fsPoint, "rw,relatime,mb_optimize_scan=0"), "", "orphaned"},
		"consumer bind":  {ext4At("90", fsPoint), ext4At("91", "/data"), "retained"},
		"grown bind":     {ext4With("90", fsPoint, "rw,relatime,mb_optimize_scan=0"), ext4With("91", "/data", "rw,relatime,mb_optimize_scan=0"), "retained"},
		"engine copy":    {ext4At("90", fsPoint) + ext4At("92", "/srv/copy"), "", "retained"},
		"covered":        {ext4At("90", fsPoint) + mountAt("60", "0:60", fsPoint, fsid), "", "ambiguous"},
		"moved":          {ext4At("90", "/srv/moved"), "", "ambiguous"},
		"mount gone":     {"", "", "orphaned"},
		"held elsewhere": {"", ext4At("91", "/data"), "retained"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEngine(t)
			write(t, filesystemFixture(t, e, "confirmed"), tc.engineTable)
			e.process(t, "200", "consumer", "mnt:[2]")
			write(t, filepath.Join(e.proc, "200/mountinfo"), tc.consumerTable)
			got := verdicts(t, e.run(t, "inspect", "5"))[filesystemRecord]
			if got["outcome"] != tc.inspect {
				t.Fatalf("inspect: %v", got)
			}
			if name == "mount gone" {
				if mount, _ := got["mount"].(map[string]any); mount["uuid"] != fsUUID {
					t.Errorf("the verdict does not name the recorded mount: %v", got)
				}
				return
			}
			recovered := verdicts(t, e.run(t, "recover", "5"))[filesystemRecord]
			if recovered["outcome"] == "released" {
				t.Fatalf("recover released a mapping whose filesystem stays: %v", recovered)
			}
			if _, err := os.Stat(filepath.Join(e.sys, "bus/rbd/devices/1")); err != nil {
				t.Fatalf("recover removed the mapping: %v", err)
			}
			if record := loadRecord(t, e); record["fs"] == nil {
				t.Fatalf("recover dropped the filesystem mount from the record: %v", record)
			}
			unmapped := e.run(t, "unmap", filesystemRecord, "5")
			if unmapped["outcome"] == "released" || !strings.HasPrefix(unmapped["detail"].(string), "the filesystem mount on the device") {
				t.Fatalf("unmap: %v", unmapped)
			}
			requireKept(t, e, filesystemRecord)
		})
	}
}

// TestUnconfirmedFilesystemMount judges a filesystem mount that its owner
// never confirmed by the mount point of its own record: the record's own
// ext4 mount of the device is orphaned, another mount there or a mount of
// the device elsewhere is ambiguous, and an empty point leaves the decision
// to the mapping.
func TestUnconfirmedFilesystemMount(t *testing.T) {
	for name, tc := range map[string]struct {
		engineTable, consumerTable, want string
	}{
		"own mount":         {ext4At("90", fsPoint), "", "orphaned"},
		"other mount":       {mountAt("60", "0:60", fsPoint, fsid), "", "ambiguous"},
		"device elsewhere":  {"", ext4At("91", "/data"), "ambiguous"},
		"never mounted":     {"", "", "orphaned"},
		"device moved away": {ext4At("90", "/srv/moved"), "", "ambiguous"},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEngine(t)
			write(t, filesystemFixture(t, e, "intent"), tc.engineTable)
			e.process(t, "200", "consumer", "mnt:[2]")
			write(t, filepath.Join(e.proc, "200/mountinfo"), tc.consumerTable)
			got := verdicts(t, e.run(t, "inspect", "5"))[filesystemRecord]
			if got["outcome"] != tc.want {
				t.Fatalf("inspect: %v", got)
			}
			if name == "never mounted" && !strings.Contains(got["detail"].(string), "mapping is present") {
				t.Fatalf("an empty point did not leave the verdict to the mapping: %v", got)
			}
		})
	}
}

// TestFilesystemMountNeedsTheMapping judges a confirmed filesystem mount
// only while the record's mapping keeps its whole identity. With the
// mapping unmapped or replaced behind the record, an ext4 mount at the
// record's point with the recorded mount ID, device numbers and source,
// but other superblock options, is a replacement that the kernel reused
// them for: inspect, observe, recover and unmap leave it alone instead of
// taking it for the record's mount and unmounting it.
func TestFilesystemMountNeedsTheMapping(t *testing.T) {
	for name, mapped := range map[string]map[string]any{
		"replaced mapping": mapping("1", "volume", "client4300"),
		"absent mapping":   nil,
	} {
		t.Run(name, func(t *testing.T) {
			setup := func() engine {
				e := newEngine(t)
				write(t, filesystemFixture(t, e, "confirmed"), ext4With("90", fsPoint, "rw,relatime,errors=remount-ro"))
				if err := os.RemoveAll(filepath.Join(e.sys, "bus/rbd/devices/1")); err != nil {
					t.Fatal(err)
				}
				if mapped != nil {
					e.device(t, mapped)
				}
				return e
			}
			e := setup()
			got := verdicts(t, e.run(t, "inspect", "5"))[filesystemRecord]
			if got["outcome"] != "released" {
				t.Fatalf("inspect took the replacement for the record's mount: %v", got)
			}
			observed := e.run(t, "observe", filesystemRecord, "5")
			if fs, _ := observed["fs"].(map[string]any); fs == nil || fs["state"] == "present" || fs["current"] != nil {
				t.Fatalf("observe reports the replacement as the record's mount: %v", observed)
			}
			if recovered := verdicts(t, e.run(t, "recover", "5"))[filesystemRecord]; recovered["outcome"] != "released" || recovered["action"] != "retired" {
				t.Fatalf("recover: %v", recovered)
			}
			e = setup()
			if unmapped := e.run(t, "unmap", filesystemRecord, "5"); unmapped["outcome"] != "released" {
				t.Fatalf("unmap tried to release the replacement: %v", unmapped)
			}
		})
	}
}

// device writes the block device of mapping id with content.
func (e engine) blockDevice(t *testing.T, id string, content []byte) {
	t.Helper()
	write(t, filepath.Join(e.dev, "rbd"+id), string(content))
}

// ext4Image is a device of size bytes with an ext4 superblock of uuid.
func ext4Image(size int, uuid string) []byte {
	data := make([]byte, size)
	data[1024+0x60] = 0x40
	binary.LittleEndian.PutUint16(data[1024+0x38:], 0xEF53)
	raw := strings.ReplaceAll(uuid, "-", "")
	for i := range 16 {
		var b byte
		for _, c := range raw[2*i : 2*i+2] {
			b <<= 4
			switch {
			case c >= '0' && c <= '9':
				b |= byte(c - '0')
			default:
				b |= byte(c-'a') + 10
			}
		}
		data[1024+0x68+i] = b
	}
	return data
}

// TestFormatAndMountRefusals refuses, before any mutation, to format a
// device with any data in its signature areas, one that is not the
// record's present mapping or one that the formatter does not hold open, and to mount a device without an ext4
// superblock or with another filesystem UUID than the expected one, or on
// an engine without ext4.
func TestFormatAndMountRefusals(t *testing.T) {
	const size = 4 << 20
	e := newEngine(t)
	engineMounts := filesystemFixture(t, e, "")
	write(t, engineMounts, "")
	write(t, filepath.Join(e.proc, "filesystems"), "nodev\tproc\n\text4\n")
	// The device size the fake sysfs reports.
	write(t, filepath.Join(e.sys, "bus/rbd/devices/1/size"), "4194304\n")
	record := loadRecord(t, e)
	record["native"].(map[string]any)["size"] = size
	data, _ := json.Marshal(record)
	write(t, filepath.Join(e.root, "state/records", filesystemRecord+".json"), string(data))

	// The formatter's descriptor 3 must be the record's block device: a
	// process without it, or one that holds a regular file, is refused.
	e.blockDevice(t, "1", make([]byte, size))
	e.process(t, "300", "formatter", "mnt:[3]")
	write(t, filepath.Join(e.proc, "300/fd/3"), "")
	for _, holder := range []string{"300", "301"} {
		got := e.run(t, "blank", filesystemRecord, holder, "5")
		if got["status"] != "refused" || !strings.Contains(got["message"].(string), "the formatter holds no block device") {
			t.Errorf("blank device held by %s: %v", holder, got)
		}
	}
	for name, content := range map[string][]byte{
		"head signature": ext4Image(size, fsUUID),
		"tail signature": append(make([]byte, size-512), []byte(strings.Repeat("x", 512))...),
	} {
		e.blockDevice(t, "1", content)
		if got := e.run(t, "blank", filesystemRecord, "300", "5"); got["status"] != "refused" || !strings.Contains(got["message"].(string), "not blank") {
			t.Errorf("%s: %v", name, got)
		}
	}

	legacy := ext4Image(size, fsUUID)
	legacy[1024+0x60] = 0 // Same magic without evidence of ext4 extents.
	for name, tc := range map[string]struct {
		content []byte
		spec    string
		message string
	}{
		"unsupported type":  {ext4Image(size, fsUUID), `{"fstype":"other"}`, "unsupported filesystem type"},
		"shared magic only": {legacy, `{"fstype":"ext4"}`, "no ext4 superblock"},
		"no superblock":     {make([]byte, size), `{"fstype":"ext4"}`, "no ext4 superblock"},
		"other uuid":        {ext4Image(size, fsUUID), `{"fstype":"ext4","uuid": "11111111-2222-4333-8444-555555555555"}`, "not the expected"},
	} {
		e.blockDevice(t, "1", tc.content)
		got := e.run(t, "fsmount", filesystemRecord, tc.spec, "5")
		if got["status"] != "refused" || !strings.Contains(got["message"].(string), tc.message) {
			t.Errorf("%s: %v", name, got)
		}
		if loadRecord(t, e)["fs"] != nil {
			t.Errorf("%s: a refused mount left a filesystem intent", name)
		}
	}

	write(t, filepath.Join(e.proc, "filesystems"), "nodev\tproc\n")
	if got := e.run(t, "fsmount", filesystemRecord, `{"fstype":"ext4"}`, "5"); got["kind"] != "unregistered" {
		t.Errorf("no ext4: %v", got)
	}

	// A device number that now maps another image is not the record's.
	e.device(t, mapping("1", "other", "client4300"))
	e.blockDevice(t, "1", make([]byte, size))
	for _, command := range [][]string{{"blank", filesystemRecord, "300", "5"}, {"fsmount", filesystemRecord, `{"fstype":"ext4"}`, "5"}} {
		if got := e.run(t, command...); got["status"] != "refused" || !strings.Contains(got["message"].(string), "replaced") {
			t.Errorf("%s of a replaced mapping: %v", command[0], got)
		}
	}
}

func TestFilesystemRefusesIncompleteOrConflictingIdentity(t *testing.T) {
	for _, phase := range []string{"confirmed", "intent"} {
		for _, change := range []string{"legacy", "unknown", "uuid", "point", "pool", "fsid", "empty"} {
			t.Run(phase+"/"+change, func(t *testing.T) {
				e := newEngine(t)
				write(t, filesystemFixture(t, e, phase), ext4At("90", fsPoint))
				record := loadRecord(t, e)
				fs := record["fs"].(map[string]any)
				switch change {
				case "empty":
					record["fs"] = map[string]any{}
				case "pool", "fsid":
					key := "pool"
					if change == "fsid" {
						key = "cluster_fsid"
					}
					delete(record["native"].(map[string]any), key)
				case "legacy":
					delete(fs, "fstype")
				case "unknown":
					fs["fstype"] = "unknown"
				case "uuid":
					e.blockDevice(t, "1", ext4Image(4096, "11111111-2222-4333-8444-555555555555"))
				case "point":
					if phase == "confirmed" {
						fs = fs["native"].(map[string]any)
					}
					fs["point"] = "/unrelated"
				}
				data, _ := json.Marshal(record)
				write(t, filepath.Join(e.root, "state/records", filesystemRecord+".json"), string(data))
				if change != "uuid" {
					if got := verdicts(t, e.run(t, "inspect", "5"))[filesystemRecord]; got["outcome"] != "inaccessible" {
						t.Fatalf("inspect: %v", got)
					}
				}
				result := verdicts(t, e.run(t, "recover", "5"))[filesystemRecord]
				if result["outcome"] != "inaccessible" && result["outcome"] != "ambiguous" {
					t.Fatalf("recovery: %v", result)
				}
				if got := e.run(t, "unmap", filesystemRecord, "5"); got["outcome"] != "inaccessible" && got["outcome"] != "ambiguous" {
					t.Fatalf("unmap: %v", got)
				}
				if loadRecord(t, e)["fs"] == nil {
					t.Fatal("lost mount record")
				}
			})
		}
	}
}

func TestXFSRecoveryIdentity(t *testing.T) {
	for _, phase := range []string{"intent", "confirmed"} {
		for _, change := range []string{"valid", "external log", "realtime", "zero", "wrong uuid", "wrong type"} {
			t.Run(phase+"/"+change, func(t *testing.T) {
				e := newEngine(t)
				write(t, filesystemFixture(t, e, phase), strings.Replace(ext4With("90", fsPoint, "rw,nouuid"), "ext4", "xfs", 1))
				record := loadRecord(t, e)
				fs := record["fs"].(map[string]any)
				fs["fstype"] = "xfs"
				if phase == "confirmed" {
					fs["native"].(map[string]any)["fstype"] = "xfs"
				}
				raw, _ := json.Marshal(record)
				write(t, filepath.Join(e.root, "state/records", filesystemRecord+".json"), string(raw))
				block := make([]byte, 4096)
				copy(block, "XFSB")
				block[55] = 1
				copy(block[32:48], ext4Image(4096, fsUUID)[1024+0x68:])
				switch change {
				case "external log":
					block[55] = 0
				case "realtime":
					block[23] = 1
				case "zero":
					clear(block[32:48])
				case "wrong uuid":
					block[32]++
				case "wrong type":
					block = ext4Image(4096, fsUUID)
				}
				e.blockDevice(t, "1", block)
				if change == "valid" {
					if got := verdicts(t, e.run(t, "inspect", "5"))[filesystemRecord]; got["outcome"] != "orphaned" {
						t.Fatal(got)
					}
					return
				}
				if got := verdicts(t, e.run(t, "recover", "5"))[filesystemRecord]; got["outcome"] != "ambiguous" {
					t.Fatal(got)
				}
			})
		}
	}
}

func btrfsImage() []byte {
	block := make([]byte, 65536+1024)
	sb := block[65536:]
	copy(sb[64:], "_BHRfS_M")
	binary.LittleEndian.PutUint64(sb[48:], 65536)
	sb[136], sb[267] = 1, 1
	copy(sb[32:48], ext4Image(4096, fsUUID)[1024+0x68:])
	copy(sb[283:299], sb[32:48])
	return block
}

// Exercise the disk reader independently of the mount descriptor, which
// the fake engine cannot supply.
func TestBtrfsSuperblock(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is not available")
	}
	for _, tc := range []struct {
		name   string
		offset int
		mask   byte
	}{
		{"valid", 0, 0}, {"wrong filesystem", 64, 1}, {"wrong address", 50, 1},
		{"multiple members", 136, 3}, {"seed", 60, 1}, {"changing FSID", 60, 8},
		{"changing FSID v2", 60, 16}, {"metadata UUID", 189, 4},
		{"missing member UUID", 267, 1}, {"different member FSID", 283, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			block := btrfsImage()
			sb := block[65536:]
			sb[tc.offset] ^= tc.mask
			path := filepath.Join(t.TempDir(), "device")
			write(t, path, string(block))
			out, err := exec.Command(python, "-I", "-c", `import runpy, sys
print(runpy.run_path("owner.py")["btrfs_uuid"](sys.argv[1]))`, path).CombinedOutput()
			want := ""
			if tc.name == "valid" {
				want = fsUUID
			}
			if err != nil || string(out) != want+"\n" {
				t.Fatalf("btrfs_uuid returned %q (%v), want %q", out, err, want)
			}
		})
	}
}

func TestBtrfsRecoveryRefusals(t *testing.T) {
	for _, tc := range []struct{ phase, change, outcome, detail string }{
		{"intent", "wrong root", "ambiguous", "a different mount sits"},
		{"confirmed", "wrong root", "inaccessible", "Btrfs mount identity changed"},
		{"confirmed", "missing runtime identity", "inaccessible", "inconsistent filesystem mount identity"},
		{"confirmed", "missing member", "inaccessible", "inconsistent filesystem mount identity"},
		{"intent", "missing descriptor", "inaccessible", "cannot verify Btrfs member"},
		{"confirmed", "missing descriptor", "inaccessible", "cannot verify Btrfs member"},
	} {
		t.Run(tc.phase+"/"+tc.change, func(t *testing.T) {
			e := newEngine(t)
			table := filesystemFixture(t, e, tc.phase)
			e.blockDevice(t, "1", btrfsImage())
			line := "90 28 0:53 / " + fsPoint + " rw - btrfs /dev/rbd1 rw,subvolid=5,subvol=/\n"
			if tc.change == "wrong root" {
				line = strings.Replace(line, " / ", " /nested ", 1)
			}
			write(t, table, line)
			record := loadRecord(t, e)
			fs := record["fs"].(map[string]any)
			fs["fstype"] = "btrfs"
			if tc.phase == "confirmed" {
				n := fs["native"].(map[string]any)
				n["fstype"], n["dev"], n["member_device"], n["runtime_fsid"] = "btrfs", "0:53", "252:16", fsUUID
				switch tc.change {
				case "missing runtime identity":
					delete(n, "runtime_fsid")
				case "missing member":
					delete(n, "member_device")
				}
			}
			raw, _ := json.Marshal(record)
			write(t, filepath.Join(e.root, "state/records", filesystemRecord+".json"), string(raw))
			got := verdicts(t, e.run(t, "recover", "5"))[filesystemRecord]
			if got["outcome"] != tc.outcome || !strings.Contains(jsonText(got["detail"]), tc.detail) || got["action"] != "none" {
				t.Fatal(got)
			}
		})
	}
}
