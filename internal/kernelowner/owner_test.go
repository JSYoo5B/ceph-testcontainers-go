package kernelowner

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

const (
	boot      = "6a268b66-0ccf-4252-8909-a5ec99c94e03"
	otherBoot = "4d2c614c-bee3-4589-96c1-33a507729341"
	fsid      = "7d22ad94-d114-4c02-9e85-e85f81e40930"
)

// engine is a fake engine: the owner state root and the /proc, /sys and
// /dev parts that owner.py reads for kernel RBD records.
type engine struct{ root, proc, sys, dev string }

func newEngine(t *testing.T) engine {
	t.Helper()
	base := t.TempDir()
	e := engine{root: filepath.Join(base, "ctg"), proc: filepath.Join(base, "proc"), sys: filepath.Join(base, "sys"), dev: filepath.Join(base, "dev")}
	write(t, filepath.Join(e.proc, "sys/kernel/random/boot_id"), boot+"\n")
	if err := os.MkdirAll(filepath.Join(e.sys, "bus/rbd/devices"), 0o755); err != nil {
		t.Fatal(err)
	}
	return e
}

func write(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func mapping(id, image, client string) map[string]any {
	return map[string]any{"id": id, "cluster_fsid": fsid, "pool": "krbd", "pool_ns": "", "name": image, "image_id": "1056c838a38d",
		"current_snap": "-", "snap_id": "18446744073709551614", "client_id": client, "size": 67108864, "major": 252, "minor": 16,
		"read_only": false, "path": "/dev/rbd" + id}
}

// device writes the sysfs attributes of m.
func (e engine) device(t *testing.T, m map[string]any) {
	t.Helper()
	dir := filepath.Join(e.sys, "bus/rbd/devices", m["id"].(string))
	for _, name := range []string{"cluster_fsid", "pool", "pool_ns", "name", "image_id", "current_snap", "snap_id", "client_id", "size", "major", "minor"} {
		write(t, filepath.Join(dir, name), strings.TrimSpace(jsonText(m[name]))+"\n")
	}
	write(t, filepath.Join(e.sys, "block/rbd"+m["id"].(string), "ro"), "0\n")
}

func jsonText(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	data, _ := json.Marshal(v)
	return string(data)
}

func (e engine) record(t *testing.T, id, phase, recordBoot string, native map[string]any, before ...map[string]any) {
	t.Helper()
	record := map[string]any{"version": 1, "id": id, "kind": "krbd", "boot": recordBoot, "phase": phase, "created": "2026-12-10T00:00:00Z",
		"spec": map[string]any{"fsid": fsid, "user": "kernel-rbd", "pool": "krbd", "image": "subject"}, "before": before}
	if native != nil {
		record["native"] = native
	}
	data, _ := json.Marshal(record)
	write(t, filepath.Join(e.root, "state/records", id+".json"), string(data))
}

// TestScriptFitsOneArgument keeps the joined script within the size that
// Linux accepts for one argument, which counts the terminating NUL. A
// larger one would only fail when a helper starts.
func TestScriptFitsOneArgument(t *testing.T) {
	// MAX_ARG_STRLEN with pages of 4 KiB.
	const limit = 131072
	if len(script) >= limit {
		t.Fatalf("owner.py has %d bytes; one argument holds less than %d", len(script), limit)
	}
}

// python prepares an isolated Python process on the fake engine.
func (e engine) python(ctx context.Context, t *testing.T, program string, args ...string) *exec.Cmd {
	t.Helper()
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is not available")
	}
	cmd := exec.CommandContext(ctx, python, append([]string{"-I", "-c", program}, args...)...)
	cmd.Env = append(os.Environ(), "CTG_KERNEL_ROOT="+e.root, "CTG_KERNEL_PROC="+e.proc, "CTG_KERNEL_SYS="+e.sys, "CTG_KERNEL_DEV="+e.dev)
	return cmd
}

// try runs one command of owner.py and returns its reply, or its failure
// with what it printed.
func (e engine) try(t *testing.T, args ...string) (map[string]any, error) {
	t.Helper()
	cmd := e.python(t.Context(), t, script, args...)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("owner.py %v: %w\n%s%s", args, err, out, stderr.String())
	}
	var reply map[string]any
	if err := json.Unmarshal(out, &reply); err != nil {
		return nil, fmt.Errorf("owner.py %v: %w\n%s", args, err, out)
	}
	return reply, nil
}

// run is try for a command that must reply.
func (e engine) run(t *testing.T, args ...string) map[string]any {
	t.Helper()
	reply, err := e.try(t, args...)
	if err != nil {
		t.Fatal(err)
	}
	return reply
}

// exercise loads owner.py without running its main, runs code in the same
// namespace with args in sys.argv[1:], and returns what it printed.
func (e engine) exercise(t *testing.T, code string, args ...string) string {
	t.Helper()
	const load = `import sys
__name__ = "owner"
exec(sys.argv.pop(1))
exec(sys.argv.pop(1))
`
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	out, err := e.python(ctx, t, load, append([]string{script, code}, args...)...).CombinedOutput()
	if err != nil {
		t.Fatalf("exercise owner.py: %v\n%s", err, out)
	}
	return string(out)
}

func verdicts(t *testing.T, reply map[string]any) map[string]map[string]any {
	t.Helper()
	if reply["status"] != "ok" {
		t.Fatalf("reply %v", reply)
	}
	out := map[string]map[string]any{}
	for _, r := range reply["resources"].([]any) {
		v := r.(map[string]any)
		out[v["id"].(string)] = v
	}
	return out
}

const (
	orphaned  = "00000000-0000-4000-8000-000000000001"
	recycled  = "00000000-0000-4000-8000-000000000002"
	ambiguous = "00000000-0000-4000-8000-000000000003"
	absent    = "00000000-0000-4000-8000-000000000004"
	stale     = "00000000-0000-4000-8000-000000000005"
	owned     = "00000000-0000-4000-8000-000000000006"
	preceded  = "00000000-0000-4000-8000-000000000007"
)

// TestInspectVerdicts judges every kind of krbd record against a fake engine
// without changing it.
func TestInspectVerdicts(t *testing.T) {
	e := newEngine(t)
	live := mapping("1", "subject", "client4204")
	e.device(t, live)
	e.device(t, mapping("2", "subject", "client4300"))
	e.device(t, mapping("3", "subject", "client4400"))
	e.record(t, orphaned, "confirmed", boot, live)
	// The device number now belongs to another client instance.
	e.record(t, recycled, "confirmed", boot, mapping("2", "subject", "client4250"))
	// An unconfirmed record with a new matching mapping nobody claims.
	e.record(t, ambiguous, "intent", boot, nil, live, mapping("2", "subject", "client4300"))
	e.record(t, stale, "confirmed", otherBoot, live)
	e.record(t, owned, "confirmed", boot, live)
	// An unconfirmed record that saw every matching mapping before its
	// intent: nothing new matches.
	e.record(t, preceded, "intent", boot, nil, live, mapping("2", "subject", "client4300"), mapping("3", "subject", "client4400"))
	lease := filepath.Join(e.root, "state/leases", owned)
	write(t, lease, "")
	fd, err := syscall.Open(lease, syscall.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = syscall.Close(fd) }()
	if err := syscall.Flock(fd, syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}

	got := verdicts(t, e.run(t, "inspect", "5"))
	want := map[string]string{orphaned: "orphaned", recycled: "released", ambiguous: "ambiguous", stale: "stale", owned: "owned", preceded: "released"}
	for id, outcome := range want {
		if got[id]["outcome"] != outcome {
			t.Errorf("%s: %v, want %s", id, got[id], outcome)
		}
	}
	if candidates := got[ambiguous]["candidates"].([]any); len(candidates) != 1 || candidates[0].(map[string]any)["client_id"] != "client4400" {
		t.Errorf("ambiguous candidates %v, want only client4400", candidates)
	}
	if entries, _ := os.ReadDir(filepath.Join(e.root, "state/records")); len(entries) != len(want) {
		t.Errorf("inspect changed the records: %d left", len(entries))
	}
}

// TestRecoverRetiresAndPrunes retires released and stale records, prunes a
// free lease without a record, and keeps an ambiguous record and a held
// lease.
func TestRecoverRetiresAndPrunes(t *testing.T) {
	e := newEngine(t)
	live := mapping("1", "subject", "client4204")
	e.device(t, live)
	e.record(t, absent, "confirmed", boot, mapping("5", "subject", "client4500"))
	e.record(t, stale, "confirmed", otherBoot, live)
	e.record(t, ambiguous, "intent", boot, nil)
	free := filepath.Join(e.root, "state/leases", preceded)
	held := filepath.Join(e.root, "state/leases", owned)
	write(t, free, "")
	write(t, held, "")
	fd, err := syscall.Open(held, syscall.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = syscall.Close(fd) }()
	if err := syscall.Flock(fd, syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}

	got := verdicts(t, e.run(t, "recover", "5"))
	if got[absent]["action"] != "retired" || got[stale]["action"] != "retired" {
		t.Errorf("released and stale records were not retired: %v", got)
	}
	if got[ambiguous]["outcome"] != "ambiguous" || got[ambiguous]["action"] != "none" {
		t.Errorf("the ambiguous record was acted on: %v", got[ambiguous])
	}
	for path, wantKept := range map[string]bool{
		filepath.Join(e.root, "state/records", absent+".json"):    false,
		filepath.Join(e.root, "state/records", stale+".json"):     false,
		filepath.Join(e.root, "state/records", ambiguous+".json"): true,
		free: false,
		held: true,
	} {
		if _, err := os.Stat(path); (err == nil) != wantKept {
			t.Errorf("%s kept %t, want %t", path, err == nil, wantKept)
		}
	}
	if _, err := os.Stat(filepath.Join(e.sys, "bus/rbd/devices/1")); err != nil {
		t.Error("recover touched an unrecorded mapping")
	}
}

// TestLockHolderMakesPending refuses within the bound while another command
// holds the engine lock.
func TestLockHolderMakesPending(t *testing.T) {
	t.Parallel()
	e := newEngine(t)
	lock := filepath.Join(e.root, "state/lock")
	write(t, lock, "")
	write(t, filepath.Join(e.root, "state/lock.owner"), `{"record": "`+orphaned+`"}`)
	fd, err := syscall.Open(lock, syscall.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = syscall.Close(fd) }()
	if err := syscall.Flock(fd, syscall.LOCK_EX); err != nil {
		t.Fatal(err)
	}
	reply := e.run(t, "inspect", "1")
	if reply["status"] != "refused" || reply["kind"] != "pending" || !strings.Contains(jsonText(reply["lock_holder"]), orphaned) {
		t.Fatalf("inspect under a held lock: %v", reply)
	}
}

// TestObserveRefusesUnreadableRecord refuses to observe a record that
// cannot be read or parsed, and a filesystem record that contradicts its
// kind, while the recorded mapping still exists: neither is reported as an
// absent mapping or mount.
func TestObserveRefusesUnreadableRecord(t *testing.T) {
	for name, content := range map[string]string{
		"corrupt":      `{"id": "` + orphaned,
		"inconsistent": `{"version": 1, "id": "` + orphaned + `", "kind": "cephfs", "phase": "confirmed", "fs": {}}`,
	} {
		t.Run(name, func(t *testing.T) {
			e := newEngine(t)
			e.device(t, mapping("1", "subject", "client4204"))
			write(t, filepath.Join(e.root, "state/records", orphaned+".json"), content)
			reply := e.run(t, "observe", orphaned, "5")
			if reply["status"] != "refused" || reply["kind"] != "environment" || reply["state"] != nil || !strings.Contains(reply["message"].(string), "cannot be read") {
				t.Fatalf("observe of an unreadable record: %v", reply)
			}
		})
	}
}

// TestUmountKeepsUnreadableRecord reports an owner record that cannot be read
// as inaccessible, and changes neither the record nor the mount.
func TestUmountKeepsUnreadableRecord(t *testing.T) {
	for name, content := range map[string]string{
		"corrupt":      `{"id": "` + cephfsMounted,
		"inconsistent": `{"version": 1, "id": "` + cephfsMounted + `", "kind": "cephfs", "phase": "confirmed", "fs": {}}`,
	} {
		t.Run(name, func(t *testing.T) {
			e := newEngine(t)
			mounts := mountLine("50", "0:50", cephfsMounted, fsid)
			table := e.dockerd(t)
			write(t, table, mounts)
			path := filepath.Join(e.root, "state/records", cephfsMounted+".json")
			write(t, path, content)
			if got := e.run(t, "umount", cephfsMounted, "5"); got["status"] != "ok" || got["outcome"] != "inaccessible" {
				t.Fatalf("umount with an unreadable record: %v", got)
			}
			for file, want := range map[string]string{path: content, table: mounts} {
				if got, err := os.ReadFile(file); err != nil || string(got) != want {
					t.Errorf("%s changed to %q, %v", file, got, err)
				}
			}
		})
	}
}

// TestRefusesInvalidRecordID rejects a record ID that is not a UUID before
// it names a path or takes the engine lock.
func TestRefusesInvalidRecordID(t *testing.T) {
	e := newEngine(t)
	for _, args := range [][]string{{"leased", "../../etc"}, {"observe", "../../etc", "5"}} {
		if reply, err := e.try(t, args...); err != nil || reply["status"] != "refused" || reply["kind"] != "invalid" {
			t.Errorf("%s with a path as its ID: %v, %v", args[0], reply, err)
		}
	}
	if _, err := os.Stat(e.root); !os.IsNotExist(err) {
		t.Errorf("an invalid ID reached the engine state: %v", err)
	}
}

// unusedPoint is a fake engine with an unconfirmed CephFS record whose
// mount never happened and the empty point its mount made. It returns the
// point's path in the fake engine root.
func unusedPoint(t *testing.T) (engine, string) {
	t.Helper()
	e := newEngine(t)
	root := filepath.Join(filepath.Dir(e.root), "engine-root")
	point := "/run/ctg-kernel-clients/mounts/" + absent
	if err := os.MkdirAll(filepath.Join(root, point), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(e.root, "state"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(e.root, "state"), filepath.Join(root, "run/ctg-kernel-clients/state")); err != nil {
		t.Fatal(err)
	}
	write(t, filepath.Join(e.proc, "100/comm"), "dockerd\n")
	write(t, filepath.Join(e.proc, "100/mountinfo"), "")
	if err := os.Symlink(root, filepath.Join(e.proc, "100/root")); err != nil {
		t.Fatal(err)
	}
	record := map[string]any{"version": 1, "id": absent, "kind": "cephfs", "boot": boot, "phase": "intent", "created": "2026-12-10T00:00:00Z",
		"point": point, "spec": map[string]any{"fsid": fsid, "user": "kmount", "filesystem": "kmount", "root": "/"}}
	data, _ := json.Marshal(record)
	write(t, filepath.Join(e.root, "state/records", absent+".json"), string(data))
	return e, filepath.Join(root, point)
}

// TestRecoverKeepsPointOutsideEngineNamespace retires an unconfirmed CephFS
// record whose mount never happened, and keeps the empty point its mount
// made: the fake engine's mount namespace cannot be entered, and only an
// rmdir inside it lets the kernel refuse a point that a mount sits on. The
// removal itself is qualified natively by TestCephFSKernelMountDisplaced.
func TestRecoverKeepsPointOutsideEngineNamespace(t *testing.T) {
	e, point := unusedPoint(t)
	got := verdicts(t, e.run(t, "recover", "5"))
	if got[absent]["outcome"] != "released" || got[absent]["action"] != "retired" {
		t.Fatalf("the unused mount record: %v", got[absent])
	}
	if _, err := os.Stat(point); err != nil {
		t.Errorf("the point was removed from outside the engine namespace: %v", err)
	}
}

// stallPointRemoval makes the engine's mount namespace a FIFO without a
// writer, so that the point-removal child blocks in its open, as a removal
// that stalls in the engine filesystem does.
func stallPointRemoval(t *testing.T, e engine) {
	t.Helper()
	if err := os.MkdirAll(filepath.Join(e.proc, "100/ns"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Mkfifo(filepath.Join(e.proc, "100/ns/mnt"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// TestStalledPointRemovalIsBounded requires Recover to end within the
// bound of a point removal that does not end, to kill it, and to report
// it with the released record.
func TestStalledPointRemovalIsBounded(t *testing.T) {
	t.Parallel()
	e, point := unusedPoint(t)
	stallPointRemoval(t, e)
	started := time.Now()
	got := verdicts(t, e.run(t, "recover", "5"))[absent]
	if took := time.Since(started); took > 30*time.Second {
		t.Errorf("recover took %s with a stalled point removal", took)
	}
	if got["outcome"] != "released" || got["action"] != "retired" || !strings.Contains(jsonText(got["detail"]), "did not end within") {
		t.Errorf("the record with a stalled point removal: %v", got)
	}
	if _, err := os.Stat(point); err != nil {
		t.Errorf("the point: %v", err)
	}
}

// TestPointRemovalDoesNotKeepLock kills a recover while its point-removal
// child is stalled, as an outer timeout does, and requires the engine lock
// to be free although the child still runs.
func TestPointRemovalDoesNotKeepLock(t *testing.T) {
	t.Parallel()
	e, _ := unusedPoint(t)
	stallPointRemoval(t, e)
	cmd := e.python(t.Context(), t, script, "recover", "5")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	parent := cmd.Process.Pid
	child := 0
	defer func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		if child != 0 {
			_ = syscall.Kill(child, syscall.SIGKILL)
		}
	}()
	// The parent forks the removal child only after it took the lock.
	for deadline := time.Now().Add(20 * time.Second); child == 0; {
		if time.Now().After(deadline) {
			t.Fatal("recover forked no point-removal child")
		}
		out, err := exec.Command("ps", "-A", "-o", "pid=,ppid=").Output()
		if err != nil {
			t.Fatal(err)
		}
		for _, line := range strings.Split(string(out), "\n") {
			if f := strings.Fields(line); len(f) == 2 && f[1] == strconv.Itoa(parent) {
				child, _ = strconv.Atoi(f[0])
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	fd, err := syscall.Open(filepath.Join(e.root, "state/lock"), syscall.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = syscall.Close(fd) }()
	for deadline := time.Now().Add(10 * time.Second); ; {
		if syscall.Flock(fd, syscall.LOCK_EX|syscall.LOCK_NB) == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the stalled point-removal child keeps the engine lock after its command was killed")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if syscall.Kill(child, 0) != nil {
		t.Fatal("the point-removal child is gone: the lock was not shown free while it runs")
	}
}

// Hold a real flock until the first retry, then replace the path just
// after the next open. The owner must hold the file visible to probes.
func TestLeaseContendsWithProbeAndReopensReplacedPath(t *testing.T) {
	const exercise = `
rid = "11111111-1111-1111-1111-111111111111"
os.makedirs(LEASES)
path = os.path.join(LEASES, rid)
probe = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
fcntl.flock(probe, fcntl.LOCK_EX)
real_open = os.open
def replace_once(*args):
    fd = real_open(*args)
    os.unlink(path)
    os.close(real_open(*args))
    os.open = real_open
    return fd
def retry(_):
    global probe
    if probe is not None:
        os.close(probe)
        probe = None
        os.open = replace_once
time.sleep = retry
def check():
    assert probe is None and os.open is real_open and owner_live(rid)
    prune_leases()
    assert owner_live(rid)
    sys.exit(0)
signal.pause = check
lease(rid)
`
	newEngine(t).exercise(t, exercise)
}

func TestReleaseBoundUsesRecordedSeconds(t *testing.T) {
	for _, tc := range []struct {
		ms      int
		seconds string
		bound   time.Duration
	}{{400, "1", 36}, {1500, "2", 42}, {2500, "2", 42}} {
		d := time.Duration(tc.ms) * time.Millisecond
		if Seconds(d) != tc.seconds || ReleaseBound(d) != tc.bound*time.Second {
			t.Fatalf("%v: record %s bound %v", d, Seconds(d), ReleaseBound(d))
		}
	}
}
