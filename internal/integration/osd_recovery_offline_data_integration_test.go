package integration_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/testcontainers/testcontainers-go"
)

func recoveryCluster(t *testing.T, ctx context.Context, extra ...testcontainers.ContainerCustomizer) (*ceph.Container, *ceph.OSDContainer) {
	t.Helper()
	image, opts := harness.IntegrationImages(t)
	opts = append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs().WithPoolDefaults(1, 1)), ceph.WithOSDStorage(ceph.OSDStorage{}.WithVolume().WithStartupBenchmark(ceph.OSDBenchmarkSkip).WithBlockSize(int64(256<<20))))
	opts = append(opts, extra...)
	c, err := ceph.Run(ctx, image, opts...)
	if c != nil {
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			if err := c.Terminate(cleanup); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	o, err := c.AddOSD(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.CreatePool(ctx, ceph.PoolConfig{Name: "recover", Application: "rados", Replicas: 1, MinSize: 1, PGNum: 1})
	if err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(c).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	osdVolumeData(t, ctx, c, "recover", "seed")
	_, err = override.SetOSDFlag(ctx, c, ceph.OSDFlagNoOut, true)
	if err != nil {
		t.Fatal(err)
	}
	return c, o
}

// waitPGsMoved waits until the primary that the current OSDMap names for each
// PG reports it active+clean. After an OSD joins, WaitForClean can still pass
// on the PG states from before the join, while objects have yet to move.
func waitPGsMoved(t *testing.T, parent context.Context, c *ceph.Container) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 3*time.Minute)
	defer cancel()
	data, err := c.Ceph(ctx, "pg", "ls", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var list struct {
		Stats []struct {
			PGID string `json:"pgid"`
		} `json:"pg_stats"`
	}
	if err := json.Unmarshal(data, &list); err != nil || len(list.Stats) == 0 {
		t.Fatalf("pg ls: %s %v", data, err)
	}
	for _, pg := range list.Stats {
		for {
			var query pgQuery
			out, err := pgQueryRaw(ctx, c, pg.PGID)
			if err == nil {
				query, err = parsePGQuery(out)
			}
			if err == nil && query.State == "active+clean" {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("PG %s did not finish moving: state %q acting %v: %v", pg.PGID, query.State, query.Acting, err)
			case <-time.After(500 * time.Millisecond):
			}
		}
	}
}

func offlineRecoveryRun(t *testing.T, ctx context.Context, tool *ceph.OSDOfflineTool, args ...string) string {
	t.Helper()
	r, err := tool.Run(ctx, ceph.NativeCommand{Argv: args, Timeout: 2 * time.Minute, MaxStdout: 4 << 20, MaxStderr: 1 << 20})
	if err != nil || r.ExitCode != 0 || !r.Complete() {
		t.Fatalf("%s exit=%d err=%v stderr=%s", args[0], r.ExitCode, err, r.Stderr)
	}
	return string(r.Stdout)
}

func recoveryAbort(t *testing.T, ctx context.Context, o *ceph.OSDContainer) string {
	t.Helper()
	if o == nil || o.Container == nil {
		t.Fatal("daemon launch missing")
	}
	state, err := o.State(ctx)
	if err != nil || state.Running || state.ExitCode == 0 {
		t.Fatalf("expected aborted daemon: %+v %v", state, err)
	}
	logs, err := o.Logs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = logs.Close() }()
	data, err := io.ReadAll(logs)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func exhaustRecoveryOSD(t *testing.T, ctx context.Context, c *ceph.Container, o *ceph.OSDContainer) {
	t.Helper()
	_, err := override.SetFullRatios(ctx, c, ceph.FullRatios{NearFull: .98, BackfillFull: .99, Full: 1})
	if err != nil {
		t.Fatal(err)
	}
	_, err = override.SetConfig(ctx, c, ceph.ConfigSetting{Section: "osd", Name: "osd_failsafe_full_ratio", Value: "1"})
	if err != nil {
		t.Fatal(err)
	}
	ctl, err := c.ControlContainer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	harness.ExecOutput(t, ctx, ctl, "python3", "-c", `import rados
with rados.Rados(conffile="/etc/ceph/ceph.conf",conf={"rados_osd_op_timeout":"10"}) as c:
    with c.open_ioctx("recover") as io:
        for n in range(80):
            try:
                io.write_full("fill-%d"%n,b"x"*(4<<20))
            except rados.Error:
                break`)
	log := recoveryAbort(t, ctx, o)
	if !strings.Contains(log, "_do_alloc_write") || !strings.Contains(log, "No space left on device") {
		t.Fatalf("missing allocator failure: %s", log)
	}
	t.Log("allocator abort: _do_alloc_write ENOSPC")
	// An aborted singleton has no surviving peer to report its failure.
	harness.MustCeph(t, ctx, c, "osd", "down", strconv.Itoa(o.ID))
}

// growth-only and expanded start from an OSD that its allocator aborted. The
// space that abort leaves for BlueFS varies, so without expansion the grown
// store either aborts at mount or serves its data from the old capacity.
// healthy also carries a caller's RocksDB setting to the offline tool.
func TestOSDOfflineGrowth(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range []string{"growth-only", "expanded", "healthy"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 7*time.Minute)
			defer cancel()
			initial := int64(256 << 20)
			annex := "write_buffer_size=16777216"
			var extra []testcontainers.ContainerCustomizer
			if mode == "healthy" {
				annex = "write_buffer_size=8388608"
				path := filepath.Join(t.TempDir(), "ceph.conf")
				if err := os.WriteFile(path, []byte("[osd]\nbluestore_rocksdb_options_annex = "+annex+"\n"), 0o600); err != nil {
					t.Fatal(err)
				}
				extra = append(extra, ceph.WithConfigFile(path))
			}
			c, o := recoveryCluster(t, ctx, extra...)
			if mode != "healthy" {
				exhaustRecoveryOSD(t, ctx, c, o)
			}
			d, err := o.Detach(ctx)
			if err != nil {
				t.Fatal(err)
			}
			image := harness.OfflineToolImage(t, c)
			tool, err := d.OpenOfflineTool(ctx, image)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "healthy" {
				for _, change := range []string{
					"os.truncate(p, s.st_size+4096)",
					"os.rename(p,p+'.saved'); open(p,'wb').truncate(s.st_size)",
				} {
					offlineRecoveryRun(t, ctx, tool, "python3", "-c", "import os; p='/store/block'; s=os.stat(p); "+change)
					if err := tool.GrowBlock(ctx, initial*2); err == nil || !strings.Contains(err.Error(), "store changed") {
						t.Fatalf("accepted altered block: %v", err)
					}
					offlineRecoveryRun(t, ctx, tool, "python3", "-c", `import os
p="/store/block"
if os.path.exists(p+".saved"):
    os.replace(p+".saved",p)
else:
    os.truncate(p,os.stat(p).st_size-4096)`)
				}
			}
			if err := tool.GrowBlock(ctx, 128<<20); !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatal("shrink", err)
			}
			if err := tool.GrowBlock(ctx, initial*2); err != nil {
				t.Fatal(err)
			}
			if err := tool.Close(ctx); err != nil {
				t.Fatal(err)
			}
			tool, err = d.OpenOfflineTool(ctx, image)
			if err != nil {
				t.Fatal(err)
			}
			if strings.HasPrefix(harness.StaticFacts(c).CephVersion, "17.2.") {
				got := offlineRecoveryRun(t, ctx, tool, "ceph-bluestore-tool", "--show-config-value", "bluestore_rocksdb_options_annex")
				if strings.TrimSpace(got) != annex {
					t.Fatalf("offline tool annex %q, want %q", got, annex)
				}
			}
			if mode != "growth-only" {
				t.Log(offlineRecoveryRun(t, ctx, tool, "ceph-bluestore-tool", "bluefs-bdev-expand", "--path", "/store"))
			}
			if err := tool.Close(ctx); err != nil {
				t.Fatal(err)
			}
			boot, stop := context.WithTimeout(ctx, 75*time.Second)
			defer stop()
			next, err := d.Reopen(boot)
			if mode == "growth-only" && err != nil {
				log := recoveryAbort(t, ctx, next)
				// BlueFS on Reef 18.2.5 can also fail its alignment assertion
				// once only 4 KiB units are left.
				if !strings.Contains(log, "BlueRocksEnv") && !strings.Contains(log, "bluefs enospc") &&
					!strings.Contains(log, "ceph_assert(cut_off == p->length)") {
					t.Fatalf("missing BlueFS abort: %s", log)
				}
				t.Log("growth admitted; native BlueFS mount aborted")
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if next.ID != o.ID {
				t.Fatal("changed OSD")
			}
			osdVolumeData(t, ctx, c, "recover", mode)
			// SIZE follows the file length even without expansion, so the free
			// space tells whether the allocator took the added half. An
			// exhausted store has only a few MiB of its own left.
			added := initial / 2 >> 10
			if mode == "healthy" {
				added = initial >> 10
			}
			for {
				df, err := c.Ceph(ctx, "osd", "df", "--format", "json")
				if err != nil {
					t.Fatal(err)
				}
				var result struct {
					Nodes []struct {
						ID        int
						KB        int64
						Available int64 `json:"kb_avail"`
					}
				}
				if err := json.Unmarshal(df, &result); err != nil {
					t.Fatal(err)
				}
				for _, node := range result.Nodes {
					if node.ID != o.ID || node.KB != initial*2>>10 {
						continue
					}
					if mode == "growth-only" && node.Available > added {
						t.Fatalf("growth alone made %d KiB available", node.Available)
					}
					if mode == "growth-only" || node.Available > added {
						t.Logf("total %d KiB, available %d KiB", node.KB, node.Available)
						return
					}
				}
				select {
				case <-ctx.Done():
					t.Fatalf("capacity unchanged %s", df)
				case <-time.After(time.Second):
				}
			}
		})
	}
}

func TestOSDOfflineWorkspace(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Minute)
	defer cancel()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = docker.Close() }()
	before, _ := osdVolumeInventory(t, ctx, docker.Client)
	initial := int64(256 << 20)
	c, first := recoveryCluster(t, ctx)
	second, err := c.AddOSD(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(c).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	// The export below must hold every object: the import replaces the copy that
	// the destination still has, which is the only other one.
	waitPGsMoved(t, ctx, c)
	ctl, err := c.ControlContainer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	harness.ExecOutput(t, ctx, ctl, "python3", "-c", `import rados
with rados.Rados(conffile="/etc/ceph/ceph.conf",conf={"rados_osd_op_timeout":"30"}) as c:
    with c.open_ioctx("recover") as io:
        for n in range(17):
            io.write_full("bulk-%d"%n,bytes([n+1])*(4<<20))`)
	data, err := c.Ceph(ctx, "osd", "map", "recover", "bulk-0", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var mapping struct {
		PGID   string
		Acting []int
	}
	if err := json.Unmarshal(data, &mapping); err != nil || len(mapping.Acting) != 1 || mapping.PGID == "" {
		t.Fatalf("map: %s %v", data, err)
	}
	if mapping.Acting[0] == second.ID {
		first, second = second, first
	}
	src, err := first.Detach(ctx)
	if err != nil {
		t.Fatal(err)
	}
	image := harness.OfflineToolImage(t, c)
	const name = "pg-moves"
	// A running sibling can write the volume root. A link there must
	// never redirect /work to its store, even when mkdir -p succeeds.
	link := fmt.Sprintf("/var/lib/ceph/osd/work-%x", sha256.Sum256([]byte(name)))
	harness.ExecOutput(t, ctx, second.Container, "ln", "-s", "ceph-"+strconv.Itoa(second.ID), link)
	if unsafeTool, err := src.OpenOfflineToolWithWorkspace(ctx, image, name); unsafeTool != nil || err == nil || !strings.Contains(err.Error(), "symbolic link") {
		t.Fatalf("expected workspace symlink refusal before attachment, got tool=%t err=%v", unsafeTool != nil, err)
	}
	harness.ExecOutput(t, ctx, second.Container, "unlink", link)
	dst, err := second.Detach(ctx)
	if err != nil {
		t.Fatal(err)
	}
	checkpoint, err := src.Checkpoint(ctx, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	tool, err := src.OpenOfflineToolWithWorkspace(ctx, image, name)
	if err != nil {
		t.Fatal(err)
	}
	if err := tool.GrowBlock(ctx, initial*2); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatal("growth with checkpoint", err)
	}
	offlineRecoveryRun(t, ctx, tool, "python3", "-c", `import os,sys
assert not os.path.exists("/tc/osd-volume")
assert not os.path.exists("/work/../ceph-"+sys.argv[1])
assert not any(name.startswith(".checkpoint-") for name in os.listdir("/work"))
assert open("/store/whoami").read().strip()==sys.argv[2]`, strconv.Itoa(dst.ID()), strconv.Itoa(src.ID()))
	if _, err := src.Reopen(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatal("reopen while attached", err)
	}
	const binary = "ceph-objectstore-tool"
	const file = "/work/export"
	offlineRecoveryRun(t, ctx, tool, binary, "--data-path", "/store", "--no-mon-config", "--pgid", mapping.PGID, "--op", "export", "--file", file)
	size, err := strconv.Atoi(strings.TrimSpace(offlineRecoveryRun(t, ctx, tool, "stat", "-c", "%s", file)))
	if err != nil || size <= 64<<20 {
		t.Fatal("small export", size, err)
	}
	t.Logf("export bytes=%d source=%d destination=%d", size, src.ID(), dst.ID())
	if err := tool.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := checkpoint.Close(ctx); err != nil {
		t.Fatal(err)
	}
	checkIsolation := func(other *ceph.OSDOfflineTool, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		offlineRecoveryRun(t, ctx, other, "python3", "-c", `import os
assert not os.path.exists("/work/export")
assert not os.path.exists("/tc/osd-volume")`)
		if err := other.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
	checkIsolation(dst.OpenOfflineTool(ctx, image))
	checkIsolation(dst.OpenOfflineToolWithWorkspace(ctx, image, "other"))
	other, o := recoveryCluster(t, ctx)
	isolated, err := o.Detach(ctx)
	if err != nil {
		t.Fatal(err)
	}
	checkIsolation(isolated.OpenOfflineToolWithWorkspace(ctx, image, name))
	if err := other.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	tool, err = dst.OpenOfflineToolWithWorkspace(ctx, image, name)
	if err != nil {
		t.Fatal(err)
	}
	// The PG can have moved from this OSD to the source when the second OSD
	// joined. Clean PGs do not show that the OSD has deleted its old copy,
	// and a store that still holds the PG refuses the import.
	storePGs := func() []string {
		return strings.Fields(offlineRecoveryRun(t, ctx, tool, binary, "--data-path", "/store", "--no-mon-config", "--op", "list-pgs"))
	}
	held := storePGs()
	t.Logf("destination %d PGs before import: %v", dst.ID(), held)
	if slices.Contains(held, mapping.PGID) {
		offlineRecoveryRun(t, ctx, tool, binary, "--data-path", "/store", "--no-mon-config", "--pgid", mapping.PGID, "--op", "remove", "--force")
		if held = storePGs(); slices.Contains(held, mapping.PGID) {
			t.Fatalf("destination still holds %s: %v", mapping.PGID, held)
		}
	}
	offlineRecoveryRun(t, ctx, tool, binary, "--data-path", "/store", "--no-mon-config", "--op", "import", "--file", file)
	offlineRecoveryRun(t, ctx, tool, "python3", "-c", `import json,subprocess,sys
cmd=["ceph-objectstore-tool","--data-path","/store","--no-mon-config","--pgid",sys.argv[1]]
objects={}
for line in subprocess.check_output(cmd+["--op","list"]).splitlines():
    pg,obj=json.loads(line)
    if pg==sys.argv[1]:
        objects[obj["oid"]]=obj
want={"bulk-%d"%n:bytes([n+1])*(4<<20) for n in range(17)}
want["known-payload"]=bytes((i*13+3)%251 for i in range(1048583))
for name,payload in want.items():
    assert name in objects,name+" is not in the imported PG"
    data=subprocess.check_output(cmd+[json.dumps(objects[name]),"get-bytes","-"])
    assert data==payload,name`, mapping.PGID)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	otherTool, err := src.OpenOfflineToolWithWorkspace(ctx, image, "other")
	check(err)
	offlineRecoveryRun(t, ctx, otherTool, "touch", "/work/keep")
	check(otherTool.Close(ctx))
	if err := tool.ReleaseWorkspace(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatal("active release", err)
	}
	check(tool.Close(ctx))
	dead, stop := context.WithCancel(ctx)
	stop()
	if err := tool.ReleaseWorkspace(dead); !errors.Is(err, context.Canceled) {
		t.Fatal("canceled release", err)
	}
	check(tool.ReleaseWorkspace(ctx))
	otherTool, err = src.OpenOfflineToolWithWorkspace(ctx, image, "other")
	check(err)
	offlineRecoveryRun(t, ctx, otherTool, "test", "-f", "/work/keep")
	check(otherTool.Close(ctx))
	next, err := dst.OpenOfflineToolWithWorkspace(ctx, image, name)
	check(err)
	offlineRecoveryRun(t, ctx, next, "sh", "-ec", "test ! -e /work/export; touch /work/new")
	check(next.Close(ctx))
	check(tool.ReleaseWorkspace(ctx))
	next, err = src.OpenOfflineToolWithWorkspace(ctx, image, name)
	check(err)
	offlineRecoveryRun(t, ctx, next, "test", "-f", "/work/new")
	check(next.Close(ctx))
	reopened, err := src.Reopen(ctx)
	check(err)
	// The original export must be gone from the volume, even if a fresh
	// generation mounts a different subdirectory.
	harness.ExecOutput(t, ctx, reopened.Container, "python3", "-c", `import os,sys
root=sys.argv[1]
children=os.listdir(root)
assert len(children)==1 and os.listdir(os.path.join(root,children[0]))==["new"]`, link)
	_, err = dst.Reopen(ctx)
	check(err)
	check(harness.ObserveCluster(c).WaitForClean(ctx))
	osdVolumeData(t, ctx, c, "recover", "after-release")
	if err := c.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	after, _ := osdVolumeInventory(t, ctx, docker.Client)
	if !slices.Equal(before, after) {
		t.Fatal("workspace volume leaked")
	}
}
