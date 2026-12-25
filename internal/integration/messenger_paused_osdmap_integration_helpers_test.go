//go:build all || integration

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/testcontainers/testcontainers-go"
)

const (
	pausedMapPool    = "tc-paused-osdmap"
	pausedMapWorkdir = "/tmp/paused-osdmap"
	// More than osd_map_share_max_epochs (40), so that an OSD cannot bridge
	// the client's gap with its own incremental maps.
	pausedMapEpochs = 60
)

// pausedMapClient keeps one librados client open. Each line on its standard
// input is one step, and each finished step is one file in the workdir.
const pausedMapClient = `import json, os, sys, rados
pool, workdir, value = sys.argv[1:4]
os.makedirs(workdir, exist_ok=True)
def publish(name, **fields):
    path = os.path.join(workdir, name)
    with open(path + ".tmp", "w") as f:
        json.dump(fields, f)
    os.rename(path + ".tmp", path)
conf = {"admin_socket": os.path.join(workdir, "client.asok"), "rados_osd_op_timeout": "0"}
with rados.Rados(conffile="/etc/ceph/ceph.conf", conf=conf) as cluster:
    with cluster.open_ioctx(pool) as io:
        io.write_full("before", b"before")
        publish("ready", pid=os.getpid())
        for line in sys.stdin:
            step = line.strip()
            if step == "io":
                if io.read("before", 64, 0) != b"before":
                    raise SystemExit("old object changed")
                io.write_full("after", value.encode())
            elif step != "sync":
                raise SystemExit("unknown step " + step)
            cluster.wait_for_latest_osdmap()
            publish(step, pid=os.getpid())
`

func testPausedClientOSDMapCatchUp(t *testing.T) {
	harness.ParallelWhenEnabled(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	image, _ := harness.IntegrationImages(t)
	cluster, reader := harness.NewServiceCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1).WithPoolDefaults(1, 1)))
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: pausedMapPool, PGNum: 1, Application: "rados"}); err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	// The control runs first, with the default retention.
	t.Run("untrimmed", func(t *testing.T) { pausedMapRound(t, ctx, cluster, reader, image, false) })
	t.Run("trimmed", func(t *testing.T) {
		for _, setting := range []ceph.ConfigSetting{
			{Section: "mon", Name: "mon_min_osdmap_epochs", Value: "10"},
			{Section: "mon", Name: "paxos_service_trim_min", Value: "10"},
			{Section: "osd", Name: "osd_beacon_report_interval", Value: "5"},
		} {
			change, err := override.SetConfig(ctx, cluster, setting)
			t.Cleanup(func() { restorePausedMap(t, setting.Name, change.Restore) })
			if err != nil {
				t.Fatal(err)
			}
		}
		pausedMapRound(t, ctx, cluster, reader, image, true)
	})
}

func restorePausedMap(t *testing.T, what string, restore func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := restore(ctx); err != nil {
		t.Errorf("restore %s: %v", what, err)
	}
}

func pollPausedMap(t *testing.T, parent context.Context, label string, every time.Duration, ready func(context.Context) (bool, error)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 2*time.Minute)
	defer cancel()
	for {
		ok, err := ready(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", label, ctx.Err())
		case <-time.After(every):
		}
	}
}

func pausedMapRound(t *testing.T, ctx context.Context, cluster *ceph.Container, reader testcontainers.Container, image string, trimmed bool) {
	value := fmt.Sprintf("after trimmed=%v", trimmed) // differs per round
	client, err := testcontainers.Run(ctx, harness.NativeClientImage(t, image), cluster.WithClient(), ceph.WithIdleEntrypoint())
	if client != nil {
		testcontainers.CleanupContainer(t, client)
	}
	if err != nil {
		t.Fatal(err)
	}
	input, done := ceph.NewNativeInput(), make(chan struct{})
	var result ceph.NativeCommandResult
	var runErr error
	runCtx, stop := context.WithCancel(ctx)
	go func() {
		defer close(done)
		result, runErr = cluster.RunNativeCommand(runCtx, client, ceph.NativeCommand{
			Argv:    []string{"python3", "-c", pausedMapClient, pausedMapPool, pausedMapWorkdir, value},
			Timeout: 10 * time.Minute, MaxStdout: 64 << 10, MaxStderr: 64 << 10,
			Label: "paused OSDMap client", Input: input, MaxInput: 64,
		})
	}()
	t.Cleanup(func() {
		stop()
		<-done
		var unstopped *ceph.NativeCommandUnstoppedError
		if errors.As(runErr, &unstopped) {
			restorePausedMap(t, "client", unstopped.Stop)
		}
	})
	mark := func(name string) (pid int) {
		t.Helper()
		pollPausedMap(t, ctx, name, 200*time.Millisecond, func(ctx context.Context) (bool, error) {
			select {
			case <-done:
				return false, errors.Join(errors.New("the client ended before "+name+": "+string(result.Stderr)), runErr)
			default:
			}
			code, out, err := harness.SessionExec(ctx, client, "cat", pausedMapWorkdir+"/"+name)
			if err != nil {
				return false, err
			}
			if code != 0 {
				return false, nil
			}
			var fields struct{ PID int }
			err = json.Unmarshal([]byte(out), &fields)
			pid = fields.PID
			return err == nil, err
		})
		return pid
	}
	step := func(name string) int {
		t.Helper()
		if err := input.Write(ctx, []byte(name+"\n")); err != nil {
			t.Fatal(err)
		}
		return mark(name)
	}
	counters := func() harness.MapCounters {
		t.Helper()
		read := harness.ParseMapCounters([]byte(harness.ExecOutput(t, ctx, client, "ceph", "--admin-daemon", pausedMapWorkdir+"/client.asok", "perf", "dump", "objecter")))
		if read.Unavailable != "" {
			t.Fatal(read.Unavailable)
		}
		return read
	}
	committed := func(ctx context.Context) (first, last uint64) {
		t.Helper()
		var report struct {
			First uint64 `json:"osdmap_first_committed"`
			Last  uint64 `json:"osdmap_last_committed"`
		}
		if err := json.Unmarshal(harness.MustCeph(t, ctx, cluster, "report"), &report); err != nil || report.First == 0 || report.Last < report.First {
			t.Fatalf("ceph report: %+v: %v", report, err)
		}
		return report.First, report.Last
	}
	quota := 0
	advance := func() { // One pool change is one OSDMap epoch.
		t.Helper()
		quota++
		harness.MustCeph(t, ctx, cluster, "osd", "pool", "set-quota", pausedMapPool, "max_objects", strconv.Itoa(100000+quota))
	}

	pid := mark("ready")
	// The Objecter sets map_epoch only from the second map on.
	advance()
	if synced := step("sync"); pid <= 0 || synced != pid {
		t.Fatalf("client PID changed from %d to %d during sync", pid, synced)
	}
	before := counters()
	epoch := *before.MapEpoch
	if epoch == 0 {
		t.Fatal("missing initial client epoch")
	}

	pause, err := fault.Pause(ctx, cluster, client)
	if pause != nil {
		t.Cleanup(func() { restorePausedMap(t, "client pause", pause.Resume) })
	}
	if err != nil {
		t.Fatal(err)
	}
	paused := time.Now()
	for range pausedMapEpochs {
		advance()
	}
	first, last := committed(ctx)
	if last < epoch+pausedMapEpochs {
		t.Fatalf("only reached epoch %d from %d", last, epoch)
	}
	t.Logf("paused PID %d: client=%d first=%d last=%d", pid, epoch, first, last)
	if trimmed {
		// epoch+1 may already wait in the client's socket, so the first map
		// it has to ask for is epoch+2.
		pollPausedMap(t, ctx, fmt.Sprintf("first committed > %d", epoch+2), time.Second, func(ctx context.Context) (bool, error) {
			first, last = committed(ctx)
			return first > epoch+2, nil
		})
	} else if first > epoch+1 {
		t.Fatalf("the control trimmed: first committed %d, client epoch %d", first, epoch)
	}
	if err := pause.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	held := time.Since(paused)

	if resumed := step("io"); resumed != pid {
		t.Fatalf("client PID %d after the resume, want %d", resumed, pid)
	}
	after := counters()
	if *after.MapFull < *before.MapFull || *after.MapInc < *before.MapInc {
		t.Fatal("Objecter counters decreased")
	}
	full, inc := *after.MapFull-*before.MapFull, *after.MapInc-*before.MapInc
	t.Logf("PAUSED_OSDMAP_RECEIPT trimmed=%v client_epoch=%d first=%d last=%d after=%d full=%d inc=%d paused=%s",
		trimmed, epoch, first, last, *after.MapEpoch, full, inc, held.Round(time.Second))
	if *after.MapEpoch < last {
		t.Fatalf("client epoch %d, want at least %d", *after.MapEpoch, last)
	}
	if trimmed && (full == 0 || inc >= *after.MapEpoch-epoch) {
		t.Errorf("no full map after the trim: full %d, incremental %d", full, inc)
	}
	if !trimmed && (full != 0 || inc != *after.MapEpoch-epoch) {
		t.Errorf("the control needs incrementals only: full %d, incremental %d", full, inc)
	}
	// A second client reads the write back.
	if got := harness.ExecOutput(t, ctx, reader, "rados", "-p", pausedMapPool, "get", "after", "-"); got != value {
		t.Errorf("second client read %q", got)
	}
}
