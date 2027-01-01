package cephfs

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// dumpControl runs read before each FSMap read, with its number from 1. A
// failed read does not reach the wrapped fixture.
type dumpControl struct {
	testcontainers.Container
	reads atomic.Int64
	read  func(ctx context.Context, n int64) (code int, err error)
}

func (c *dumpControl) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if strings.Join(clustertest.ModuleArgs(args), " ") == "fs dump --format json" {
		if code, err := c.read(ctx, c.reads.Add(1)); code != 0 || err != nil {
			return code, strings.NewReader(""), err
		}
	}
	return c.Container.Exec(ctx, args, opts...)
}

const settledMDSMap = `{"standbys":[
{"name":"tenant-1","gid":21,"rank":-1,"state":"up:standby","join_fscid":7}],"filesystems":[{"id":7,"mdsmap":{"fs_name":"tenant","max_mds":1,"metadata_pool":1,"data_pools":[2],"info":{
"gid_20":{"name":"tenant-0","gid":20,"rank":0,"state":"up:active","join_fscid":7}}}}]}`

// mdsWaits are the waits for the MDS topology. Each finds settledMDSMap settled.
var mdsWaits = map[string]func(context.Context, *Filesystem) error{
	"ready": func(ctx context.Context, fs *Filesystem) error { return fs.WaitReady(ctx) },
	"replay followers": func(ctx context.Context, fs *Filesystem) error {
		return fs.fleet().waitReplayFollowersStandby(ctx, 1)
	},
	"rank handoff": func(ctx context.Context, fs *Filesystem) error {
		return fs.fleet().setMDSCounts(ctx, 1, 1, 1)
	},
}

func mdsWaitFixture(t *testing.T, native string, read func(context.Context, int64) (int, error)) (*Filesystem, *failingCLI, *dumpControl) {
	t.Helper()
	fs, cli := replayScaleFixture(t)
	fs.config.StandbyReplay = false
	cli.Output["fs dump --format json"] = native
	control := &dumpControl{Container: cli, read: read}
	cluster := fs.base().Cluster()
	cluster.Container = control
	testhelper.TestSetStartupTimeout(cluster, time.Minute)
	return fs, cli, control
}

func TestMDSWaitsEndOnAPermanentRefusal(t *testing.T) {
	unsettled := strings.Replace(settledMDSMap, "up:active", "up:replay", 1)
	for name, wait := range mdsWaits {
		for _, change := range []string{"removed", "recreated", "unregistered", "terminated"} {
			t.Run(name+"/"+change, func(t *testing.T) {
				t.Parallel()
				fs, cli, control := mdsWaitFixture(t, unsettled, func(context.Context, int64) (int, error) { return 0, nil })
				cluster := fs.base().Cluster()
				switch change {
				case "removed":
					cli.Output["fs dump --format json"] = `{"epoch":9,"standbys":[],"filesystems":[]}`
				case "recreated":
					cli.Output["fs dump --format json"] = strings.Replace(unsettled, `"id":7`, `"id":8`, 1)
				case "unregistered":
					delete(filesystems(cluster).byName, "tenant")
				case "terminated":
					testhelper.TestSetClosed(cluster, true)
				}
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				err := wait(ctx, fs)
				if !errors.Is(err, ceph.ErrInvalidRequest) || errors.Is(err, context.DeadlineExceeded) || control.reads.Load() > 1 {
					t.Fatalf("after %d reads: %v", control.reads.Load(), err)
				}
			})
		}
	}
}

func TestMDSWaitsRetryATransientFailure(t *testing.T) {
	for name, wait := range mdsWaits {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fs, _, control := mdsWaitFixture(t, settledMDSMap, func(_ context.Context, n int64) (int, error) {
				if n == 1 {
					return 5, nil
				}
				return 0, nil
			})
			if err := wait(t.Context(), fs); err != nil || control.reads.Load() != 2 {
				t.Fatalf("after %d reads: %v", control.reads.Load(), err)
			}
		})
	}
}

// The deadline passes inside the second read. The error keeps what the first
// one saw, and the failure of the first one.
func TestMDSWaitsReportWhatTheyLastSaw(t *testing.T) {
	waits := map[string]func(context.Context, *Filesystem) error{
		"surplus daemon": func(ctx context.Context, fs *Filesystem) error {
			return fs.fleet().retireMDS(ctx, MDSDaemonStatus{Name: "tenant-1", GID: 21, State: "up:standby", Owned: true})
		},
	}
	for name, wait := range mdsWaits {
		waits[name] = wait
	}
	for name, wait := range waits {
		for _, failed := range []bool{false, true} {
			t.Run(name+map[bool]string{false: "/unsettled", true: "/failed read"}[failed], func(t *testing.T) {
				t.Parallel()
				ctx := clustertest.NewSignalDeadline(t.Context())
				unsettled := strings.Replace(settledMDSMap, `"max_mds":1`, `"max_mds":2`, 1)
				fs, _, _ := mdsWaitFixture(t, unsettled, func(ctx2 context.Context, n int64) (int, error) {
					if n == 2 {
						ctx.Expire()
						return 0, ctx2.Err()
					}
					if failed {
						return 5, nil
					}
					return 0, nil
				})
				err := wait(ctx, fs)
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("wait error = %v", err)
				}
				var native *ceph.NativeFailure
				if failed {
					if !errors.As(err, &native) || !errors.Is(err, ceph.ErrNativeFailure) {
						t.Fatalf("the failed read is hidden: %v", err)
					}
					return
				}
				seen := []string{"active=[{tenant-0 0 20 up:active true}]", "standby=[{tenant-1 -1 21 up:standby true}]", "replay=[]", "max_mds=2"}
				if name == "surplus daemon" {
					seen = []string{"mds.tenant-1 generation 21 is still in the FSMap"}
				}
				for _, text := range seen {
					if !strings.Contains(err.Error(), text) {
						t.Errorf("error lacks %q: %v", text, err)
					}
				}
			})
		}
	}
}
