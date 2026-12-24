//go:build all || (integration && (!ci || (ci_short && (!ci_batch || ci_batch_cephfs_fixtures_sessions))))

//ci: timeout=25m job-timeout=35 image-roles=essential,client,cephfs

package cephfs_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

func TestCephFSMDSAdminSocket(t *testing.T) {
	harness.ParallelWhenEnabled(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	cluster, client := harness.NewServiceClusterRun(t, harness.CEPHFSRun, image, opts...)
	fs := cephfs.Filesystems(cluster)[0]
	if err := fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	status, err := fs.MDSStatus(ctx)
	if err != nil || len(status.Active) != 1 {
		t.Fatalf("active MDS: %+v, %v", status, err)
	}
	mds := fs.MDSs()[0]
	run := func(args ...string) []byte {
		t.Helper()
		data, err := mds.AdminSocket(ctx, args...)
		if err != nil {
			t.Fatalf("admin socket %v: %v", args, err)
		}
		return data
	}
	var local struct {
		State string
		ID    uint64
	}
	if data := run("status"); json.Unmarshal(data, &local) != nil || local.State != "up:active" || local.ID != status.Active[0].GID || local.ID == 0 {
		t.Fatalf("status %s, active %+v", data, status.Active[0])
	}

	const dir = "/tmp/mds-socket-holder"
	harness.ExecOutput(t, ctx, client, "sh", "-c", `mkdir -p "$3" && printf '%s' "$1" > "$3/holder.py" && nohup python3 "$3/holder.py" "$2" "$3" "$4" > "$3/log" 2>&1 &`,
		"sh", cephFSSessionHolder, fs.FilesystemName, dir, "/socket-test")
	holder := harness.WaitClientFile(t, ctx, client, dir+"/id", dir+"/log")
	type session struct{ ID uint64 }
	var sessions []session
	if data := run("session", "ls"); json.Unmarshal(data, &sessions) != nil || !slices.ContainsFunc(sessions, func(s session) bool { return strconv.FormatUint(s.ID, 10) == holder }) {
		t.Fatalf("client.%s missing from %s", holder, data)
	}

	const key = "mds_max_snaps_per_dir"
	read := func(data []byte) string {
		t.Helper()
		var config map[string]string
		if err := json.Unmarshal(data, &config); err != nil {
			t.Fatalf("config get: %s, %v", data, err)
		}
		return config[key]
	}
	prior := read(run("config", "get", key))
	if prior != "100" {
		t.Fatalf("initial %s = %q", key, prior)
	}
	func() {
		defer func() {
			run("config", "set", key, prior)
			if got := read(run("config", "get", key)); got != prior {
				t.Errorf("restored %s = %s, want %s", key, got, prior)
			}
		}()
		run("config", "set", key, "90")
		if got := read(run("config", "get", key)); got != "90" {
			t.Fatalf("local %s = %s", key, got)
		}
		if got := read(harness.MustCeph(t, ctx, cluster, "tell", "mds."+mds.DaemonName, "config", "get", key, "--format", "json")); got != "90" {
			t.Fatalf("tell %s = %s", key, got)
		}
	}()
	if _, err := mds.AdminSocket(ctx, "unknown-mds-command"); !errors.Is(err, ceph.ErrNativeFailure) {
		t.Fatalf("unknown command: %v", err)
	}
}
