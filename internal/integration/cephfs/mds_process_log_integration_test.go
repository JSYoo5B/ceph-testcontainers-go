package cephfs_test

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
)

// TestCephFSMDSProcessLog replaces the MONs' key of the MDS and fails it. The
// MDS respawns in its container, and its new process exits because the MONs
// refuse the key that its keyring still holds. Its process log starts at the
// respawn marker of the replaced process or, when that process lost the
// marker with its log thread, reports that the start was not found.
func TestCephFSMDSProcessLog(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	m := startCephFSSingleMDS(t, ctx)
	entity := "mds." + m.MDS.Name
	index := slices.IndexFunc(m.FS.MDSs(), func(d *cephfs.MDS) bool { return d.DaemonName == m.MDS.Name })
	if index < 0 {
		t.Fatalf("active %s has no owned daemon", entity)
	}
	daemon := m.FS.MDSs()[index]
	read := func() *diagnostics.ProcessLog {
		t.Helper()
		log, err := diagnostics.CollectProcessLog(ctx, m.Cluster, daemon, diagnostics.LogConfig{})
		if err != nil {
			t.Fatal(err)
		}
		return log
	}
	running := read()
	if running.Status != diagnostics.LogComplete || !running.Running || !strings.Contains(running.Start.Text, ", process ceph-mds, pid ") {
		t.Fatalf("running MDS process log = %+v, start %+v", running.LogSource, running.Start)
	}

	data, err := m.Cluster.Ceph(ctx, "auth", "get", entity, "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var entries []struct {
		Caps map[string]string `json:"caps"`
	}
	if err := json.Unmarshal(data, &entries); err != nil || len(entries) != 1 || len(entries[0].Caps) == 0 {
		t.Fatalf("auth get %s = %d entries, %v", entity, len(entries), err)
	}
	replaced := time.Now()
	harness.CephCommand(t, ctx, m.Cluster, "auth", "rm", entity)
	add := []string{"auth", "add", entity}
	for service, caps := range entries[0].Caps {
		add = append(add, service, caps)
	}
	harness.CephCommand(t, ctx, m.Cluster, add...)
	harness.CephCommand(t, ctx, m.Cluster, "mds", "fail", strconv.FormatUint(m.MDS.GID, 10))

	seen, err := harness.Observe(ctx, 2*time.Minute, 30*time.Second, time.Second, func(context.Context) (*diagnostics.ProcessLog, bool, error) {
		log := read()
		return log, !log.Running && log.Status != diagnostics.LogChanged, nil
	})
	if err != nil {
		t.Fatalf("%s did not exit after its key was replaced: %v", entity, err)
	}
	log := seen.Value
	if !slices.ContainsFunc(log.Lines, func(line diagnostics.LogLine) bool {
		return !line.Time.Before(replaced) && line.Text == "failed to fetch mon config (--no-mon-config to skip)"
	}) {
		t.Fatalf("%s exited without a respawned process that failed to fetch the MON config: %+v", entity, log.LogSource)
	}
	// Look for the marker without the collector's own pattern.
	marker := slices.IndexFunc(log.Lines, func(line diagnostics.LogLine) bool {
		return !line.Time.Before(replaced) && strings.HasSuffix(line.Text, " "+entity+"  exe_path /proc/self/exe")
	})
	switch {
	case marker == 0:
		if log.Status != diagnostics.LogComplete || log.Start != log.Lines[0] {
			t.Fatalf("process log from the respawn marker = %+v, start %+v", log.LogSource, log.Start)
		}
	case marker > 0:
		t.Fatalf("the process log does not start at the respawn marker, its line %d: %+v, start %+v", marker, log.LogSource, log.Start)
	default:
		if log.Status != diagnostics.LogStartNotFound || log.Start != (diagnostics.LogLine{}) || log.Lines[0] != running.Start || !log.Since.Equal(running.Start.Time) {
			t.Fatalf("process log without the respawn marker = %+v, start %+v", log.LogSource, log.Start)
		}
	}
	t.Logf("%s: %s process log of the refused respawn, marker logged %t, %d lines", m.Version, log.Status, marker == 0, len(log.Lines))
}
