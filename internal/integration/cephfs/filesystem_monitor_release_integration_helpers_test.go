package cephfs_test

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

func testCephFSStartAfterMonitorReleaseChange(t *testing.T, older, newer harness.PairRelease) {
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		t.Run(mode.Name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
			defer cancel()
			cluster := startOlderMonitors(t, older, newer, mode.Host)
			replaceEveryMonitor(t, ctx, cluster, older, newer)

			client := harness.ToolkitContainer(t, cluster)
			names := []string{"release-first", "release-second"}
			for _, name := range names {
				fs, err := cephfs.Start(ctx, cluster, cephfs.Config{Name: name})
				if err != nil {
					t.Fatalf("start %s: %v", name, err)
				}
				requireStandbyIsolation(t, ctx, cluster, name)
				harness.ExecCommand(t, ctx, client, "python3", "-c", cephFSClientScript, fs.FilesystemName, "seed")
			}
			requireInlineCreation(t, ctx, cluster, names)
			if got := cephfs.Filesystems(cluster); len(got) != len(names) {
				t.Fatalf("the cluster owns %d filesystems, want %d", len(got), len(names))
			}
		})
	}
}

// startOlderMonitors starts a cluster of the older release without a
// filesystem. Only its CephFS image is the newer one, which the later MDSs need.
func startOlderMonitors(t *testing.T, older, newer harness.PairRelease, host bool) *ceph.Container {
	t.Helper()
	images := older.Images
	images.CephFS = newer.Images.CephFS
	opts := []testcontainers.ContainerCustomizer{
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(1).WithOSDCount(2)),
		ceph.WithMonitorStorage(ceph.MonitorStorage{}.WithVolume()),
	}
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	cluster, _ := harness.NewPairCluster(t, ceph.Run, images, opts...)
	return cluster
}

// replaceEveryMonitor moves the MONs to the newer release one at a time.
func replaceEveryMonitor(t *testing.T, ctx context.Context, cluster *ceph.Container, older, newer harness.PairRelease) {
	t.Helper()
	monitors, err := cluster.Monitors(ctx)
	if err != nil || len(monitors) != 3 {
		t.Fatalf("%d MONs: %v", len(monitors), err)
	}
	for _, old := range monitors {
		replaced, err := old.Replace(ctx, ceph.DaemonOptions{}.WithImage(newer.Images.Essential))
		if err != nil {
			t.Fatalf("replace mon.%s: %v", old.DaemonName, err)
		}
		if release, err := replaced.Version(ctx); err != nil || release != newer.Release {
			t.Fatalf("mon.%s runs %q after its replacement: %v", old.DaemonName, release, err)
		}
	}
	if facts, err := ceph.FactsOf(cluster); err != nil || facts.CephVersion != older.Release {
		t.Fatalf("recorded release %q, want %s: %v", facts.CephVersion, older.Release, err)
	}
}

func requireStandbyIsolation(t *testing.T, ctx context.Context, cluster *ceph.Container, name string) {
	t.Helper()
	data, err := cluster.Ceph(ctx, "fs", "get", name, "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var native struct {
		MDSMap struct {
			Flags struct {
				Refuse *bool `json:"refuse_standby_for_another_fs"`
			} `json:"flags_state"`
		} `json:"mdsmap"`
	}
	if err := json.Unmarshal(data, &native); err != nil || native.MDSMap.Flags.Refuse == nil || !*native.MDSMap.Flags.Refuse {
		t.Fatalf("%s does not keep its standbys: %s, %v", name, data, err)
	}
}

// requireInlineCreation reads the MONs' audit log. The MONs of the older
// release got the rank counts in separate fs set commands.
func requireInlineCreation(t *testing.T, ctx context.Context, cluster *ceph.Container, names []string) {
	t.Helper()
	var audit []string
	for _, name := range names {
		// The log is committed shortly after the command.
		if _, err := harness.Observe(ctx, time.Minute, 20*time.Second, time.Second, func(probeCtx context.Context) (struct{}, bool, error) {
			data, err := cluster.Ceph(probeCtx, "log", "last", "1000", "info", "audit")
			if err != nil {
				return struct{}{}, false, nil
			}
			audit = strings.Split(string(data), "\n")
			return struct{}{}, slices.ContainsFunc(audit, func(line string) bool {
				return strings.Contains(line, `"prefix": "fs new"`) && strings.Contains(line, `"`+name+`"`) && strings.Contains(line, "max_mds")
			}), nil
		}); err != nil {
			t.Fatalf("no fs new of %s carries its rank counts: %v\n%s", name, err, strings.Join(audit, "\n"))
		}
		if slices.ContainsFunc(audit, func(line string) bool {
			return strings.Contains(line, `"prefix": "fs set"`) && strings.Contains(line, `"`+name+`"`) && strings.Contains(line, `"max_mds"`)
		}) {
			t.Fatalf("max_mds of %s was set after its creation:\n%s", name, strings.Join(audit, "\n"))
		}
	}
}
