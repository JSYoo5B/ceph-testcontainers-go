package cephfs_test

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

// The release that the MONs are replaced from.
const (
	olderMonitorRelease   = "19.2.8"
	olderMonitorEssential = "ghcr.io/jsyoo5b/ceph-testcontainers-essential:official-19.2.8"
	olderMonitorClient    = "ghcr.io/jsyoo5b/ceph-testcontainers-client:official-19.2.8"
)

func testCephFSStartAfterMonitorReleaseChange(t *testing.T) {
	// From Tentacle on, fs new takes the rank counts itself.
	harness.NeedsCeph(t, "filesystem settings in fs new", "20.2.0")
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		t.Run(mode.Name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
			defer cancel()
			cluster := startOlderMonitors(t, mode.Host)
			replaceEveryMonitor(t, ctx, cluster)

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

// startOlderMonitors starts a cluster of olderMonitorRelease without a
// filesystem. Only its CephFS image is the run's, which the later MDSs need.
func startOlderMonitors(t *testing.T, host bool) *ceph.Container {
	t.Helper()
	images := harness.IntegrationImageSet(t)
	opts := []testcontainers.ContainerCustomizer{
		ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(ceph.ImageSet{
			Essential: olderMonitorEssential, Client: olderMonitorClient, CephFS: cmp.Or(images.CephFS, images.All)})),
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(1).WithOSDCount(2)),
		ceph.WithMonitorStorage(ceph.MonitorStorage{}.WithVolume()),
		harness.FunctionalOSDConfig(t),
	}
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	cluster, _ := harness.NewServiceClusterWithOptions(t, olderMonitorEssential, opts...)
	return cluster
}

// replaceEveryMonitor moves the MONs to the run's release one at a time.
func replaceEveryMonitor(t *testing.T, ctx context.Context, cluster *ceph.Container) {
	t.Helper()
	images := harness.IntegrationImageSet(t)
	monitors, err := cluster.Monitors(ctx)
	if err != nil || len(monitors) != 3 {
		t.Fatalf("%d MONs: %v", len(monitors), err)
	}
	for _, old := range monitors {
		replaced, err := old.Replace(ctx, ceph.DaemonOptions{}.WithImage(cmp.Or(images.Essential, images.All)))
		if err != nil {
			t.Fatalf("replace mon.%s: %v", old.DaemonName, err)
		}
		if release, err := replaced.Version(ctx); err != nil || strings.HasPrefix(release, "19.") {
			t.Fatalf("mon.%s runs %q after its replacement: %v", old.DaemonName, release, err)
		}
	}
	if facts, err := ceph.FactsOf(cluster); err != nil || facts.CephVersion != olderMonitorRelease {
		t.Fatalf("recorded release %q, want %s: %v", facts.CephVersion, olderMonitorRelease, err)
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
