package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/config"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/testcontainers/testcontainers-go"
)

func fileOption(t *testing.T, name string) testcontainers.ContainerCustomizer {
	t.Helper()
	data, err := os.ReadFile("../../config/examples/" + name)
	if err != nil {
		t.Fatal(err)
	}
	opt, err := config.Decode(data)
	if err != nil {
		t.Fatal(err)
	}
	return opt
}

func testFixtureConfig(t *testing.T) {
	hosts := ceph.ClusterConfig{}.WithMonitorCount(3).WithInitialOSDs(ceph.OSDConfig{Host: "h1"}, ceph.OSDConfig{Host: "h2"}, ceph.OSDConfig{Host: "h3"}).WithPoolDefaults(3, 2).WithPools(ceph.PoolConfig{Name: "app-data", Application: "rados", FailureDomain: "host"})
	for _, tc := range []struct {
		name     string
		goOption ceph.Option
	}{
		{"minimal", ceph.WithClusterConfig(ceph.ClusterConfig{})},
		{"quorum", ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialManagers().WithNoInitialOSDs())},
		{"hosts", ceph.WithClusterConfig(hosts)},
		{"volumes", rbd.WithPools(ceph.PoolConfig{Name: "volumes"})},
	} {
		for _, source := range []string{"file", "go"} {
			t.Run(tc.name+"/"+source, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
				defer cancel()
				image, opts := harness.IntegrationImages(t)
				var opt testcontainers.ContainerCustomizer = tc.goOption
				if source == "file" {
					opt = fileOption(t, tc.name+".json")
				}
				opts = append(opts, opt)
				if tc.name == "hosts" {
					path := t.TempDir() + "/ceph.conf"
					if err := os.WriteFile(path, []byte("[osd]\nosd_max_pg_per_osd_hard_ratio = 7\n"), 0600); err != nil {
						t.Fatal(err)
					}
					opts = append(opts, ceph.WithConfigFile(path))
				}
				host := tc.name == "volumes"
				if host {
					opts = append(opts, ceph.WithHostNetwork())
				}
				c, err := ceph.Run(ctx, image, opts...)
				if c != nil {
					testcontainers.CleanupContainer(t, c)
				}
				if err != nil {
					t.Fatal(err)
				}
				facts := harness.StaticFacts(c)
				if facts.Images.Essential != image || facts.UsesHostNetwork != host {
					t.Fatal("image or network mismatch")
				}
				t.Logf("Ceph %s host=%t", facts.CephVersion, host)
				ob := harness.ObserveCluster(c)
				if err := ob.WaitForQuorum(ctx); err != nil {
					t.Fatal(err)
				}
				q, err := ob.QuorumStatus(ctx)
				mons, osds := 1, 2
				if tc.name == "hosts" {
					mons, osds = 3, 3
				}
				if tc.name == "quorum" {
					osds = 0
				}
				if err != nil || len(q.QuorumNames) != mons || q.MonMap.FSID == "" || q.MonMap.FSID != strings.TrimSpace(string(harness.MustCeph(t, ctx, c, "fsid"))) {
					t.Fatalf("quorum mismatch: %v", err)
				}
				mgrs := clusteraccess.Managers(t, c)
				if osds == 0 {
					if len(mgrs) != 0 || len(clusteraccess.OSDs(t, c)) != 0 {
						t.Fatal("expected only monitors")
					}
					return
				}
				if tc.name == "minimal" {
					// The document declares no pool, and WaitForClean needs a PG.
					if _, err := c.CreatePool(ctx, ceph.PoolConfig{Name: "tc-clean", Application: "rados"}); err != nil {
						t.Fatal(err)
					}
				}
				if err := ob.WaitForClean(ctx); err != nil {
					t.Fatal(err)
				}
				mgr, err := ob.ManagerStatus(ctx)
				if err != nil || len(mgrs) != 1 || !mgr.Available || mgr.ActiveName != mgrs[0].DaemonName || len(mgr.Standbys) != 0 {
					t.Fatalf("unexpected manager %+v: %v", mgr, err)
				}
				states, err := ob.OSDStates(ctx)
				if err != nil || len(states) != osds {
					t.Fatalf("unexpected OSDs %+v: %v", states, err)
				}
				for _, s := range states {
					if !s.Up || !s.In {
						t.Fatal(s)
					}
				}
				if tc.name == "hosts" {
					value := strings.TrimSpace(string(harness.MustCeph(t, ctx, c, "config", "show", "osd.0", "osd_max_pg_per_osd_hard_ratio")))
					if value != "7" && value != "7.000000" {
						t.Fatalf("ceph.conf setting = %q", value)
					}
					p, err := c.Pool(ctx, "app-data")
					if err != nil || p.Replicas != 3 || p.MinSize != 2 {
						t.Fatalf("pool %+v: %v", p, err)
					}
					for i, o := range clusteraccess.OSDs(t, c) {
						var find struct {
							Location struct{ Host string } `json:"crush_location"`
						}
						data := harness.MustCeph(t, ctx, c, "osd", "find", strconv.Itoa(o.ID), "--format", "json")
						if json.Unmarshal(data, &find) != nil || find.Location.Host != fmt.Sprintf("h%d", i+1) {
							t.Fatalf("OSD %d host %s", o.ID, find.Location.Host)
						}
					}
				}
				if host {
					checkVolumeClient(t, ctx, c, image)
				}
			})
		}
	}
}

func checkVolumeClient(t *testing.T, ctx context.Context, c *ceph.Container, image string) {
	t.Helper()
	if _, err := rbd.ListNamespaces(ctx, c, "volumes"); err != nil {
		t.Fatal(err)
	}
	pools, err := harness.ObserveCluster(c).Pools(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range pools {
		if p.Name == "rbd" {
			t.Fatal("unrequested rbd pool")
		}
	}
	client, err := testcontainers.Run(ctx, harness.NativeClientImage(t, image), c.WithClient(), ceph.WithIdleEntrypoint())
	if client != nil {
		testcontainers.CleanupContainer(t, client)
	}
	if err != nil {
		t.Fatal(err)
	}
	harness.ExecCommand(t, ctx, client, "sh", "-ec", "printf topology > /tmp/input && rbd import /tmp/input volumes/probe --no-progress")
	harness.VerifyRBDBytes(t, ctx, client, "volumes/probe", []byte("topology"))
}

func testFixtureConfigPartial(t *testing.T) {
	for _, suffix := range []string{".json", ".fixture.json", ".fixture.yaml"} {
		t.Run(suffix, func(t *testing.T) { testFixtureConfigPartialFile(t, suffix) })
	}
}

func testFixtureConfigPartialFile(t *testing.T, suffix string) {
	image, opts := harness.IntegrationImages(t)
	c, err := ceph.Run(t.Context(), image, append(opts, fileOption(t, "minimal"+suffix), ceph.WithStartupTimeout(15*time.Second), testcontainers.WithEntrypoint("/bin/sh", "-c", "exit 23"))...)
	if c != nil {
		testcontainers.CleanupContainer(t, c)
	}
	if err == nil || c == nil {
		t.Fatalf("expected partial start: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	checkPartialCleanup(t, ctx, c, false)
}

func testDocumentRegions(t *testing.T) {
	for _, suffix := range []string{".json", ".fixture.json", ".fixture.yaml"} {
		t.Run(suffix, func(t *testing.T) { testDocumentRegionsFile(t, suffix) })
	}
}

func testDocumentRegionsFile(t *testing.T, suffix string) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	c := harness.NewRegionalCluster(t, ceph.Run, fileOption(t, "regions"+suffix))
	if err := harness.ObserveCluster(c).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	layout, err := c.Zones(ctx)
	if err != nil || len(layout.Zones) != 3 || layout.QuorumZone != "central" || !harness.StaticFacts(c).HasSeparateClusterNetwork {
		t.Fatalf("regional layout: %+v %v", layout, err)
	}
	expected := map[string]string{"mon.a": "east", "mon.b": "west", "mon.c": "central", "mgr.a": "east", "mgr.b": "west"}
	osds := clusteraccess.OSDs(t, c)
	if len(osds) != 3 {
		t.Fatalf("got %d OSDs", len(osds))
	}
	for i, osd := range osds {
		zone := []string{"east", "west", "central"}[i]
		expected[fmt.Sprintf("osd.%d", osd.ID)] = zone
		var find struct {
			Location struct{ Zone string } `json:"crush_location"`
		}
		if json.Unmarshal(harness.MustCeph(t, ctx, c, "osd", "find", strconv.Itoa(osd.ID), "--format", "json"), &find) != nil || find.Location.Zone != zone {
			t.Fatalf("OSD %d CRUSH zone %q", osd.ID, find.Location.Zone)
		}
	}
	for name, zone := range expected {
		if _, got := harness.ZoneMember(t, layout, name); got != zone {
			t.Errorf("%s in %s, want %s", name, got, zone)
		}
	}
	value := strings.TrimSpace(string(harness.MustCeph(t, ctx, c, "config", "show", "osd.0", "osd_max_pg_per_osd_hard_ratio")))
	if value != "7" && value != "7.000000" {
		t.Fatalf("embedded config = %q", value)
	}
	east := harness.RegionalClient(t, ctx, c, "east")
	west := harness.RegionalClient(t, ctx, c, "west")
	harness.ExecCommand(t, ctx, east, "sh", "-ec", "printf regional > /tmp/probe && rados -p regional put test /tmp/probe")
	harness.ExecCommand(t, ctx, west, "sh", "-ec", "rados -p regional get test /tmp/result && test \"$(cat /tmp/result)\" = regional")
}
