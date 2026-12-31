package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/testcontainers/testcontainers-go"
)

func TestHostFailureDomainPool(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	for _, mode := range harness.NetworkModes(t, "bridge", "host") {
		t.Run(mode.Name, func(t *testing.T) { testHostFailureDomainPool(t, mode.Host) })
	}
}

func testHostFailureDomainPool(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	layout := []ceph.OSDConfig{
		{Host: "host-a", Rack: "rack-a", Root: "tc-storage", DeviceClass: "fast"},
		{Host: "host-b", Rack: "rack-b", Root: "tc-storage", DeviceClass: "fast"},
		{Host: "host-c", Rack: "rack-c", Root: "tc-storage", DeviceClass: "fast"},
		// A second OSD on host-a, which the class keeps out of the pool below.
		{Host: "host-a", Rack: "rack-a", Root: "tc-storage", DeviceClass: "slow"},
	}
	opts := []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithInitialOSDs(layout...).WithPoolDefaults(3, 2).WithDefaultCRUSHRoot("tc-storage"))}
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	cluster, client := harness.NewServiceCluster(t, opts...)
	pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{
		Name: "tc-host-replicated", PGNum: 8, Application: "rados",
		FailureDomain: "host", CRUSHRoot: "tc-storage", DeviceClass: "fast",
	})
	if err != nil {
		t.Fatal(err)
	}
	if pool.Replicas != 3 || pool.MinSize != 2 {
		t.Fatalf("cluster pool defaults were not applied: %+v", pool)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	// Inspect Ceph's CRUSH hierarchy independently of the Go descriptors. Logical
	// hosts/racks model placement on one Docker engine; stopping a fast OSD
	// removes the only daemon of that class in its host's failure domain.
	hostByOSD := make(map[int]string)
	for _, osd := range clusteraccess.OSDs(t, cluster) {
		output, err := cluster.Ceph(ctx, "osd", "find", strconv.Itoa(osd.ID), "--format", "json")
		if err != nil {
			t.Fatal(err)
		}
		var location struct {
			OSD   int `json:"osd"`
			CRUSH struct {
				Host string `json:"host"`
				Rack string `json:"rack"`
				Root string `json:"root"`
			} `json:"crush_location"`
		}
		if err := json.Unmarshal(output, &location); err != nil {
			t.Fatal(err)
		}
		placement := osd.Placement()
		if location.OSD != osd.ID || location.CRUSH.Host != placement.Host || location.CRUSH.Rack != placement.Rack || location.CRUSH.Root != placement.Root {
			t.Fatalf("osd.%d CRUSH location differs from its requested topology: %s", osd.ID, output)
		}
		hostByOSD[osd.ID] = location.CRUSH.Host
	}
	output, err := cluster.Ceph(ctx, "osd", "crush", "class", "ls-osd", "fast", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var classOSDs []int
	if err := json.Unmarshal(output, &classOSDs); err != nil || len(classOSDs) != 3 {
		t.Fatalf("requested device class did not select the three OSDs: %s error=%v", output, err)
	}
	for _, osd := range clusteraccess.OSDs(t, cluster) {
		if slices.Contains(classOSDs, osd.ID) != (osd.Placement().DeviceClass == "fast") {
			t.Fatalf("osd.%d of class %s in the native class listing %v", osd.ID, osd.Placement().DeviceClass, classOSDs)
		}
	}
	for index := range 16 {
		output, err := cluster.Ceph(ctx, "osd", "map", pool.Name, fmt.Sprintf("object-%02d", index), "--format", "json")
		if err != nil {
			t.Fatal(err)
		}
		var mapping struct {
			Acting []int `json:"acting"`
		}
		if err := json.Unmarshal(output, &mapping); err != nil {
			t.Fatal(err)
		}
		hosts := make(map[string]struct{})
		for _, id := range mapping.Acting {
			host := hostByOSD[id]
			if host == "" || !slices.Contains(classOSDs, id) {
				t.Fatalf("acting set selected an OSD outside the requested root/class: %s", output)
			}
			hosts[host] = struct{}{}
		}
		if len(mapping.Acting) != 3 || len(hosts) != 3 {
			t.Fatalf("acting set did not span three distinct hosts: %s", output)
		}
	}
	harness.ExecCommand(t, ctx, client, "python3", "-c", hostPlacementClientScript, pool.Name, "seed")
	domains := objectDomainProbe{cluster: cluster, client: client, hosts: hostByOSD}
	fastHosts := ceph.PoolPlacement{CRUSHRoot: "tc-storage", FailureDomain: "host", DeviceClass: "fast"}
	domains.checkSharedHost(t, ctx, fastHosts)
	seeded := expect.ObjectDomains{Pool: domains.pool(t, ctx, pool.Name), Object: "object-00", Size: 3, Placement: fastHosts}
	domains.check(t, ctx, "before", seeded)
	// A name maps like an object, whether or not the object exists.
	unwritten := seeded
	unwritten.Object = "never-written"
	domains.check(t, ctx, "unwritten", unwritten)
	domains.requireAbsent(t, ctx, pool.Name, unwritten.Object)
	failed := clusteraccess.OSDs(t, cluster)[0]
	stopTimeout := 5 * time.Second
	if err := failed.Stop(ctx, &stopTimeout); err != nil {
		t.Fatal(err)
	}
	waitPlacementOSDDown(t, ctx, cluster, failed.ID)
	// min_size=2 permits writes with the third host unavailable. Each phase is
	// a fresh native librados session, and verify retains the outage writes.
	harness.ExecCommand(t, ctx, client, "python3", "-c", hostPlacementClientScript, pool.Name, "outage")
	domains.check(t, ctx, "outage", seeded, expect.ObjectDomainSize)
	if err := failed.Start(ctx); err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	domains.check(t, ctx, "recovered", seeded)
	harness.ExecCommand(t, ctx, client, "python3", "-c", hostPlacementClientScript, pool.Name, "verify")
	t.Logf("three host domains with replicas=3/min_size=2: acting sets span hosts; native reads/writes survive host %s down and recover after restart", failed.Placement().Host)
}
