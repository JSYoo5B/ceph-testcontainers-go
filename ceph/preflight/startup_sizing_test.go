package preflight_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/config"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/qualified"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
)

func sizingImages() ceph.Option {
	return sizingRelease("20.2.6")
}

func sizingRelease(release string) ceph.Option {
	ref := func(role string) string {
		return "ghcr.io/jsyoo5b/ceph-testcontainers-" + role + ":official-" + release
	}
	return ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(ceph.ImageSet{
		Essential: ref("essential"), Client: ref("client"), RGW: ref("rgw"), CephFS: ref("cephfs"), RBDAux: ref("rbd-aux"),
	}))
}

func sizingDocument(t *testing.T, doc string) testcontainers.ContainerCustomizer {
	t.Helper()
	opt, err := config.Decode([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	return opt
}

func TestStartupMeasuredPlans(t *testing.T) {
	input := preflight.StartupPlan{Package: "rbd", Architecture: "amd64", ShortWorkload: true}
	budget := preflight.ResourceBudget{FreeMemoryMiB: new(int64(5000)), MemoryLimitMiB: new(int64(3000))}
	storage := ceph.OSDStorage{}.WithBlockSize(768 << 20).WithStartupBenchmark(ceph.OSDBenchmarkSkip)
	cluster := ceph.ClusterConfig{}.WithOSDCount(3)
	for _, tc := range []struct {
		doc                 string
		opts                []testcontainers.ContainerCustomizer
		pg                  int
		memory, squid, disk int64
	}{
		{`{"Version":1}`, nil, 9, 1440, 1696, 2688},
		{`{"Version":1,"OSDs":{"Count":3},"OSDStorage":{"InMemory":3221225472,"BlockSize":805306368,"StartupBenchmark":"skip"},"RBD":[{"Name":"data","PGNum":16}]}`,
			[]testcontainers.ContainerCustomizer{ceph.WithClusterConfig(cluster), ceph.WithOSDStorage(storage.WithInMemory(3072 << 20)), rbd.WithPools(ceph.PoolConfig{Name: "data", PGNum: 16})}, 17, 4800, 5056, 640},
		{`{"Version":1,"OSDs":{"Count":3},"Monitors":3,"Managers":{"Count":2},"OSDStorage":{"BlockSize":805306368,"StartupBenchmark":"skip"},"Pools":[{"Name":"extra"}],"CephFS":[{"StandbyMDS":1,"StandbyReplay":true}],"RGW":[{}]}`,
			[]testcontainers.ContainerCustomizer{ceph.WithClusterConfig(cluster.WithMonitorCount(3).WithManagerCount(2).WithPools(ceph.PoolConfig{Name: "extra"})), ceph.WithOSDStorage(storage), cephfs.WithFilesystems(cephfs.Config{StandbyMDS: 1, StandbyReplay: true}), rgw.WithGateways(rgw.Config{})}, 65, 3072, 3584, 3200},
		{`{"Version":1,"OSDs":{"Count":3},"Managers":{"Count":2},"OSDStorage":{"BlockSize":805306368,"StartupBenchmark":"skip","Volume":true},"MonitorStorage":{"Volume":true},"RBD":[{"Name":"data","PGNum":16}]}`,
			[]testcontainers.ContainerCustomizer{ceph.WithClusterConfig(cluster.WithManagerCount(2)), ceph.WithOSDStorage(storage.WithVolume()), ceph.WithMonitorStorage(ceph.MonitorStorage{}.WithVolume()), rbd.WithPools(ceph.PoolConfig{Name: "data", PGNum: 16})}, 17, 1856, 2368, 2944},
		{`{"Version":1,"OSDs":{"Count":3},"Monitors":3,"OSDStorage":{"BlockSize":805306368,"StartupBenchmark":"skip","FilesystemLimit":1342177280},"MonitorStorage":{"FilesystemLimit":134217728},"RBD":[{"Name":"data","PGNum":16}]}`,
			[]testcontainers.ContainerCustomizer{ceph.WithClusterConfig(cluster.WithMonitorCount(3)), ceph.WithOSDStorage(storage.WithFilesystemLimit(1280 << 20)), ceph.WithMonitorStorage(ceph.MonitorStorage{}.WithFilesystemLimit(128 << 20)), rbd.WithPools(ceph.PoolConfig{Name: "data", PGNum: 16})}, 17, 6432, 6688, 512},
		{`{"Version":1,"OSDs":{"Count":3},"OSDStorage":{"BlockSize":201326592,"StartupBenchmark":"skip","ObjectStore":"memstore"},"RBD":[{"Name":"data","PGNum":16}]}`,
			[]testcontainers.ContainerCustomizer{ceph.WithClusterConfig(cluster), ceph.WithOSDStorage(storage.WithBlockSize(192 << 20).WithObjectStore(ceph.OSDMemStore)), rbd.WithPools(ceph.PoolConfig{Name: "data", PGNum: 16})}, 17, 1984, 2240, 784},
	} {
		for _, release := range qualified.Sized() {
			sizing, _ := qualified.SizingOf(release)
			want := tc.memory
			if sizing.ManagerMiB != 0 {
				want = tc.squid
			}
			plan := input
			if tc.pg != 9 {
				plan.CumulativeWriteMiB = new(48)
			}
			compare := func(memory, disk int64) {
				t.Helper()
				images := sizingRelease(release)
				a := preflight.EstimateStartup(plan, budget, "", append([]testcontainers.ContainerCustomizer{images}, tc.opts...)...)
				b := preflight.EstimateStartup(plan, budget, "", images, sizingDocument(t, tc.doc))
				if !reflect.DeepEqual(a, b) || a.Unsupported != "" || a.MeasuredRelease != sizing.Measured || a.Plan.TotalPGs != tc.pg || a.Memory.DemandMiB != memory || a.Disk.DemandMiB != disk || a.Memory.MarginMiB == nil || *a.Memory.MarginMiB != 3000-memory {
					t.Fatalf("%+v vs %+v", a, b)
				}
			}
			compare(want, tc.disk)
			if tc.memory == 4800 {
				plan.Clusters = 2
				compare(2*want-64, 1280)
			}
		}
	}
}

func TestStartupComposition(t *testing.T) {
	for _, tc := range []struct {
		pkg, doc string
		pg       int
	}{
		{"ceph", `{"Version":1}`, 1}, {"cephfs", `{"Version":1}`, 17}, {"rgw", `{"Version":1}`, 33},
		{"rbd", `{"Version":1,"RBD":[]}`, 1},
	} {
		r := preflight.EstimateStartup(preflight.StartupPlan{Package: tc.pkg}, preflight.ResourceBudget{}, "", sizingImages(), sizingDocument(t, tc.doc))
		if r.Plan.TotalPGs != tc.pg || r.Unsupported == "" {
			t.Fatal(tc, r)
		}
	}
	input := preflight.StartupPlan{Package: "rbd", Architecture: "amd64", ShortWorkload: true}
	estimate := func(opts ...testcontainers.ContainerCustomizer) preflight.SizingReport {
		return preflight.EstimateStartup(input, preflight.ResourceBudget{}, "", append([]testcontainers.ContainerCustomizer{sizingImages()}, opts...)...)
	}
	for _, doc := range []string{`{"Version":1,"CephFS":[]}`, `{"Version":1,"RGW":[]}`} {
		if _, err := config.Decode([]byte(doc)); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatal(err)
		}
	}
	if r := estimate(cephfs.WithFilesystems(), rgw.WithGateways()); r.Plan.TotalPGs != 57 || r.Plan.ActiveMDS != 1 || r.Plan.Gateways != 1 {
		t.Fatal(r)
	}
	if r := estimate(rbd.WithPools(), rbd.WithPools(ceph.PoolConfig{Name: "data"})); r.Unsupported != "" || r.Plan.TotalPGs != 9 {
		t.Fatal(r)
	}
	cb := testcontainers.CustomizeRequestOption(func(*testcontainers.GenericContainerRequest) error { t.Fatal("called customizer"); return nil })
	bound, err := config.Decode([]byte(`{"Version":1,"Customizers":["private"]}`), config.Bindings{Customizers: map[string]testcontainers.ContainerCustomizer{"private": cb}})
	if err != nil {
		t.Fatal(err)
	}
	conflict := sizingDocument(t, `{"Version":1,"RBD":[{"Name":"private"}]}`)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := rbd.Run(ctx, "", sizingImages(), conflict, rbd.WithPools()); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatal(err)
	}
	for _, network := range []ceph.NetworkConfig{
		ceph.NetworkConfig{}.WithMessengerMode(ceph.MessengerV2Secure),
		ceph.NetworkConfig{}.WithMessengerPolicy(ceph.MessengerPolicy{Managers: []ceph.MessengerConnectionMode{ceph.MessengerSecure}}),
	} {
		if r := estimate(ceph.WithNetworkConfig(network)); !strings.Contains(r.Unsupported, "Messenger") || r.Memory.DemandMiB != 0 {
			t.Fatal(r)
		}
	}
	for _, opts := range [][]testcontainers.ContainerCustomizer{{cb}, {bound}, {conflict, rbd.WithPools()}, {ceph.WithHostNetwork()}, {ceph.WithConfigFile("private")}, {ceph.WithClusterConfig(ceph.ClusterConfig{}.WithPools(ceph.PoolConfig{Name: "private", Replicas: 1}))}} {
		if r := estimate(opts...); r.Unsupported == "" || strings.Contains(r.Unsupported, "private") || r.Memory.DemandMiB != 0 {
			t.Fatal(r)
		}
	}
	if r := preflight.EstimateStartup(input, preflight.ResourceBudget{}, "private"); r.Unsupported == "" || strings.Contains(r.Unsupported, "private") {
		t.Fatal(r)
	}
}

func TestStartupNamesTheFoundImages(t *testing.T) {
	input := preflight.StartupPlan{Package: "rbd", Architecture: "amd64", ShortWorkload: true}
	split := func(role, release string) string {
		return "ghcr.io/jsyoo5b/ceph-testcontainers-" + role + ":official-" + release
	}
	for name, tc := range map[string]struct {
		images ceph.ImageSet
		want   string
	}{
		"unmeasured release": {ceph.ImageSet{Essential: split("essential", "21.2.2"), Client: split("client", "21.2.2")}, "Ceph 21.2.2"},
		"mixed releases":     {ceph.ImageSet{Essential: split("essential", "20.2.6"), Client: split("client", "20.2.5")}, "split images of one release"},
		"another layout":     {ceph.ImageSet{All: "quay.io/ceph/ceph:v20.2.6"}, "split images of one release"},
	} {
		r := preflight.EstimateStartup(input, preflight.ResourceBudget{}, "", ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(tc.images)))
		if !strings.Contains(r.Unsupported, tc.want) || r.Memory.DemandMiB != 0 {
			t.Errorf("%s: %q", name, r.Unsupported)
		}
	}
}
