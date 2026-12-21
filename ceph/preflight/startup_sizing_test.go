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
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
)

func sizingImages() ceph.Option {
	const prefix = "ghcr.io/jsyoo5b/ceph-testcontainers-images:official-20.2.5-"
	return ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(ceph.ImageSet{
		Essential: prefix + "essential", Client: prefix + "client", RGW: prefix + "rgw", CephFS: prefix + "cephfs", RBDAux: prefix + "rbd-aux",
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
	budget := preflight.ResourceBudget{FreeMemory: new(int64(5000)), MemoryLimit: new(int64(3000))}
	storage := ceph.OSDStorage{}.WithBlockSize(768 << 20).WithStartupBenchmark(ceph.OSDBenchmarkSkip)
	cluster := ceph.ClusterConfig{}.WithOSDCount(3)
	for _, tc := range []struct {
		doc          string
		opts         []testcontainers.ContainerCustomizer
		pg           int
		memory, disk int64
	}{
		{`{"Version":1}`, nil, 9, 1440, 2688},
		{`{"Version":1,"OSDs":{"Count":3},"OSDStorage":{"InMemory":3221225472,"BlockSize":805306368,"StartupBenchmark":"skip"},"RBD":[{"Name":"data","PGNum":16}]}`,
			[]testcontainers.ContainerCustomizer{ceph.WithClusterConfig(cluster), ceph.WithOSDStorage(storage.WithInMemory(3072 << 20)), rbd.WithPools(ceph.PoolConfig{Name: "data", PGNum: 16})}, 17, 4800, 640},
		{`{"Version":1,"OSDs":{"Count":3},"Monitors":3,"Managers":{"Count":2},"OSDStorage":{"BlockSize":805306368,"StartupBenchmark":"skip"},"Pools":[{"Name":"extra"}],"CephFS":[{"StandbyMDS":1,"StandbyReplay":true}],"RGW":[{}]}`,
			[]testcontainers.ContainerCustomizer{ceph.WithClusterConfig(cluster.WithMonitorCount(3).WithManagerCount(2).WithPools(ceph.PoolConfig{Name: "extra"})), ceph.WithOSDStorage(storage), cephfs.WithFilesystems(cephfs.Config{StandbyMDS: 1, StandbyReplay: true}), rgw.WithGateways(rgw.Config{})}, 65, 3072, 3200},
	} {
		a := preflight.EstimateStartup(input, budget, "", append([]testcontainers.ContainerCustomizer{sizingImages()}, tc.opts...)...)
		b := preflight.EstimateStartup(input, budget, "", sizingImages(), sizingDocument(t, tc.doc))
		if !reflect.DeepEqual(a, b) || a.Unsupported != "" || a.Plan.TotalPGs != tc.pg || a.Memory.Demand != tc.memory || a.Disk.Demand != tc.disk || a.Memory.Margin == nil || *a.Memory.Margin != 3000-tc.memory {
			t.Fatalf("%+v vs %+v", a, b)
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
	for _, opts := range [][]testcontainers.ContainerCustomizer{{cb}, {bound}, {conflict, rbd.WithPools()}, {ceph.WithHostNetwork()}, {ceph.WithConfigFile("private")}, {ceph.WithClusterConfig(ceph.ClusterConfig{}.WithPools(ceph.PoolConfig{Name: "private", Replicas: 1}))}} {
		if r := estimate(opts...); r.Unsupported == "" || strings.Contains(r.Unsupported, "private") || r.Memory.Demand != 0 {
			t.Fatal(r)
		}
	}
	if r := preflight.EstimateStartup(input, preflight.ResourceBudget{}, "private"); r.Unsupported == "" || strings.Contains(r.Unsupported, "private") {
		t.Fatal(r)
	}
}
