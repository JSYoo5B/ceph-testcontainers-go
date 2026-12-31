package config

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
)

const stretchImage = "quay.io/ceph/ceph:v20.2.6"

// A canceled context separates an accepted combination from a refused one.
// Run validates the complete request before it checks cancellation.
func runStretch(t *testing.T, want error, opts ...testcontainers.ContainerCustomizer) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	c, err := ceph.Run(ctx, stretchImage, opts...)
	if c != nil || !errors.Is(err, want) {
		t.Fatalf("want %v and nil cluster, got %v, %v", want, err, c)
	}
	if errors.Is(want, ceph.ErrInvalidRequest) && !strings.Contains(err.Error(), "stretch mode") {
		t.Fatalf("refused for another reason: %v", err)
	}
}

func decodeStretch(t *testing.T, doc string) testcontainers.ContainerCustomizer {
	t.Helper()
	opt, err := Decode([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	return opt
}

func stretchZones() ceph.ZoneConfig {
	return ceph.ZoneConfig{}.WithZones("east", "west", "witness").WithQuorumZone("witness").
		WithHelperImage("ghcr.io/jsyoo5b/ceph-testcontainers-netem:v1").
		WithMonitorZones(ceph.DaemonZone{Name: "a", Zone: "east"}, ceph.DaemonZone{Name: "b", Zone: "west"}, ceph.DaemonZone{Name: "c", Zone: "witness"})
}

func TestStretchExample(t *testing.T) {
	cluster := ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(2).WithInitialOSDs(
		ceph.OSDConfig{Host: "east-1", Zone: "east"}, ceph.OSDConfig{Host: "east-2", Zone: "east"},
		ceph.OSDConfig{Host: "west-1", Zone: "west"}, ceph.OSDConfig{Host: "west-2", Zone: "west"}).
		WithPools(ceph.PoolConfig{Name: "objects", Application: "rados"})
	for _, suffix := range []string{"json", "yaml"} {
		b := readFile(t, "examples/stretch.fixture."+suffix)
		d, _, err := parse(b)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(d.zones(), stretchZones().WithStretchMode("c")) || !reflect.DeepEqual(d.cluster(), cluster) {
			t.Errorf("%s differs from the Go options: %+v %+v", suffix, d.zones(), d.cluster())
		}
		runStretch(t, context.Canceled, decodeStretch(t, string(b)))
	}
	d, _, err := parse(example(t, "regions.fixture"))
	if err != nil || d.stretchMode != nil {
		t.Fatalf("three zones selected stretch mode: %v", err)
	}
}

func TestStretchComposition(t *testing.T) {
	const layout = `"MonitorCount":3,"InitialOSDs":[{"Zone":"east"},{"Zone":"east"},{"Zone":"west"},{"Zone":"west"}]`
	doc := decodeStretch(t, `{"cephtestcontainers":"v1","Cluster":{`+layout+`,"ZoneConfig":{"StretchMode":"c"}}}`)
	zones := ceph.WithZoneConfig(stretchZones())
	stretch := ceph.WithZoneConfig(ceph.ZoneConfig{}.WithStretchMode("c"))
	defaults := ceph.WithClusterConfig(ceph.ClusterConfig{}.WithPoolDefaults(3, 2))
	pool := ceph.WithClusterConfig(ceph.ClusterConfig{}.WithPools(ceph.PoolConfig{Name: "data", Replicas: 3}))

	runStretch(t, context.Canceled, doc, zones)
	runStretch(t, context.Canceled, zones, doc)
	for _, extra := range []ceph.Option{stretch, defaults, pool} {
		runStretch(t, ceph.ErrInvalidRequest, doc, zones, extra)
		runStretch(t, ceph.ErrInvalidRequest, extra, zones, doc)
	}
	// The same policies are valid for the same zones without the choice.
	ordinary := decodeStretch(t, `{"cephtestcontainers":"v1","Cluster":{`+layout+`}}`)
	runStretch(t, context.Canceled, ordinary, zones, defaults)
	runStretch(t, context.Canceled, ordinary, zones, pool)
	runStretch(t, context.Canceled, ordinary, zones, stretch)
}

// Decode accepts these documents because each has a valid shape. Only Run
// sees the composed settings.
func TestStretchStartupRefusals(t *testing.T) {
	valid := string(readFile(t, "examples/stretch.fixture.yaml"))
	const mode = `StretchMode: "c"`
	for name, change := range map[string][2]string{
		"empty name":        {mode, `StretchMode: ""`},
		"tiebreaker's zone": {mode, `StretchMode: "witness"`},
		"later MON":         {mode, `StretchMode: "d"`},
		"data site MON":     {mode, `StretchMode: "a"`},
		"witness OSD":       {`  Pools:`, "    - {\"Host\": \"witness-1\", \"Zone\": \"witness\"}\n  Pools:"},
		"one host in west":  {`"west-2"`, `"west-1"`},
		"pool size":         {`"Name": "objects"`, `"Name": "objects", "Replicas": 3`},
		"pool domain":       {`"Name": "objects"`, `"Name": "objects", "FailureDomain": "zone"`},
		"pool defaults":     {`  Pools:`, "  PoolDefaults: {\"Replicas\": 3, \"MinSize\": 2}\n  Pools:"},
	} {
		t.Run(name, func(t *testing.T) {
			if strings.Count(valid, change[0]) != 1 {
				t.Fatalf("example no longer has one %q", change[0])
			}
			runStretch(t, ceph.ErrInvalidRequest, decodeStretch(t, strings.Replace(valid, change[0], change[1], 1)))
		})
	}
}

func TestStretchShapeRefusals(t *testing.T) {
	for _, tc := range []struct{ json, yaml, want string }{
		{`"StretchMode":null`, `StretchMode: null`, ""},
		{`"StretchMode":true`, `StretchMode: true`, "$.Cluster.ZoneConfig.StretchMode"},
		{`"StretchMode":1`, `StretchMode: 1`, "$.Cluster.ZoneConfig.StretchMode"},
		{`"StretchMode":["c"]`, `StretchMode: [c]`, "$.Cluster.ZoneConfig.StretchMode"},
		{`"StretchMode":"c","StretchMode":"c"`, `StretchMode: c, StretchMode: c`, "duplicate field"},
		{`"stretchMode":"c"`, `stretchMode: c`, "unknown field"},
	} {
		for _, input := range []string{
			`{"cephtestcontainers":"v1","Cluster":{"ZoneConfig":{` + tc.json + `}}}`,
			"cephtestcontainers: v1\nCluster:\n  ZoneConfig: {" + tc.yaml + "}",
		} {
			if opt, err := Decode([]byte(input)); opt != nil || !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("%s: want %q, got %v", input, tc.want, err)
			}
		}
	}
	for _, input := range []string{
		`{"Version":1,"Zones":{"StretchMode":"c"}}`, "Version: 1\nZones: {StretchMode: c}",
		`{"Version":1,"StretchMode":"c"}`, "Version: 1\nStretchMode: c",
	} {
		if opt, err := Decode([]byte(input)); opt != nil || !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "unknown field") {
			t.Errorf("legacy %s: %v", input, err)
		}
	}
}
