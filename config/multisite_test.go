package config

import (
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestRealmDocuments(t *testing.T) {
	a, b := new(ceph.Container), new(ceph.Container)
	bindings := map[string]*ceph.Container{"america": a, "europe": b, "alias": a}
	if _, err := DecodeMultisite(example(t, "realm"), MultisiteBindings{Clusters: bindings}); err != nil {
		t.Fatal(err)
	}
	if _, err := DecodeMultisite([]byte(`{"cephtestcontainers":"v1","RGWMultisite":{"TopologyConfig":{"Zonegroups":[{"Zones":[{"Cluster":"america"},{"Cluster":"alias"}]}]}}}`), MultisiteBindings{Clusters: bindings}); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "$.RGWMultisite.TopologyConfig.Zonegroups[0].Zones[1].Cluster") {
		t.Fatalf("duplicate cluster: %v", err)
	}
	for _, s := range []string{
		`"Pair":{"Source":"america","Destination":"europe","SourceZone":"a","DestinationZone":"b"}`,
		`"Zonegroup":"g","MetadataMaster":"b","Timing":{"IncrementalSync":true,"SyncLeasePeriod":"45s"},"Zones":[{"Name":"a","Cluster":"america"},{"Name":"b","Cluster":"europe"}]`,
	} {
		if _, err := DecodeMultisite([]byte(`{"Version":1,`+s+`}`), MultisiteBindings{Clusters: bindings}); err != nil {
			t.Fatal(err)
		}
	}
	for _, s := range []string{
		`"Pair":{"Source":"america","Destination":"alias"}`,
		`"Pair":{"Source":"america","Destination":"missing"}`,
		`"Pair":{},"Zones":[]`,
		`"Zones":[{"Name":"a","Cluster":"america"}]`,
		`"Zones":[],"Zonegroups":[]`,
		`"Zonegroups":[{"Name":"g","Zones":[{"Cluster":"america","Cluster":"europe"}]}]`,
		`"Zones":[{"Name":"a","Cluster":"america"},{"Name":"b","Cluster":"europe"}],"Timing":{"SyncLeasePeriod":"bad"}`,
	} {
		if _, err := DecodeMultisite([]byte(`{"Version":1,`+s+`}`), MultisiteBindings{Clusters: bindings}); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s: expected classified refusal, got %v", s, err)
		}
	}
	for _, input := range []string{`{"Version":2,"Future":true}`, `{"Future":[{}],"Version":2}`} {
		if _, err := DecodeMultisite([]byte(input), MultisiteBindings{Clusters: bindings}); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "$.Version") {
			t.Errorf("%s: %v", input, err)
		}
	}
	if _, err := Decode(example(t, "regions")); err != nil {
		t.Fatal(err)
	}
}
