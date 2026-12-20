package topology

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestRealmDocuments(t *testing.T) {
	a, b := new(ceph.Container), new(ceph.Container)
	bindings := map[string]*ceph.Container{"america": a, "europe": b, "alias": a}
	if _, err := DecodeMultisite(example(t, "realm"), bindings); err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{
		`"Pair":{"Source":"america","Destination":"europe","SourceZone":"a","DestinationZone":"b"}`,
		`"Zonegroup":"g","MetadataMaster":"b","Timing":{"IncrementalSync":true,"SyncLeasePeriod":"45s"},"Zones":[{"Name":"a","Cluster":"america"},{"Name":"b","Cluster":"europe"}]`,
	} {
		if _, err := DecodeMultisite([]byte(`{"Version":1,`+s+`}`), bindings); err != nil {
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
		if _, err := DecodeMultisite([]byte(`{"Version":1,`+s+`}`), bindings); err == nil {
			t.Fatal(s)
		}
	}
	if _, err := Decode(example(t, "regions")); err != nil {
		t.Fatal(err)
	}
}
