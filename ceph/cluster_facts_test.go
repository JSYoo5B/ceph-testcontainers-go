package ceph

import (
	"errors"
	"reflect"
	"testing"

	"github.com/testcontainers/testcontainers-go"
)

func factsFixture() *Container {
	return &Container{
		nets: networkState{public: &testcontainers.DockerNetwork{Name: "public-net"},
			cluster: &testcontainers.DockerNetwork{Name: "cluster-net"}},
		bootstrap: bootstrapRecord{cephVersion: "20.2.4"},
		settings: options{
			addressFamily:  AddressDualStack,
			essentialImage: "essential:1",
			cephfsOverride: "mds:1",
			rgwOverride:    "rgw:1",
			messengerMode:  MessengerV2Only,
		},
	}
}

// factsFixtureWant is the snapshot of factsFixture.
var factsFixtureWant = ClusterFacts{
	AddressFamily: AddressDualStack,
	Images:        ImageSet{Essential: "essential:1", Client: "essential:1", CephFS: "mds:1", RBDAux: "essential:1", RGW: "rgw:1", MGR: "essential:1"},
	MessengerMode: MessengerV2Only, NetworkName: "public-net", ClusterNetworkName: "cluster-net",
	HasSeparateClusterNetwork: true, CephVersion: "20.2.4",
}

func TestClusterFactsMatchRecordedSettings(t *testing.T) {
	c := factsFixture()
	f, err := FactsOf(c)
	if err != nil {
		t.Fatal(err)
	}
	if f != factsFixtureWant {
		t.Fatalf("snapshot %+v differs from the recorded settings %+v", f, factsFixtureWant)
	}
	if f != c.staticFacts() {
		t.Fatal("FactsOf and the in-package read differ")
	}
	if f.NetworkName != "public-net" || f.ClusterNetworkName != "cluster-net" || !f.HasSeparateClusterNetwork || f.CephVersion != "20.2.4" {
		t.Fatalf("fixture values not captured: %+v", f)
	}
}

func TestClusterFactsNilClusterReturnsErrorAndZeroValue(t *testing.T) {
	f, err := FactsOf(nil)
	if err == nil || !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("nil cluster error = %v, want an invalid request", err)
	}
	if f != (ClusterFacts{}) {
		t.Fatalf("nil cluster returned a non-zero snapshot: %+v", f)
	}
}

// TestClusterFactsDoNotDependOnTheClosedFlag checks that a cluster that is
// closed before teardown completed reports the recorded facts, and that the
// snapshot carries no cleanup claim.
func TestClusterFactsDoNotDependOnTheClosedFlag(t *testing.T) {
	c := factsFixture()
	c.closed = true
	if got, err := FactsOf(c); err != nil || got != factsFixtureWant {
		t.Fatalf("closed cluster: %+v, %v; want %+v", got, err, factsFixtureWant)
	}
	typ := reflect.TypeOf(ClusterFacts{})
	for i := 0; i < typ.NumField(); i++ {
		switch typ.Field(i).Name {
		case "Closed", "Terminated", "Cleaned", "Removed":
			t.Fatalf("snapshot field %s implies cleanup state", typ.Field(i).Name)
		}
	}
}

// TestContainerHasNoStaticFactAccessors fails when an exported method of
// *Container returns again a fact that ClusterFacts carries: the
// facts are read only through FactsOf.
func TestContainerHasNoStaticFactAccessors(t *testing.T) {
	typ := reflect.TypeOf(&Container{})
	for _, name := range []string{
		"AddressFamily", "CephVersion", "ClusterNetworkName", "EssentialImage", "HasSeparateClusterNetwork",
		"Images", "MessengerMode", "NetworkName", "PublicAddress", "UsesHostNetwork",
	} {
		if _, ok := typ.MethodByName(name); ok {
			t.Errorf("%s has the static fact accessor %s; read it through FactsOf", typ, name)
		}
	}
}

// TestStaticFactsEqualsFactsOfForAStartingCluster pins that the in-package read
// used during startup sees what FactsOf returns for a cluster whose networks
// and version are not recorded yet.
func TestStaticFactsEqualsFactsOfForAStartingCluster(t *testing.T) {
	c := &Container{}
	facts, err := FactsOf(c)
	if err != nil {
		t.Fatal(err)
	}
	if facts != c.staticFacts() {
		t.Fatalf("FactsOf %+v differs from the in-package read %+v", facts, c.staticFacts())
	}
}

func TestClusterFactsAreIndependentCopies(t *testing.T) {
	c := factsFixture()
	first, _ := FactsOf(c)
	second, _ := FactsOf(c)

	first.Images.Essential, first.NetworkName, first.CephVersion = "changed", "changed", "changed"
	first.Images.RGW = "changed"
	first.UsesHostNetwork = true
	if second.Images.Essential != "essential:1" || second.NetworkName != "public-net" || second.Images.RGW != "rgw:1" || second.UsesHostNetwork {
		t.Fatalf("snapshots share state: %+v", second)
	}
	if c.settings.essentialImage != "essential:1" || c.nets.public.Name != "public-net" || c.bootstrap.cephVersion != "20.2.4" || c.settings.hostNetwork {
		t.Fatal("mutating a snapshot changed the cluster")
	}

	// Aggregate image selections are held by pointer in the settings; the
	// snapshot must not alias that ImageSet.
	c = factsFixture()
	c.settings.imageSet = &ImageSet{Essential: "e", Client: "c", CephFS: "f", RBDAux: "r", RGW: "g", All: "a"}
	snap, _ := FactsOf(c)
	snap.Images.Essential = "changed"
	if c.settings.imageSet.Essential != "e" {
		t.Fatal("snapshot aliases the cluster image set")
	}

	// Later cluster changes do not update an obtained snapshot.
	c.bootstrap.cephVersion = "21.0.0"
	if snap.CephVersion != "20.2.4" {
		t.Fatalf("snapshot followed the cluster: %q", snap.CephVersion)
	}
}

// TestClusterFactsHoldNoControlPath fails when a snapshot field could reach
// the cluster or share mutable data: any pointer, interface, func, channel,
// slice, map, or unsafe pointer, at any depth. A future slice or map must be
// cloned and this guard updated together with the clone.
func TestClusterFactsHoldNoControlPath(t *testing.T) {
	var walk func(path string, typ reflect.Type)
	walk = func(path string, typ reflect.Type) {
		switch typ.Kind() {
		case reflect.Pointer, reflect.Interface, reflect.Func, reflect.Chan, reflect.UnsafePointer, reflect.Slice, reflect.Map:
			t.Errorf("%s has reference kind %s", path, typ.Kind())
		case reflect.Struct:
			for i := 0; i < typ.NumField(); i++ {
				f := typ.Field(i)
				if !f.IsExported() {
					t.Errorf("%s.%s is unexported", path, f.Name)
				}
				walk(path+"."+f.Name, f.Type)
			}
		case reflect.Array:
			walk(path+"[]", typ.Elem())
		}
	}
	walk("ClusterFacts", reflect.TypeOf(ClusterFacts{}))
	if reflect.TypeOf(ClusterFacts{}).Implements(reflect.TypeOf((*interface{ Terminate() })(nil)).Elem()) {
		t.Fatal("snapshot has cluster-control methods")
	}
	if reflect.TypeOf(ClusterFacts{}).NumMethod() != 0 || reflect.TypeOf(&ClusterFacts{}).NumMethod() != 0 {
		t.Fatal("snapshot has methods")
	}
}
