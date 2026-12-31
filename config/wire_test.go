package config

import (
	"fmt"
	"reflect"
	"testing"
)

// Independent expectations for the roots walked by check. Use primitive
// kinds even for named enums, and never embed production configuration types.
type v1Pool struct {
	Name                                               string
	PGNum, Replicas, MinSize                           int
	Application, FailureDomain, CRUSHRoot, DeviceClass string
	ErasureCode                                        *struct {
		K, M            int
		AllowOverwrites bool
	}
	NoHashPSPool bool
}

type v1Cluster struct {
	Version int
	Images  struct {
		Set         *struct{ Essential, Client, CephFS, RBDAux, RGW, MGR, All string }
		CephFS, RGW *string
	}
	StartupTimeout   *string
	ManagerPorts     []int
	ConfigFiles      []struct{ Text, Ref *string }
	Customizers      []string
	ClockHelperImage *string
	Monitors         *int
	Managers         *struct {
		Count *int
		None  *bool
	}
	OSDs *struct {
		Count  *int
		None   *bool
		Layout []struct{ Host, Rack, Zone, Root, DeviceClass string }
	}
	DefaultCRUSHRoot *string
	PoolDefaults     *struct{ Replicas, MinSize int }
	Pools, RBD       []v1Pool
	OSDStorage       struct {
		BlockSize, InMemory, FilesystemLimit *int64
		Volume                               *bool
		ObjectStore, StartupBenchmark        *string
	}
	MonitorStorage struct {
		Volume          *bool
		FilesystemLimit *int64
	}
	Network struct {
		HostNetwork, SeparateClusterNetwork       *bool
		HostAddress, AddressFamily, MessengerMode *string
		MessengerPolicy                           *struct{ Monitors, Managers, OSDs []string }
	}
	Zones struct {
		HelperImage, QuorumZone           *string
		Names                             []string
		Monitors, Managers, MDS, Gateways []struct{ Name, Zone string }
	}
	ClockMonitors []string
	Auth          *struct {
		KeyType, ServiceCipher, PreferredCipher string
		AllowedCiphers                          []string
		MonTicketTTL, ServiceTicketTTL          *string
	}
	CephFS []struct {
		Name                        string
		MetadataPool, DataPool      v1Pool
		AdditionalDataPools         []v1Pool
		ActiveMDS, StandbyMDS       int
		NoInitialMDS, StandbyReplay bool
	}
	RGW []struct {
		Name, Realm, Zonegroup, Zone, Region string
		TLS                                  *string
		SkipUserCreation                     bool
	}
}

// The envelope's zone settings. StretchMode has no legacy counterpart.
type v1ZoneConfig struct {
	HelperImage, QuorumZone, StretchMode               *string
	Zones                                              []string
	MonitorZones, ManagerZones, MDSZones, GatewayZones []struct{ Name, Zone string }
}

type v1Site struct{ Name, Zonegroup, Cluster string }

type v1Realm struct {
	Version                      int
	Realm, SetupImage, Zonegroup string
	Timing                       struct {
		IncrementalSync bool
		SyncLeasePeriod *string
	}
	Pair                            *struct{ Source, Destination, SourceZone, DestinationZone string }
	Zones                           []v1Site
	MetadataMaster, MasterZonegroup *string
	Zonegroups                      []struct {
		Name, MasterZone string
		Zones            []v1Site
	}
}

type v1RBDMirror struct {
	Version, DaemonCount                                                                                       int
	Source, Destination, Pool, SourceNamespace, DestinationNamespace, SourceSite, DestinationSite, Mode, Scope string
	NoInitialDaemons                                                                                           bool
	Timing                                                                                                     struct{ JournalPolling bool }
}
type v1CephFSMirror struct {
	Version, DaemonCount                                                          int
	Source, Destination, SourceFilesystem, DestinationFilesystem, DestinationSite string
	NoInitialDaemons                                                              bool
	Directories                                                                   []string
	OriginalProcessClientFactory                                                  *string
}

func TestVersionOneMembers(t *testing.T) {
	if err := compareWire("RBD mirror", reflect.TypeFor[rbdDocument](), reflect.TypeFor[v1RBDMirror]()); err != nil {
		t.Error(err)
	}
	if err := compareWire("CephFS mirror", reflect.TypeFor[fsDocument](), reflect.TypeFor[v1CephFSMirror]()); err != nil {
		t.Error(err)
	}
	if err := compareWire("cluster", reflect.TypeFor[document](), reflect.TypeFor[v1Cluster]()); err != nil {
		t.Error(err)
	}
	zones, _ := reflect.TypeFor[clusterSettings]().FieldByName("ZoneConfig")
	if err := compareWire("ZoneConfig", zones.Type, reflect.TypeFor[v1ZoneConfig]()); err != nil {
		t.Error(err)
	}
	if err := compareWire("realm", reflect.TypeFor[realm](), reflect.TypeFor[v1Realm]()); err != nil {
		t.Error(err)
	}
}

func compareWire(path string, got, want reflect.Type) error {
	if got.Kind() != want.Kind() {
		return fmt.Errorf("%s: got %s, want %s", path, got.Kind(), want.Kind())
	}
	switch want.Kind() {
	case reflect.Pointer, reflect.Slice:
		return compareWire(path, got.Elem(), want.Elem())
	case reflect.Struct:
		for i := 0; i < got.NumField(); i++ {
			f := got.Field(i)
			expected, ok := want.FieldByName(f.Name)
			if !ok || !f.IsExported() || f.Anonymous || f.Tag.Get("json") != "" {
				return fmt.Errorf("%s.%s: unexpected, embedded, private or tagged field", path, f.Name)
			}
			if err := compareWire(path+"."+f.Name, f.Type, expected.Type); err != nil {
				return err
			}
		}
		if got.NumField() != want.NumField() {
			return fmt.Errorf("%s: got %d fields, want %d", path, got.NumField(), want.NumField())
		}
	}
	return nil
}

func TestWireDrift(t *testing.T) {
	for _, changed := range []reflect.Type{
		reflect.TypeFor[struct{ Name, Zonegroup, Cluster, Extra string }](),
		reflect.TypeFor[struct{ Name, Zonegroup, Handle string }](),
		reflect.TypeFor[struct {
			Name, Zonegroup string
			Cluster         int
		}](),
	} {
		if compareWire("realm.Zones", changed, reflect.TypeFor[v1Site]()) == nil {
			t.Errorf("accepted changed site %v", changed)
		}
	}
}
