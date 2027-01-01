package multisite

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/placement"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestRGWSyncPipeCapturesDistinctBucketInstancesAndTagPriority(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	cli.additionalBuckets = map[string]string{"input": "input-instance", "output": "output-instance"}
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "translate", Status: SyncEnabled})
	if err != nil {
		t.Fatal(err)
	}
	config := SyncPipeConfig{ID: "filtered", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}, SourceBucket: &SyncBucketSelector{Name: "input"}, DestinationBucket: &SyncBucketSelector{Name: "output"}, Tags: []SyncObjectTag{{Key: "color", Value: "red"}, {Key: "color", Value: "blue"}}, Prefix: "published/", Priority: 7}
	if err := g.CreatePipe(t.Context(), config); err != nil {
		t.Fatal(err)
	}
	pipe := syncNativePipe(g.state.group, "filtered")
	if pipe["source"].(map[string]any)["bucket"] != "input:input-instance" || pipe["dest"].(map[string]any)["bucket"] != "output:output-instance" {
		t.Fatal("selector did not capture native bucket instance IDs")
	}
	filter := pipe["params"].(map[string]any)["source"].(map[string]any)["filter"].(map[string]any)
	if !reflect.DeepEqual(filter["tags"], []any{map[string]any{"key": "color", "value": "blue"}, map[string]any{"key": "color", "value": "red"}}) {
		t.Fatal("same-key OR tags were lost or reordered incorrectly")
	}
	config.Tags[0].Value = "mutated"
	if err := g.SetPipePrefix(t.Context(), "filtered", "reports/"); err != nil {
		t.Fatal(err)
	}
	if err := g.RemovePipe(t.Context(), "filtered"); err != nil {
		t.Fatal(err)
	}
}

func TestRGWSyncTagsRespectNativeRepresentability(t *testing.T) {
	for _, tags := range [][]SyncObjectTag{{{Key: "key", Value: "comma,value"}}, {{Key: "comma,key", Value: "v"}}, {{Key: "equals=key", Value: "v"}}, {{Key: "", Value: "v"}}, {{Key: "key", Value: "v"}, {Key: "key", Value: "v"}}, {{Key: "key", Value: strings.Repeat("x", 257)}}} {
		if _, err := normalizeSyncTags(tags); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("invalid or ambiguously encoded tags returned %v", err)
		}
	}
	if got, err := normalizeSyncTags([]SyncObjectTag{{Key: "empty", Value: ""}, {Key: "equal", Value: "a=b"}}); err != nil || len(got) != 2 {
		t.Fatal("representable native tag values were rejected")
	}
}

func TestRGWSyncTenantBucketScopeUsesCanonicalNativeKey(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	cli.bucketTenant = "tenant-a"
	cli.additionalBuckets = map[string]string{"tenant-b/output": "output-instance"}
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{Bucket: "bucket", Tenant: "tenant-a"}, SyncGroupConfig{ID: "tenant-selector", Status: SyncEnabled})
	if err != nil {
		t.Fatal(err)
	}
	config := SyncPipeConfig{ID: "tenant-pipe", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}, SourceBucket: &SyncBucketSelector{Name: "bucket", Tenant: "tenant-a"}, DestinationBucket: &SyncBucketSelector{Name: "output", Tenant: "tenant-b"}}
	if err := g.CreatePipe(t.Context(), config); err != nil {
		t.Fatal(err)
	}
	pipe := syncNativePipe(g.state.group, config.ID)
	if pipe["source"].(map[string]any)["bucket"] != "tenant-a/bucket:bucket-original" || pipe["dest"].(map[string]any)["bucket"] != "tenant-b/output:output-instance" {
		t.Fatal("tenant bucket selector lost its exact native namespace/instance")
	}
	if err := g.RemovePipe(t.Context(), config.ID); err != nil {
		t.Fatal(err)
	}
	if err := g.Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, args := range cli.calls {
		if syncTestFlag(args, "--tenant") != "" {
			t.Fatal("bucket operation used global --tenant without a native user ID")
		}
	}
}

func TestRGWSyncPipeRefusesUnconfirmedPrincipalsAndClassMappings(t *testing.T) {
	for _, config := range []SyncPipeConfig{
		{DestinationOwner: &rgw.User{}},
		{User: &rgw.User{}},
		{DestinationStorageClass: "STANDARD_IA"},
		{DestinationPlacements: map[string]*placement.Placement{"destination": {}}},
		{SourceBucket: &SyncBucketSelector{Name: "*"}},
	} {
		f, cli, _, _ := newRGWSyncTestFixture()
		g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "guard", Status: SyncEnabled})
		if err != nil {
			t.Fatal(err)
		}
		config.ID = "unsafe"
		config.SourceZones = []string{"source"}
		config.DestinationZones = []string{"destination"}
		if err := g.CreatePipe(t.Context(), config); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("unconfirmed identity or destination mapping %+v returned %v", config, err)
		}
		for _, args := range cli.calls {
			if syncTestCommand(args, "pipe", "create") {
				t.Fatal("invalid pipe reached native mutation")
			}
		}
	}
}

func TestRGWSyncPrincipalRequiresExactSourceDestinationTenants(t *testing.T) {
	scope := SyncPolicyScope{Bucket: "input", Tenant: "tenant-a"}
	config := SyncPipeConfig{SourceBucket: &SyncBucketSelector{Name: "input", Tenant: "tenant-a"}, DestinationBucket: &SyncBucketSelector{Name: "output", Tenant: "tenant-a"}}
	if err := checkSyncPrincipalTenants(scope, config, "tenant-a"); err != nil {
		t.Fatal(err)
	}
	if err := checkSyncPrincipalTenants(scope, config, ""); err == nil {
		t.Fatal("legacy principal accepted for a tenant bucket")
	}
	config.DestinationBucket.Tenant = "tenant-b"
	if err := checkSyncPrincipalTenants(scope, config, "tenant-a"); err == nil {
		t.Fatal("cross-tenant owner/user-mode translation accepted without proof")
	}
	if err := checkSyncPrincipalTenants(SyncPolicyScope{}, SyncPipeConfig{}, ""); err == nil {
		t.Fatal("unbounded global wildcard source accepted for a principal")
	}
	if err := checkSyncPrincipalTenants(SyncPolicyScope{Bucket: "input"}, SyncPipeConfig{}, ""); err != nil {
		t.Fatal("legacy current-bucket principal rejected")
	}
}

// A Ceph 19 gateway is denied source fetches for an account principal with
// EPERM, and no tool reveals that, so the release of every zone's gateway
// decides, whatever its cluster runs; the refusal names the zone.
func TestRGWAccountPipeRefusalNamesTheSquidZone(t *testing.T) {
	f, _, source, destination := newRGWSyncTestFixture()
	source.release, destination.release = "20.2.4", "19.2.5"
	testhelper.TestSetCephVersion(f.realm.config.Destination, "20.2.4")
	var refusal *ceph.OperationError
	if err := f.checkAccountPipe(t.Context()); !errors.As(err, &refusal) || !errors.Is(err, ceph.ErrUnsupported) ||
		refusal.Target != "zone destination" || refusal.Version != "19.2.5" || !strings.Contains(err.Error(), "needs Ceph 20 or later") || !strings.Contains(err.Error(), "EPERM") {
		t.Fatalf("a Squid destination gateway returned %v", err)
	}
	f, _, source, destination = newRGWSyncTestFixture()
	source.release, destination.release = "20.2.4", "20.2.4"
	testhelper.TestSetCephVersion(f.realm.config.Destination, "19.2.5")
	if err := f.checkAccountPipe(t.Context()); err != nil {
		t.Fatalf("Tentacle gateways returned %v", err)
	}
}

// A placement whose native realm, zonegroup and zone IDs match the destination
// zone is still refused when another cluster owns it: a period can be imported
// into another storage cluster, so only ownership proves where its pools live.
func TestRGWSyncPipeRefusesForeignPlacementWithMatchingNativeIDs(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	cli.additionalBuckets = map[string]string{"output": "output-instance"}
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{Bucket: "bucket"}, SyncGroupConfig{ID: "class", Status: SyncEnabled})
	if err != nil {
		t.Fatal(err)
	}
	var zoneID string
	for _, zone := range f.zoneStates() {
		if zone.Name == "destination" {
			zoneID = zone.ID
		}
	}
	foreign := &placement.Placement{Name: "tiered", RealmID: g.realmID, ZonegroupID: g.groupID, ZoneID: zoneID}
	config := SyncPipeConfig{ID: "class", SourceZones: []string{"source"}, DestinationZones: []string{"destination"},
		SourceBucket: &SyncBucketSelector{Name: "bucket"}, DestinationBucket: &SyncBucketSelector{Name: "output"},
		DestinationStorageClass: "COLD", DestinationPlacements: map[string]*placement.Placement{"destination": foreign}}
	err = g.CreatePipe(t.Context(), config)
	if !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "not owned by the destination zone's cluster") {
		t.Fatalf("foreign placement with matching native IDs returned %v", err)
	}
	for _, args := range cli.calls {
		if syncTestCommand(args, "pipe", "create") {
			t.Fatal("a foreign placement reached native pipe creation")
		}
	}
}

func TestRGWBucketSystemPipeRequiresExactNativeUser(t *testing.T) {
	for _, tc := range []struct {
		version string
		user    any
	}{
		{"17.2.8", "legacy-owner"}, {"18.2.8", "legacy-owner"}, {"19.2.3", ""}, {"20.2.5", nil},
	} {
		t.Run(tc.version, func(t *testing.T) {
			f, cli, source, _ := newRGWSyncTestFixture()
			// Only the client writes the pipe.
			cli.release, source.release = tc.version, "21.2.2"
			testhelper.TestSetCephVersion(f.realm.config.Source, "21.2.2")
			g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{Bucket: "bucket"}, SyncGroupConfig{ID: "selected", Status: SyncEnabled})
			if err != nil {
				t.Fatal(err)
			}
			_, pipe, err := g.pipeConfig(t.Context(), f.zoneStates()[0], SyncPipeConfig{ID: "p"}, []string{"source-id"}, []string{"dest-id"})
			if err != nil {
				t.Fatal(err)
			}
			params := nativeDoc(pipe).object("params")
			if user, present := params["user"]; user != tc.user || present != (tc.user != nil) || params["mode"] != "system" {
				t.Fatal("wrong system pipe user representation")
			}
			before := g.state.group
			after := syncJSONClone(before)
			actual := syncJSONClone(pipe)
			after["pipes"] = []any{actual}
			for _, user := range []any{nil, "", "foreign"} {
				if user == tc.user {
					continue
				}
				got := nativeDoc(actual).object("params")
				if user == nil {
					delete(got, "user")
				} else {
					got["user"] = user
				}
				if syncPipeAdded(before, after, "p", pipe) {
					t.Fatal("accepted a different system pipe user")
				}
			}
		})
	}
}

func TestOwnerTranslationRequiresACLReplacementAtEachDestination(t *testing.T) {
	f, _, source, destination := newRGWSyncTestFixture()
	g := &SyncGroup{owner: f, scope: SyncPolicyScope{Zonegroup: "group"}}
	source.release, destination.release = "17.2.8", "19.2.7"
	testhelper.TestSetCephVersion(f.realm.config.Source, "19.2.7")
	testhelper.TestSetCephVersion(f.realm.config.Destination, "17.2.8")
	if err := g.checkOwnerDestinations(t.Context(), []string{"destination"}); err != nil {
		t.Fatal(err)
	}
	for _, names := range [][]string{{"*"}, {"destination", "source"}, {"source"}} {
		err := g.checkOwnerDestinations(t.Context(), names)
		var refusal *ceph.OperationError
		if !errors.Is(err, ceph.ErrUnsupported) || !errors.As(err, &refusal) || refusal.Target != "zone source" || refusal.Version != "17.2.8" {
			t.Fatalf("destinations %v: %v", names, err)
		}
	}
}

func TestSyncPrincipalKeepsTheCauseOfAFailedRead(t *testing.T) {
	native := servicehook.NativeFailure("radosgw-admin", 2, nil, []byte("could not fetch user info: (2) No such file or directory"))
	ended, cancel := context.WithCancel(t.Context())
	cancel()
	for _, tc := range []struct {
		ctx   context.Context
		cause error
		want  []error
	}{
		{t.Context(), native, []error{ceph.ErrNativeFailure}},
		{t.Context(), ceph.ErrEnvironmentUnavailable, []error{ceph.ErrEnvironmentUnavailable}},
		{ended, native, []error{ceph.ErrNativeFailure, context.Canceled}},
	} {
		err := principalReadError(tc.ctx, tc.cause)
		for _, want := range tc.want {
			if !errors.Is(err, want) {
				t.Errorf("%v does not match %v", err, want)
			}
		}
		if errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("a failed read is an invalid request: %v", err)
		}
	}
	// Only a user that no attached gateway created is an invalid request.
	f, _, _, _ := newRGWSyncTestFixture()
	g := ownedSyncGroup(t, f)
	if _, err := g.ownedPrincipal(t.Context(), &rgw.User{}); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("a user of no gateway: %v", err)
	}
}

// Quincy's radosgw-admin aborts when a pipe command omits a side's zones
// (before 17.2.8) or its bucket while the pipe has none (before 17.2.4).
func TestSyncPipeCommandsNameEverySelection(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	cli.additionalBuckets = map[string]string{"output": "output-instance"}
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "g", Status: SyncEnabled})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		id          string
		destination *SyncBucketSelector
		create      string
		modify      string
	}{
		{"wildcard", nil, "*", "*"},
		{"concrete", &SyncBucketSelector{Name: "output"}, "output", ""},
	} {
		if err := g.CreatePipe(t.Context(), SyncPipeConfig{ID: tc.id, SourceZones: []string{"source"}, DestinationZones: []string{"destination"}, DestinationBucket: tc.destination, Prefix: "published/"}); err != nil {
			t.Fatal(err)
		}
		if err := g.SetPipePrefix(t.Context(), tc.id, "reports/"); err != nil {
			t.Fatal(err)
		}
		if err := g.SetPipePrefix(t.Context(), tc.id, ""); err != nil {
			t.Fatal(err)
		}
		commands := 0
		for _, args := range cli.calls {
			if syncTestFlag(args, "--pipe-id") != tc.id {
				continue
			}
			commands++
			destination := tc.modify
			if syncTestCommand(args, "pipe", "create") {
				destination = tc.create
			}
			if syncTestFlag(args, "--source-zone-ids") != "source-id" || syncTestFlag(args, "--dest-zone-ids") != "dest-id" ||
				syncTestFlag(args, "--source-bucket") != "*" || syncTestFlag(args, "--dest-bucket") != destination {
				t.Errorf("%s: incomplete pipe selection in %q", tc.id, args)
			}
		}
		if commands != 3 {
			t.Errorf("%s: %d pipe commands, want 3", tc.id, commands)
		}
	}
}

func TestSyncPipeClassNamesAMasterPlacementOnQuincy(t *testing.T) {
	pool := func(name string, classes ...string) any {
		stored := map[string]any{}
		for _, class := range classes {
			stored[class] = map[string]any{"data_pool": "data"}
		}
		return map[string]any{"key": name, "val": map[string]any{"storage_classes": stored}}
	}
	for _, tc := range []struct {
		version, class string
		want           []string
	}{
		{"17.2.7", "COLD", []string{"--storage-class", "COLD", "--placement-id", "tiered"}},
		{"17.2.8", "ABSENT", []string{"--storage-class", "ABSENT"}},
		{"18.2.0", "COLD", []string{"--storage-class", "COLD"}},
	} {
		f, cli, _, _ := newRGWSyncTestFixture()
		cli.release = tc.version
		cli.zone = map[string]any{"placement_pools": []any{pool("default-placement", "STANDARD"), pool("tiered", "STANDARD", "COLD")}}
		got, err := ownedSyncGroup(t, f).classArgs(t.Context(), f.zoneStates()[0], tc.class)
		if err != nil || !slices.Equal(got, tc.want) {
			t.Errorf("%s %s: %q, %v; want %q", tc.version, tc.class, got, err, tc.want)
		}
	}
}
