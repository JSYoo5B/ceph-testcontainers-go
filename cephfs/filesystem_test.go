package cephfs

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fstest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

var _ testcontainers.Container = (*MDS)(nil)

func TestMultipleFilesystemsRefusedWithoutStandbyIsolation(t *testing.T) {
	for _, version := range []string{"17.2.0", "17.2.7", "17.2.8", "18.2.0", "18.2.2"} {
		ctr := &poolFixtureContainer{}
		c := poolFixtureCluster(ctr, 2)
		testhelper.TestSetCephVersion(c, version)
		b := newCephFSBootstrap([]Config{{Name: "one"}, {Name: "two"}})
		var refusal *ceph.OperationError
		if err := b.Start(t.Context(), c); !errors.Is(err, ceph.ErrUnsupported) || !errors.As(err, &refusal) || refusal.Version != version || len(ctr.Calls) != 0 || len(Filesystems(c)) != 0 {
			t.Fatalf("%s: initial refusal: %v, commands %v", version, err, ctr.Calls)
		}
	}
	for version, want := range map[string]bool{"18.2.2": true, "18.2.4": false, "18.2.8": false, "19.2.0": false} {
		if singleFSOnly(version) != want {
			t.Fatalf("%s: single filesystem only = %v, want %v", version, !want, want)
		}
	}
}

// A second filesystem is refused or created by the release of the MONs, not by
// the one that the cluster started with.
func TestSecondFilesystemFollowsTheMONsInQuorum(t *testing.T) {
	for name, tc := range map[string]struct {
		start, monitors string
		refused         bool
	}{
		"upgraded":   {"18.2.2", "18.2.8", false},
		"downgraded": {"18.2.8", "18.2.2", true},
	} {
		t.Run(name, func(t *testing.T) {
			ctr := &poolFixtureContainer{Output: fstest.Monitors(map[string]string{
				"fs dump --format json": `{"feature_flags":{"enable_multiple":false},"standbys":[],"filesystems":[{"id":1,"mdsmap":{"fs_name":"first"}}]}`,
			}, tc.monitors), Fail: "osd pool create second-metadata 8 8 replicated"}
			c := poolFixtureCluster(ctr, 2)
			testhelper.TestSetCephVersion(c, tc.start)
			fs, err := startFilesystem(t.Context(), c, Config{Name: "second"})
			var refusal *ceph.OperationError
			if refused := errors.As(err, &refusal) && refusal.Kind == ceph.ErrUnsupported && refusal.Version == tc.monitors && fs == nil; refused != tc.refused {
				t.Fatalf("fs=%v err=%v, want refused=%t", fs, err, tc.refused)
			}
			if !tc.refused && len(Filesystems(c)) != 1 {
				t.Fatalf("an accepted filesystem was not registered: %v", err)
			}
		})
	}
}

// Without the release of the MONs the setup stops before it changes anything.
func TestUnreadableMONReleaseCreatesNothing(t *testing.T) {
	ctr := &poolFixtureContainer{Output: fstest.Monitors(map[string]string{"fs dump --format json": `{"standbys":[],"filesystems":[]}`}, "20.2.6")}
	ctr.Output["mon metadata --format json"] = `[{"name":"a"}]`
	c := poolFixtureCluster(ctr, 2)
	if fs, err := startFilesystem(t.Context(), c, Config{}); fs != nil || err == nil || len(Filesystems(c)) != 0 || len(ctr.Calls) != 3 {
		t.Fatalf("fs=%v err=%v commands %v", fs, err, ctr.Calls)
	}
}

func TestCephFSConfigDefaultsAndIndependentPools(t *testing.T) {
	config, err := normalizeCephFSConfig(Config{})
	if err != nil || config.Name != "tc-cephfs" || config.MetadataPool.Name != "tc-cephfs-metadata" || config.DataPool.Name != "tc-cephfs-data" || config.ActiveMDS != 1 || config.StandbyMDS != 0 || config.StandbyReplay {
		t.Fatalf("unexpected default filesystem: %+v error=%v", config, err)
	}
	if cephFSMDSID(config.Name, 0) != "a" || cephFSMDSID("tenant", 0) == "a" {
		t.Fatal("default MDS a compatibility or named filesystem identity lost")
	}
	input := Config{Name: "tenant", ActiveMDS: 2, StandbyMDS: 1, StandbyReplay: true,
		AdditionalDataPools: []ceph.PoolConfig{{Name: "tenant-ec", ErasureCode: &ceph.ErasureCodeConfig{K: 2, M: 1, AllowOverwrites: true}}},
	}
	config, err = normalizeCephFSConfig(input)
	if err != nil || config.MetadataPool.Name != "tenant-metadata" || config.DataPool.Name != "tenant-data" || config.AdditionalDataPools[0].Application != "cephfs" || config.AdditionalDataPools[0].MinSize != 3 {
		t.Fatalf("unexpected named filesystem: %+v error=%v", config, err)
	}
	input.AdditionalDataPools[0].Name = "mutated"
	input.AdditionalDataPools[0].ErasureCode.K = 7
	if config.AdditionalDataPools[0].Name != "tenant-ec" || config.AdditionalDataPools[0].ErasureCode.K != 2 {
		t.Fatal("filesystem configuration aliases caller pool or EC memory")
	}
}

func TestCephFSNameOfTheLongestLengthIsAccepted(t *testing.T) {
	name := strings.Repeat("a", 110)
	config, err := normalizeCephFSConfig(Config{Name: name})
	if err != nil || config.MetadataPool.Name != name+"-metadata" || config.DataPool.Name != name+"-data" {
		t.Fatalf("name of %d characters: %+v, %v", len(name), config, err)
	}
}

func TestInvalidCephFSConfigDoesNotExecuteCeph(t *testing.T) {
	for _, config := range []Config{
		{Name: "1fs"}, {Name: "--flag"}, {Name: "has space"}, {Name: strings.Repeat("a", 111)},
		{ActiveMDS: -1}, {StandbyMDS: -1}, {StandbyReplay: true},
		{MetadataPool: ceph.PoolConfig{ErasureCode: &ceph.ErasureCodeConfig{K: 2, M: 1}}},
		{DataPool: ceph.PoolConfig{ErasureCode: &ceph.ErasureCodeConfig{K: 2, M: 1, AllowOverwrites: true}}},
		{MetadataPool: ceph.PoolConfig{Name: "shared"}, DataPool: ceph.PoolConfig{Name: "shared"}},
		{DataPool: ceph.PoolConfig{Application: "rbd"}},
		{AdditionalDataPools: []ceph.PoolConfig{{Name: "--bad"}}},
		{AdditionalDataPools: []ceph.PoolConfig{{Name: "tc-cephfs-data"}}},
		{AdditionalDataPools: []ceph.PoolConfig{{Name: "ec", ErasureCode: &ceph.ErasureCodeConfig{K: 2, M: 1}}}},
		{AdditionalDataPools: []ceph.PoolConfig{{Name: "valid"}, {Name: "bad", MinSize: 3, Replicas: 2}}},
	} {
		ctr := &poolFixtureContainer{}
		fs, err := startFilesystem(t.Context(), poolFixtureCluster(ctr, 3), config)
		if err == nil || fs != nil || len(ctr.Calls) != 0 {
			t.Errorf("invalid filesystem mutated Ceph: config=%+v fs=%+v error=%v calls=%v", config, fs, err, ctr.Calls)
		}
	}
}

func TestCephFSValidatesAllPoolPlacementsBeforeCreation(t *testing.T) {
	ctr := &poolFixtureContainer{}
	config := Config{AdditionalDataPools: []ceph.PoolConfig{{Name: "ec", ErasureCode: &ceph.ErasureCodeConfig{K: 2, M: 1, AllowOverwrites: true}}}}
	if fs, err := startFilesystem(t.Context(), poolFixtureCluster(ctr, 2), config); err == nil || fs != nil || len(ctr.Calls) != 0 {
		t.Fatalf("later EC placement failure created earlier replicated pools: fs=%+v error=%v calls=%v", fs, err, ctr.Calls)
	}
	cluster := testhelper.TestCluster(ctr, testhelper.TestConfig{StartupTimeout: time.Second, OSDs: 3,
		OSDPlacement: ceph.OSDConfig{Host: "single-host", Rack: "single-rack", Root: "default"}})
	config.AdditionalDataPools[0].FailureDomain = "host"
	if fs, err := startFilesystem(t.Context(), cluster, config); err == nil || fs != nil || len(ctr.Calls) != 0 {
		t.Fatalf("three OSDs in one host falsely satisfied EC three-host placement: fs=%+v error=%v calls=%v", fs, err, ctr.Calls)
	}
}

func TestCephFSUsesClusterPoolDefaultsAndPreservesPartialDescriptor(t *testing.T) {
	ctr := &poolFixtureContainer{Output: fstest.Monitors(map[string]string{"fs dump --format json": `{"standbys":[],"filesystems":[]}`}, "20.2.6"), Fail: "osd pool set tc-cephfs-metadata min_size 2"}
	cluster := poolFixtureCluster(ctr, 3)
	testhelper.TestSetPoolDefaults(cluster, 3, 2)
	fs, err := startFilesystem(t.Context(), cluster, Config{})
	if err == nil || fs == nil || fs.config.MetadataPool.Replicas != 3 || fs.config.MetadataPool.MinSize != 2 || fs.config.DataPool.Replicas != 3 || fs.config.DataPool.MinSize != 2 {
		t.Fatalf("CephFS ignored cluster defaults or lost attempted resources: fs=%+v error=%v", fs, err)
	}
	owned := Filesystems(cluster)
	if len(owned) != 1 || owned[0] != fs || len(fs.MDSs()) != 0 {
		t.Fatal("partial pool creation lost its owned filesystem descriptor")
	}
	for _, call := range ctr.Calls {
		if slices.Contains(call, "new") || slices.Contains(call, "get-or-create") || slices.Contains(call, "rm") {
			t.Fatalf("partial pool failure continued or deleted resources: %v", call)
		}
	}
}

func TestExistingCephFSDoesNotCreatePoolsOrChangeFilesystem(t *testing.T) {
	ctr := &poolFixtureContainer{Output: map[string]string{
		"fs dump --format json": `{"feature_flags":{"enable_multiple":false},"standbys":[],"filesystems":[{"id":1,"mdsmap":{"fs_name":"tc-cephfs"}}]}`,
	}}
	fs, err := startFilesystem(t.Context(), poolFixtureCluster(ctr, 2), Config{})
	if err == nil || fs != nil || len(ctr.Calls) != 1 || !slices.Equal(ctr.Calls[0], []string{"fs", "dump", "--format", "json"}) {
		t.Fatalf("existing filesystem was mutated: fs=%+v error=%v calls=%v", fs, err, ctr.Calls)
	}
}

func TestCephFSSetsReplayAndAffinityOnlyAfterFilesystemCreation(t *testing.T) {
	ctr := &poolFixtureContainer{
		Output: fstest.Monitors(map[string]string{"fs dump --format json": `{"standbys":[],"filesystems":[]}`, "osd pool ls detail --format json": `[{"pool_id":1,"pool_name":"tenant-metadata","type":1,"size":2,"min_size":1,"pg_num":8,"crush_rule":0,"pg_autoscale_mode":"off","erasure_code_profile":"","flags_names":"","quota_max_bytes":0,"quota_max_objects":0},{"pool_id":2,"pool_name":"tenant-data","type":1,"size":2,"min_size":1,"pg_num":8,"crush_rule":0,"pg_autoscale_mode":"off","erasure_code_profile":"","flags_names":"","quota_max_bytes":0,"quota_max_objects":0}]`}, "20.2.6"),
		Fail:   "fs set tenant refuse_standby_for_another_fs true",
	}
	cluster := poolFixtureCluster(&filesystemCreationCLI{poolFixtureContainer: ctr}, 2)
	// The cluster started with an older release, which no MON runs any more.
	testhelper.TestSetCephVersion(cluster, "19.2.8")
	fs, err := startFilesystem(t.Context(), cluster, Config{Name: "tenant", ActiveMDS: 2, StandbyMDS: 1, StandbyReplay: true})
	if err == nil || fs == nil || len(fs.MDSs()) != 0 {
		t.Fatalf("configuration failure did not preserve filesystem before MDS startup: fs=%+v error=%v", fs, err)
	}
	var fsCommands [][]string
	for _, call := range ctr.Calls {
		if call[0] == "fs" && call[1] != "dump" {
			fsCommands = append(fsCommands, call)
		}
		if slices.Contains(call, "get-or-create") {
			t.Fatalf("MDS credentials created before filesystem settings succeeded: %v", call)
		}
	}
	want := [][]string{
		{"fs", "new", "tenant", "tenant-metadata", "tenant-data", "set", "max_mds", "2", "standby_count_wanted", "1"},
		{"fs", "set", "tenant", "allow_standby_replay", "true"},
		{"fs", "set", "tenant", "refuse_standby_for_another_fs", "true"},
	}
	if !slices.EqualFunc(fsCommands, want, func(a, b []string) bool { return slices.Equal(a, b) }) {
		t.Fatalf("unsafe inline fs-new setters or incorrect ordering: got=%v want=%v", fsCommands, want)
	}
}

// Ceph 19 rejects inline fs-new setters, so the rank counts become ordinary
// fs set commands that still run before any MDS starts.
func TestCephFSSetsRankCountsSeparatelyOnCeph19(t *testing.T) {
	ctr := &poolFixtureContainer{
		Output: fstest.Monitors(map[string]string{"fs dump --format json": `{"standbys":[],"filesystems":[]}`, "osd pool ls detail --format json": `[{"pool_id":1,"pool_name":"tenant-metadata","type":1,"size":2,"min_size":1,"pg_num":8,"crush_rule":0,"pg_autoscale_mode":"off","erasure_code_profile":"","flags_names":"","quota_max_bytes":0,"quota_max_objects":0},{"pool_id":2,"pool_name":"tenant-data","type":1,"size":2,"min_size":1,"pg_num":8,"crush_rule":0,"pg_autoscale_mode":"off","erasure_code_profile":"","flags_names":"","quota_max_bytes":0,"quota_max_objects":0}]`}, "19.2.6"),
		Fail:   "fs set tenant refuse_standby_for_another_fs true",
	}
	cluster := poolFixtureCluster(&filesystemCreationCLI{poolFixtureContainer: ctr}, 2)
	// The release that the cluster started with does not decide.
	testhelper.TestSetCephVersion(cluster, "20.2.6")
	if _, err := startFilesystem(t.Context(), cluster, Config{Name: "tenant", ActiveMDS: 2, StandbyMDS: 1}); err == nil {
		t.Fatal("injected configuration failure was ignored")
	}
	var fsCommands [][]string
	for _, call := range ctr.Calls {
		if call[0] == "fs" && call[1] != "dump" {
			fsCommands = append(fsCommands, call)
		}
	}
	want := [][]string{
		{"fs", "new", "tenant", "tenant-metadata", "tenant-data"},
		{"fs", "set", "tenant", "max_mds", "2"},
		{"fs", "set", "tenant", "standby_count_wanted", "1"},
		{"fs", "set", "tenant", "allow_standby_replay", "false"},
		{"fs", "set", "tenant", "refuse_standby_for_another_fs", "true"},
	}
	if !slices.EqualFunc(fsCommands, want, func(a, b []string) bool { return slices.Equal(a, b) }) {
		t.Fatalf("Ceph 19 filesystem commands: got=%v want=%v", fsCommands, want)
	}
}

func TestCephFSMDSStatusSelectsOwnedStandbysAndExactRanks(t *testing.T) {
	data := []byte(`{"standbys":[
		{"name":"tenant-2","rank":-1,"gid":12,"state":"up:standby","join_fscid":7},
		{"name":"outsider","rank":-1,"gid":13,"state":"up:standby","join_fscid":7},
		{"name":"tenant-3","rank":-1,"gid":14,"state":"up:standby","join_fscid":8}
	],"filesystems":[{"id":7,"mdsmap":{"fs_name":"tenant","max_mds":2,"info":{
		"gid_11":{"name":"tenant-1","rank":1,"gid":11,"state":"up:active","join_fscid":7},
		"gid_10":{"name":"tenant-0","rank":0,"gid":10,"state":"up:active","join_fscid":7}
	}}},{"id":8,"mdsmap":{"fs_name":"other","max_mds":1,"info":{}}}]}`)
	var daemons []*MDS
	for i := range 4 {
		daemons = append(daemons, &MDS{ID: cephFSMDSID("tenant", i), FilesystemName: "tenant"})
	}
	status, err := parseCephFSMDSStatus(data, "tenant", daemons)
	if err != nil || status.FilesystemID != 7 || len(status.Active) != 2 || status.Active[0].Name != "tenant-0" || len(status.Standby) != 1 || status.Standby[0].Name != "tenant-2" {
		t.Fatalf("incorrect FSMap membership or rank ordering: %+v error=%v", status, err)
	}
	config := Config{ActiveMDS: 2, StandbyMDS: 1}
	if !cephFSMDSReady(status, config) {
		t.Fatal("owned ranks plus standby did not reach readiness")
	}
	status.Active[1].Rank = 0
	if cephFSMDSReady(status, config) {
		t.Fatal("duplicate rank zero falsely satisfied two active ranks")
	}
	status.Active[1].Rank, status.Active[1].Owned = 1, false
	if cephFSMDSReady(status, config) {
		t.Fatal("external daemon falsely satisfied owned topology")
	}
	if _, err := parseCephFSMDSStatus(data, "missing", daemons); err == nil {
		t.Fatal("missing filesystem accepted")
	}
}

func TestCephFSMDSStatusRequiresExplicitCollections(t *testing.T) {
	base := `{"standbys":[],"filesystems":[{"id":7,"mdsmap":{"fs_name":"tenant","max_mds":1,"info":{}}}]}`
	for _, test := range []struct {
		name, data string
		valid      bool
	}{
		{"explicit empty", base, true},
		{"missing standbys", strings.Replace(base, `"standbys":[],`, ``, 1), false},
		{"null standbys", strings.Replace(base, `"standbys":[]`, `"standbys":null`, 1), false},
		{"missing info", strings.Replace(base, `,"info":{}`, ``, 1), false},
		{"null info", strings.Replace(base, `"info":{}`, `"info":null`, 1), false},
	} {
		t.Run(test.name, func(t *testing.T) {
			status, err := parseCephFSMDSStatus([]byte(test.data), "tenant", nil)
			if (err == nil) != test.valid || (test.valid && (status == nil || len(status.Active) != 0 || len(status.Standby) != 0)) {
				t.Fatalf("status=%+v error=%v", status, err)
			}
		})
	}
}

func TestCephFSReplayStandbyIsDistinctFromActiveRank(t *testing.T) {
	data := []byte(`{"standbys":[],"filesystems":[{"id":4,"mdsmap":{"fs_name":"hot","max_mds":1,"info":{
		"gid_20":{"name":"hot-0","rank":0,"gid":20,"state":"up:active","join_fscid":4},
		"gid_21":{"name":"hot-1","rank":0,"gid":21,"state":"up:standby-replay","join_fscid":4}
	}}}]}`)
	status, err := parseCephFSMDSStatus(data, "hot", []*MDS{{ID: "hot-0", FilesystemName: "hot"}, {ID: "hot-1", FilesystemName: "hot"}})
	if err != nil || len(status.Active) != 1 || len(status.StandbyReplay) != 1 || len(status.Standby) != 0 {
		t.Fatalf("replay standby confused with active rank: %+v error=%v", status, err)
	}
	config := Config{ActiveMDS: 1, StandbyMDS: 1, StandbyReplay: true}
	if !cephFSMDSReady(status, config) {
		t.Fatal("active plus registered replay standby did not satisfy readiness")
	}
	status.Standby, status.StandbyReplay = status.StandbyReplay, nil
	if cephFSMDSReady(status, config) {
		t.Fatal("ordinary standby falsely satisfied replay readiness")
	}
}

func TestCephFSScaleRejectsCountsBeforeNativeCommands(t *testing.T) {
	for _, counts := range [][2]int{{0, 0}, {-1, 0}, {257, 0}, {1, -1}, {1, int(^uint(0) >> 1)}} {
		control := &poolFixtureContainer{}
		fs := newFilesystem(poolFixtureCluster(control, 2), Config{}, nil)
		if err := fs.ScaleMDS(t.Context(), counts[0], counts[1]); err == nil || !strings.Contains(err.Error(), "active MDS count") || len(control.Calls) != 0 {
			t.Fatalf("invalid count executed native commands: counts=%v error=%v calls=%v", counts, err, control.Calls)
		}
	}
}

func TestCephFSMDSRetirementRequiresSettledOwnedRanksAndPrefersIdle(t *testing.T) {
	active := MDSDaemonStatus{Name: "tenant-0", Rank: 0, GID: 10, Owned: true, State: "up:active"}
	replay := MDSDaemonStatus{Name: "tenant-1", Rank: 0, GID: 11, Owned: true, State: "up:standby-replay"}
	idle := MDSDaemonStatus{Name: "tenant-2", Rank: -1, GID: 12, Owned: true, State: "up:standby"}
	daemons := []*MDS{{ID: active.Name}, {ID: replay.Name}, {ID: idle.Name}}
	status := &FilesystemStatus{MaxMDS: 1, Active: []MDSDaemonStatus{active}, StandbyReplay: []MDSDaemonStatus{replay}, Standby: []MDSDaemonStatus{idle}}
	if got := cephFSMDSRetirementCandidate(status, daemons, 1); got == nil || got.Name != idle.Name {
		t.Fatalf("idle standby was not selected before replay follower: %+v", got)
	}
	status.Standby = nil // A missing daemon may be up:stopping, not yet idle.
	if got := cephFSMDSRetirementCandidate(status, daemons, 1); got != nil {
		t.Fatalf("a retiring/unobserved owned rank allowed premature removal: %+v", got)
	}
	status.Standby = []MDSDaemonStatus{idle}
	status.Active[0].Owned = false
	if got := cephFSMDSRetirementCandidate(status, daemons, 1); got != nil {
		t.Fatalf("external active daemon allowed owned topology contraction: %+v", got)
	}
}

func TestCephFSReplayReadinessRejectsRetiredDuplicateAndMissingRanks(t *testing.T) {
	status := &FilesystemStatus{MaxMDS: 2,
		Active:        []MDSDaemonStatus{{Rank: 0, GID: 1, Owned: true}, {Rank: 1, GID: 2, Owned: true}},
		StandbyReplay: []MDSDaemonStatus{{Rank: 0, GID: 3, Owned: true}, {Rank: 1, GID: 4, Owned: true}},
	}
	config := Config{ActiveMDS: 2, StandbyMDS: 2, StandbyReplay: true}
	if !cephFSMDSReady(status, config) {
		t.Fatal("valid replay followers did not satisfy readiness")
	}
	for _, invalid := range []MDSDaemonStatus{{Rank: 2, GID: 4, Owned: true}, {Rank: 0, GID: 4, Owned: true}, {Rank: 1, GID: 0, Owned: true}, {Rank: 1, GID: 4, Owned: false}} {
		status.StandbyReplay[1] = invalid
		if cephFSMDSReady(status, config) {
			t.Fatalf("invalid replay follower accepted: %+v", invalid)
		}
	}
}

type mdsScaleFixtureContainer struct {
	testcontainers.Container
	id, afterStop  string
	control        *poolFixtureContainer
	stopped        bool
	stops, removes int
	removeErr      error
}

func (ctr *mdsScaleFixtureContainer) GetContainerID() string { return ctr.id }

func (ctr *mdsScaleFixtureContainer) State(context.Context) (*container.State, error) {
	return &container.State{Running: !ctr.stopped}, nil
}

func (ctr *mdsScaleFixtureContainer) Stop(context.Context, *time.Duration) error {
	ctr.stops++
	ctr.stopped = true
	if ctr.afterStop != "" {
		ctr.control.Output["fs dump --format json"] = ctr.afterStop
	}
	return nil
}

func (ctr *mdsScaleFixtureContainer) Terminate(context.Context, ...testcontainers.TerminateOption) error {
	ctr.removes++
	return ctr.removeErr
}

func TestCephFSScaleDownPreservesFailuresAndRemovesOnlyOwnedStandby(t *testing.T) {
	const before = `{"standbys":[{"name":"tenant-0","gid":20,"rank":-1,"state":"up:standby","join_fscid":7},{"name":"other-1","gid":31,"rank":-1,"state":"up:standby","join_fscid":9}],"filesystems":[{"id":7,"mdsmap":{"fs_name":"tenant","max_mds":1,"metadata_pool":1,"data_pools":[2],"info":{"21":{"name":"tenant-1","gid":21,"rank":0,"state":"up:active","join_fscid":7}}}},{"id":9,"mdsmap":{"fs_name":"other","max_mds":1,"info":{"30":{"name":"other-0","gid":30,"rank":0,"state":"up:active","join_fscid":9}}}}]}`
	const after = `{"standbys":[{"name":"other-1","gid":31,"rank":-1,"state":"up:standby","join_fscid":9}],"filesystems":[{"id":7,"mdsmap":{"fs_name":"tenant","max_mds":1,"metadata_pool":1,"data_pools":[2],"info":{"21":{"name":"tenant-1","gid":21,"rank":0,"state":"up:active","join_fscid":7}}}},{"id":9,"mdsmap":{"fs_name":"other","max_mds":1,"info":{"30":{"name":"other-0","gid":30,"rank":0,"state":"up:active","join_fscid":9}}}}]}`
	failure := errors.New("Docker removal uncertain")
	for _, tc := range []struct {
		name      string
		removeErr error
		authFail  bool
		retained  bool
	}{
		{"success", nil, false, false},
		{"already removed", errdefs.ErrNotFound, false, false},
		{"uncertain removal", failure, false, true},
		{"missing plus failed hook", errors.Join(errdefs.ErrNotFound, failure), false, true},
		{"credential cleanup failure", nil, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			control := &poolFixtureContainer{Output: map[string]string{"fs dump --format json": before, "osd pool ls detail --format json": `[{"pool_id":1,"pool_name":"metadata","type":1,"size":2,"min_size":1,"pg_num":8,"crush_rule":0,"pg_autoscale_mode":"off","erasure_code_profile":"","flags_names":"","quota_max_bytes":0,"quota_max_objects":0},{"pool_id":2,"pool_name":"data","type":1,"size":2,"min_size":1,"pg_num":8,"crush_rule":0,"pg_autoscale_mode":"off","erasure_code_profile":"","flags_names":"","quota_max_bytes":0,"quota_max_objects":0}]`}}
			if tc.authFail {
				control.Fail = "auth del mds.tenant-0"
			}
			cluster := poolFixtureCluster(control, 2)
			idle := &mdsScaleFixtureContainer{id: "idle", control: control, afterStop: after, removeErr: tc.removeErr}
			active := &mdsScaleFixtureContainer{id: "active"}
			other := &mdsScaleFixtureContainer{id: "other"}
			fs := newFilesystem(cluster, Config{Name: "tenant", MetadataPool: ceph.PoolConfig{Name: "metadata"}, DataPool: ceph.PoolConfig{Name: "data"}, ActiveMDS: 1, StandbyMDS: 1}, nil)
			fs.Container = idle
			fs.base().ReplaceNative(&fsbase.NativeIdentity{ID: 7, MetadataPool: 1, DefaultPool: 2})
			fs.mds = mdsState{roster: mdsRoster{nextIndex: 2, daemons: []*MDS{{Container: idle, ID: "tenant-0", FilesystemName: "tenant"}, {Container: active, ID: "tenant-1", FilesystemName: "tenant"}}}, credentials: map[string]bool{"tenant-0": true}}
			filesystems(cluster).byName = map[string]*Filesystem{"tenant": fs}
			setServices(cluster, map[string]testcontainers.Container{"mds.tenant-0": idle, "mds.tenant-1": active, "mds.other-0": other})
			err := fs.ScaleMDS(t.Context(), 1, 0)
			wantError := tc.retained || tc.authFail
			if (err != nil) != wantError || idle.stops != 1 || idle.removes != 1 || active.stops != 0 || other.stops != 0 || other.removes != 0 || servicehook.Service(cluster, "mds.other-0") != other {
				t.Fatalf("scale-down touched active/other resources or mishandled errors: error=%v idle=%+v active=%+v other=%+v", err, idle, active, other)
			}
			retained := servicehook.Service(cluster, "mds.tenant-0") != nil
			if retained != tc.retained || len(fs.MDSs()) != 1+btoi(tc.retained) || fs.config.ActiveMDS != 1 || fs.config.StandbyMDS != 0 {
				t.Fatal("scale-down lost a failed removal or retained an absent container")
			}
			if !tc.retained && fs.Container != active {
				t.Fatal("retired first MDS left the compatibility container pointing at an absent daemon")
			}
			fails := 0
			for _, call := range control.Calls {
				if slices.Contains(call, "fail") {
					fails++
					if !slices.Equal(call, []string{"mds", "fail", "20"}) {
						t.Fatalf("retirement failed an active or reusable daemon identity: %v", call)
					}
				}
				if slices.Contains(call, "new") || (slices.Contains(call, "pool") && !slices.Equal(call, []string{"osd", "pool", "ls", "detail", "--format", "json"})) || slices.Contains(call, "rm") {
					t.Fatalf("MDS scale-down modified filesystem storage: %v", call)
				}
			}
			if fails != 1 {
				t.Fatalf("retirement failed %d daemon identities, want the retired one: %v", fails, control.Calls)
			}
			if tc.authFail {
				if !fs.mds.credentials["tenant-0"] {
					t.Fatal("failed auth deletion lost its retry identity")
				}
				control.Fail = ""
				if err := fs.fleet().removeAll(t.Context()); err != nil || fs.mds.credentials["tenant-0"] {
					t.Fatalf("retry did not remove retained credentials: %v %+v", err, fs.mds.credentials)
				}
				deletions := 0
				for _, call := range control.Calls {
					if slices.Equal(call, []string{"auth", "del", "mds.tenant-0"}) {
						deletions++
					}
				}
				if deletions != 2 {
					t.Fatalf("failed auth deletion was not retried: %d attempts", deletions)
				}
			}
		})
	}
}

func btoi(value bool) int {
	if value {
		return 1
	}
	return 0
}

// filesystemCreationCLI publishes the native identity once fs new succeeds.
type filesystemCreationCLI struct {
	*poolFixtureContainer
	publishOnFailure, failCapture bool
}

func (c *filesystemCreationCLI) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	code, out, err := c.poolFixtureContainer.Exec(ctx, args, opts...)
	if words := clustertest.ModuleArgs(args); (code == 0 || c.publishOnFailure) && err == nil && len(words) > 2 && words[0] == "fs" && words[1] == "new" {
		c.Output["fs dump --format json"] = `{"standbys":[],"filesystems":[{"id":41,"mdsmap":{"fs_name":"tenant","metadata_pool":1,"data_pools":[2]}}]}`
		if c.failCapture {
			c.Output["fs dump --format json"] = "invalid"
		}
	}
	return code, out, err
}

func TestPartialStartNeverAdoptsReplacementFilesystem(t *testing.T) {
	for _, mode := range []string{"refused new", "lost new reply", "failed setting", "failed identity read"} {
		t.Run(mode, func(t *testing.T) {
			control := &poolFixtureContainer{Output: fstest.Monitors(map[string]string{
				"fs dump --format json":            `{"standbys":[],"filesystems":[]}`,
				"osd pool ls detail --format json": `[{"pool_id":1,"pool_name":"tenant-metadata","type":1,"size":2,"min_size":1,"pg_num":8,"crush_rule":0,"pg_autoscale_mode":"off","erasure_code_profile":"","flags_names":"","quota_max_bytes":0,"quota_max_objects":0},{"pool_id":2,"pool_name":"tenant-data","type":1,"size":2,"min_size":1,"pg_num":8,"crush_rule":0,"pg_autoscale_mode":"off","erasure_code_profile":"","flags_names":"","quota_max_bytes":0,"quota_max_objects":0}]`,
			}, "20.2.6")}
			wire := &filesystemCreationCLI{poolFixtureContainer: control}
			switch mode {
			case "refused new", "lost new reply":
				control.Fail = "fs new tenant tenant-metadata tenant-data set max_mds 1 standby_count_wanted 0"
				wire.publishOnFailure = mode == "lost new reply"
			case "failed setting":
				control.Fail = "fs set tenant allow_standby_replay false"
			case "failed identity read":
				wire.failCapture = true
			}
			cluster := poolFixtureCluster(wire, 2)
			fs, err := Start(t.Context(), cluster, Config{Name: "tenant"})
			if fs == nil || err == nil {
				t.Fatalf("Start=%v, %v", fs, err)
			}
			if (fs.base().Native() != nil) != (mode == "failed setting") {
				t.Fatalf("unexpected captured identity %v", fs.base().Native())
			}
			control.Fail = ""
			control.Output["fs ls --format json"] = `[{"name":"tenant","metadata_pool":"replacement-meta","data_pools":["replacement-data"]}]`
			control.Output["fs get tenant --format json"] = strings.ReplaceAll(shutdownMap(99, 0, `{}`), "app", "tenant")
			control.Calls = nil
			if err := fs.Remove(t.Context()); err == nil {
				t.Fatal("partial handle accepted replacement")
			}
			for _, call := range control.Calls {
				if len(call) > 1 && ((call[0] == "fs" && (call[1] == "set" || call[1] == "rm")) || slices.Contains(call, "rm")) {
					t.Fatalf("replacement mutated: %v", call)
				}
			}
		})
	}
}

// parseCephFSMDSStatus decodes one FSMap into the named filesystem's MDS
// status, as MDSStatus does after its owner checks.
func parseCephFSMDSStatus(data []byte, name string, daemons []*MDS) (*FilesystemStatus, error) {
	topology, err := decodeCephFSMDSTopology(data, name, daemons)
	if err != nil {
		return nil, err
	}
	return topology.status, nil
}
