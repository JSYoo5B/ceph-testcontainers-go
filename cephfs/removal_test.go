package cephfs

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fstest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// cephFSRemovalCluster owns filesystem "app" whose configuration created
// app-metadata and app-data; "attached" stands for a pool added later.
func cephFSRemovalCluster(t *testing.T, present bool) (*ceph.Container, *cephStateFake) {
	return cephFSRemovalClusterWithControl(t, present, nil)
}

func cephFSRemovalClusterWithControl(t *testing.T, present bool, wrap func(*cephStateFake) *shutdownSequenceCLI) (*ceph.Container, *cephStateFake) {
	t.Helper()
	f := newCephStateFake()
	for _, name := range []string{"app-metadata", "app-data", "attached"} {
		f.AddFixturePool(name, false)
	}
	if present {
		f.Filesystems = []clustertest.FakeFilesystem{{Name: "app", Metadata: "app-metadata", Data: []string{"app-data", "attached"}}}
	}
	f.Output["fs get app --format json"] = shutdownMap(41, 0, `{}`)
	var control testcontainers.Container = f
	if wrap != nil {
		control = wrap(f)
	}
	cluster := poolFixtureCluster(control, 3)
	config, err := normalizeCephFSConfig(Config{Name: "app"})
	if err != nil {
		t.Fatal(err)
	}
	fs := newFilesystem(cluster, config, nil)
	fs.fsNewAttempted = true
	fs.base().ReplaceNative(&fsbase.NativeIdentity{ID: 41, MetadataPool: 4, DefaultPool: 5, Attachments: make(map[string]*fsbase.PoolAttachment)})
	for _, name := range []string{"app-metadata", "app-data"} {
		pool, err := cluster.Pool(t.Context(), name)
		if err != nil {
			t.Fatal(err)
		}
		pool.CRUSHRule = "tc-" + name + "-replicated"
		fs.createdPools = append(fs.createdPools, pool)
	}
	filesystems(cluster).byName = map[string]*Filesystem{"app": fs}
	return cluster, f
}

// shutdownSequenceCLI returns scripted native maps while the real removal
// implementation controls ordering and the existing model owns pool cleanup.
type shutdownSequenceCLI struct {
	*cephStateFake
	fsList string
	maps   []string
	reads  int
	onRead func(int)
	onDown func()
}

func (f *shutdownSequenceCLI) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	command := strings.Join(clustertest.ModuleArgs(args), " ")
	if command == "fs ls --format json" && f.fsList != "" {
		f.Output[command] = f.fsList
		return f.CannedCommandContainer.Exec(ctx, args, opts...)
	}
	if command == "fs get app --format json" && len(f.maps) != 0 {
		index := min(f.reads, len(f.maps)-1)
		f.Output[command] = f.maps[index]
		f.reads++
		if f.onRead != nil {
			f.onRead(f.reads)
		}
	}
	code, reader, err := f.cephStateFake.Exec(ctx, args, opts...)
	if command == "fs set app down true" && code == 0 && err == nil && f.onDown != nil {
		f.onDown()
	}
	return code, reader, err
}

// ownedFilesystem returns the descriptor that the cluster owns under name now.
func ownedFilesystem(t *testing.T, cluster *ceph.Container, name string) *Filesystem {
	t.Helper()
	fs := filesystems(cluster).byName[name]
	if fs == nil {
		t.Fatalf("the cluster owns no filesystem %q", name)
	}
	return fs
}

func TestRemoveRemovesFilesystemAndConfiguredPools(t *testing.T) {
	cluster, f := cephFSRemovalCluster(t, true)
	app := ownedFilesystem(t, cluster, "app")
	if err := app.Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(f.Filesystems) != 0 || f.HasPool("app-metadata") || f.HasPool("app-data") {
		t.Fatalf("filesystem or configured pools remain: %s", f)
	}
	if !f.HasPool("attached") {
		t.Fatal("a later attached pool was removed")
	}
	if filesystems(cluster).byName["app"] != nil {
		t.Fatal("removed filesystem is still owned")
	}
	if err := app.Remove(t.Context()); err == nil || !strings.Contains(err.Error(), "not owned") {
		t.Fatalf("second removal error = %v", err)
	}
}

func TestRemoveRefusesAStaleDescriptorWithoutReachingASuccessor(t *testing.T) {
	cluster, f := cephFSRemovalCluster(t, true)
	old := ownedFilesystem(t, cluster, "app")
	if err := old.Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	// A later filesystem of the same name is another filesystem.
	successor := newFilesystem(cluster, old.config, nil)
	filesystems(cluster).byName["app"] = successor
	f.Filesystems = []clustertest.FakeFilesystem{{Name: "app", Metadata: "app-metadata", Data: []string{"app-data"}}}
	before := len(f.Filesystems)
	if err := old.Remove(t.Context()); err == nil || !strings.Contains(err.Error(), "stale") {
		t.Fatalf("stale removal error = %v", err)
	}
	if filesystems(cluster).byName["app"] != successor || len(f.Filesystems) != before {
		t.Fatal("a stale descriptor removed the filesystem that has its name now")
	}
}

func TestRemoveRetryContinuesAfterNativeRemoval(t *testing.T) {
	cluster, f := cephFSRemovalCluster(t, true)
	f.FailNext("osd pool rm app-data app-data --yes-i-really-really-mean-it", 1)
	app := ownedFilesystem(t, cluster, "app")
	if err := app.Remove(t.Context()); err == nil {
		t.Fatal("injected pool removal failure was not reported")
	}
	if len(f.Filesystems) != 0 || !f.HasPool("app-data") || filesystems(cluster).byName["app"] == nil {
		t.Fatalf("unexpected state after partial removal: %s", f)
	}
	f.AddFixturePool("app-metadata", false) // Reuses the name cleaned by the first call.
	f.Pools[len(f.Pools)-1].ID = 100
	beforeRetry := len(f.Calls)
	if err := app.Remove(t.Context()); err != nil {
		t.Fatal("retry:", err)
	}
	for _, call := range f.Calls[beforeRetry:] {
		if len(call) >= 2 && call[0] == "fs" && (call[1] == "rm" || call[1] == "set") {
			t.Fatalf("retry after an empty inventory repeated native removal: %v", call)
		}
	}
	if !f.HasPool("app-metadata") || f.HasPool("app-data") || !f.HasPool("attached") || filesystems(cluster).byName["app"] != nil {
		t.Fatalf("retry left %s", f)
	}
}

func TestRemoveRequiresCompleteFilesystemInventory(t *testing.T) {
	for _, test := range []struct{ name, inventory string }{
		{"null inventory", `null`},
		{"null row", `[null]`},
		{"missing name", `[{"metadata_pool":"app-metadata"}]`},
		{"null name", `[{"name":null}]`},
		{"blank name", `[{"name":" "}]`},
		{"malformed sibling", `[{"name":"app"},{}]`},
		{"duplicate name field", `[{"name":"app","name":"other"}]`},
		{"duplicate row name", `[{"name":"other"},{"name":"other"}]`},
	} {
		t.Run(test.name, func(t *testing.T) {
			var cli *shutdownSequenceCLI
			cluster, f := cephFSRemovalClusterWithControl(t, true, func(f *cephStateFake) *shutdownSequenceCLI {
				cli = &shutdownSequenceCLI{cephStateFake: f, fsList: test.inventory}
				return cli
			})
			app := ownedFilesystem(t, cluster, "app")
			daemon := &mdsScaleFixtureContainer{id: "active"}
			app.Container = daemon
			app.mds.roster.daemons = []*MDS{{Container: daemon, ID: "app-0", FilesystemName: "app"}}

			if err := app.Remove(t.Context()); err == nil || !strings.Contains(err.Error(), "decode CephFS filesystems") {
				t.Errorf("Remove error = %v, want an inventory error", err)
			}
			assertRemovalNotCommitted(t, cluster, f)
			if !app.fsNewAttempted || app.Container != daemon || daemon.removes != 0 {
				t.Fatal("invalid inventory lost filesystem creation state or removed its MDS")
			}
			for _, call := range f.Calls {
				if slices.Equal(call, []string{"fs", "set", "app", "down", "true"}) {
					t.Fatal("invalid inventory authorized filesystem shutdown")
				}
			}

			cli.fsList = "" // The native model now emits a complete inventory.
			if err := app.Remove(t.Context()); err != nil {
				t.Fatal("retry with a complete inventory:", err)
			}
			if fs := filesystems(cluster).byName["app"]; fs != nil || len(f.Filesystems) != 0 || daemon.removes != 1 || f.HasPool("app-metadata") || f.HasPool("app-data") || !f.HasPool("attached") {
				t.Fatalf("retry did not remove only the owned filesystem resources: %s", f)
			}
		})
	}
}

func TestRemoveKeepsFilesystemWhenNativeRemovalFails(t *testing.T) {
	cluster, f := cephFSRemovalCluster(t, true)
	f.FailNext("fs rm app --yes-i-really-mean-it", 1)
	app := ownedFilesystem(t, cluster, "app")
	if err := app.Remove(t.Context()); err == nil || !strings.Contains(err.Error(), `remove cephfs "app"`) {
		t.Fatalf("Remove error = %v", err)
	}
	if filesystems(cluster).byName["app"] == nil || len(f.Filesystems) != 1 {
		t.Fatal("failed removal dropped the filesystem or its ownership")
	}
	if !f.HasPool("app-metadata") || !f.HasPool("app-data") {
		t.Fatal("pools were removed although the filesystem still exists")
	}
	if err := (*Filesystem)(nil).Remove(t.Context()); err == nil {
		t.Fatal("nil cluster accepted")
	}
}

// An FSMap read right after fs rm on a monitor that cleared every remaining
// daemon's join_fscid reports each owned survivor daemon; the next read, after
// their beacons, reports none. Unowned daemons and daemons absent from the map
// are not judged.
func TestSurvivorAffinityLost(t *testing.T) {
	survivors := map[int64][]string{2: {"b-0", "b-1", "b-2"}}
	cleared := `{"epoch":20,"standbys":[{"name":"a-0","gid":9,"state":"up:standby","join_fscid":-1}],
"filesystems":[{"id":2,"mdsmap":{"fs_name":"b","info":{
"gid_7":{"name":"b-0","gid":7,"rank":0,"state":"up:active","join_fscid":-1},
"gid_8":{"name":"b-1","gid":8,"rank":0,"state":"up:standby-replay","join_fscid":-1},
"gid_5":{"name":"other","gid":5,"rank":1,"state":"up:active","join_fscid":-1}}}}]}`
	lost, err := survivorAffinityLost([]byte(cleared), survivors)
	if err != nil || len(lost) != 2 || !strings.HasPrefix(lost[0], "b-0 ") || !strings.HasPrefix(lost[1], "b-1 ") {
		t.Fatalf("cleared survivors=%q err=%v", lost, err)
	}
	restored := strings.NewReplacer(`"up:active","join_fscid":-1},
"gid_8"`, `"up:active","join_fscid":2},
"gid_8"`, `"up:standby-replay","join_fscid":-1`, `"up:standby-replay","join_fscid":2`).Replace(cleared)
	if lost, err := survivorAffinityLost([]byte(restored), survivors); err != nil || len(lost) != 0 {
		t.Fatalf("restored survivors=%q err=%v", lost, err)
	}
	// A dead daemon that no other can replace keeps its rank, but sends no
	// beacon. The MON marks it laggy, and it is not waited for.
	dead := strings.Replace(cleared, `"up:active","join_fscid":-1},
"gid_8"`, `"up:active","join_fscid":-1,"laggy_since":"2026-10-08T01:00:00.000000+0000"},
"gid_8"`, 1)
	if lost, err := survivorAffinityLost([]byte(dead), survivors); err != nil || len(lost) != 1 || !strings.HasPrefix(lost[0], "b-1 ") {
		t.Fatalf("survivors with a dead daemon=%q err=%v", lost, err)
	}
	if _, err := survivorAffinityLost([]byte(`{"epoch":1}`), survivors); err == nil {
		t.Fatal("an FSMap without filesystems was accepted")
	}
}

// A removal whose survivor-affinity wait failed after fs rm is retried with
// the filesystem already absent. The retry must check the survivors again,
// not report success because nothing is left to remove natively.
func TestRemoveRetryRechecksSurvivorAffinity(t *testing.T) {
	cluster, f := cephFSRemovalCluster(t, true)
	keepConfig, err := normalizeCephFSConfig(Config{Name: "keep"})
	if err != nil {
		t.Fatal(err)
	}
	keep := newFilesystem(cluster, keepConfig, nil)
	keep.base().ReplaceNative(&fsbase.NativeIdentity{ID: 2, MetadataPool: 1, DefaultPool: 2, Attachments: make(map[string]*fsbase.PoolAttachment)})
	keep.mds.roster.daemons = append(keep.mds.roster.daemons, &MDS{ID: "keep-0", FilesystemName: "keep"})
	filesystems(cluster).byName["keep"] = keep
	dump := func(joinFSCID int) string {
		return `{"epoch":20,"standbys":[],"filesystems":[{"id":2,"mdsmap":{"fs_name":"keep","info":{` +
			`"gid_7":{"name":"keep-0","gid":7,"rank":0,"state":"up:active","join_fscid":` + strconv.Itoa(joinFSCID) + `}}}}]}`
	}
	f.Output["fs dump --format json"] = dump(-1)
	app := ownedFilesystem(t, cluster, "app")
	for attempt, present := range []bool{true, false} {
		ctx, cancel := context.WithTimeout(t.Context(), 600*time.Millisecond)
		err := app.Remove(ctx)
		cancel()
		if err == nil || !strings.Contains(err.Error(), "affinity") {
			t.Fatalf("attempt %d (filesystem present=%t) with unresolved survivor affinity: %v", attempt+1, present, err)
		}
		if len(f.Filesystems) != 0 || filesystems(cluster).byName["app"] == nil {
			t.Fatalf("attempt %d: native removal or ownership is unexpected: %s", attempt+1, f)
		}
	}
	f.Output["fs dump --format json"] = dump(2)
	if err := app.Remove(t.Context()); err != nil {
		t.Fatal("retry after the survivor's affinity returned:", err)
	}
	if filesystems(cluster).byName["app"] != nil || filesystems(cluster).byName["keep"] != keep {
		t.Fatal("the retried removal did not finish, or touched the survivor")
	}
}

// poolSetupModel extends the removal model with the replicated pool creation
// commands used by Start before an injected failure or a name collision.
type poolSetupModel struct{ *cephStateFake }

func (m poolSetupModel) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	names := make([]string, 0, len(m.Pools))
	for _, pool := range m.Pools {
		names = append(names, pool.Name)
	}
	m.Output["osd pool ls --format json"] = string(mustEncodeNames(names))
	m.Output["osd crush rule ls --format json"] = string(mustEncodeNames(slices.Collect(maps.Values(m.Rules))))
	code, output, err := m.cephStateFake.Exec(ctx, args, opts...)
	if code == 0 && err == nil {
		words := clustertest.ModuleArgs(args)
		switch {
		case len(words) >= 5 && slices.Equal(words[:4], []string{"osd", "crush", "rule", "create-replicated"}):
			m.Rules[len(m.Rules)] = words[4]
		case len(words) >= 8 && slices.Equal(words[:3], []string{"osd", "pool", "create"}):
			for id, name := range m.Rules {
				if name == words[7] {
					m.Pools = append(m.Pools, clustertest.FakePool{ID: len(m.Pools) + 2, Name: words[3], Rule: id})
				}
			}
		}
	}
	return code, output, err
}

func mustEncodeNames(names []string) []byte {
	b, err := json.Marshal(names)
	if err != nil {
		panic(err)
	}
	return b
}

func TestRemoveAfterPartialStartKeepsUnacquiredPools(t *testing.T) {
	for _, tt := range []struct{ name, collision, failure string }{
		{"first pool already exists", "app-metadata", ""},
		{"second pool already exists", "app-data", ""},
		{"additional pool already exists", "extra", ""},
		{"only rule created", "", "osd pool create app-data 8 8 replicated tc-app-data-replicated --autoscale-mode=off"},
		{"created pool failed configuration", "", "osd pool application enable app-data cephfs"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newCephStateFake()
			fstest.Monitors(f.Output, "20.2.6")["fs dump --format json"] = `{"standbys":[],"filesystems":[]}`
			if tt.collision != "" {
				f.AddFixturePool(tt.collision, false)
			}
			f.AddFixturePool("untouched", false)
			f.Rules[12] = "tc-app-data-ec"
			f.Profiles = append(f.Profiles, "tc-app-data-ec")
			before := f.Snapshot()
			if tt.failure != "" {
				f.FailNext(tt.failure, 1)
			}
			cluster := poolFixtureCluster(poolSetupModel{f}, 3)
			app, err := Start(t.Context(), cluster, Config{Name: "app", AdditionalDataPools: []ceph.PoolConfig{{Name: "extra"}, {Name: "untouched"}}})
			if app == nil || err == nil {
				t.Fatalf("Start = %v, %v", app, err)
			}
			if tt.collision != "" && !strings.Contains(err.Error(), tt.collision+`" already exists`) {
				t.Fatal(err)
			}
			if tt.failure != "" && !strings.Contains(err.Error(), "injected command failure") {
				t.Fatal(err)
			}
			if err := app.Remove(t.Context()); err != nil {
				t.Fatal(err)
			}
			if after := f.Snapshot(); before != after {
				t.Fatalf("Remove changed prior state or left setup resources:\nbefore %s\nafter %s", before, after)
			}
		})
	}
}

func TestRemoveRefusesUnconfirmedPartialPoolIdentity(t *testing.T) {
	f := newCephStateFake()
	fstest.Monitors(f.Output, "20.2.6")["fs dump --format json"] = `{"standbys":[],"filesystems":[]}`
	f.FailNext("osd pool application enable app-metadata cephfs", 1)
	f.FailNext("osd pool ls detail --format json", 1)
	cluster := poolFixtureCluster(poolSetupModel{f}, 3)
	app, err := Start(t.Context(), cluster, Config{Name: "app"})
	if err == nil || app == nil || !f.HasPool("app-metadata") {
		t.Fatalf("Start = %v, %v, state %s", app, err, f)
	}
	before := f.Snapshot()
	if err := app.Remove(t.Context()); err == nil || !strings.Contains(err.Error(), "unconfirmed native ID") {
		t.Fatalf("Remove = %v", err)
	}
	if f.Snapshot() != before {
		t.Fatalf("Remove changed the unconfirmed pool: %s", f)
	}
}

func TestRemovalRefusesUnconfirmedFilesystemBeforeShutdown(t *testing.T) {
	cluster, model := cephFSRemovalCluster(t, true)
	fs := ownedFilesystem(t, cluster, "app")
	fs.base().ReplaceNative(nil)
	before := model.Snapshot()
	if err := fs.Remove(t.Context()); err == nil || !strings.Contains(err.Error(), "unconfirmed") {
		t.Fatalf("Remove = %v", err)
	}
	if model.Snapshot() != before {
		t.Fatal("uncertain cleanup mutated native state")
	}
	for _, call := range model.Calls {
		if len(call) > 1 && call[0] == "fs" && (call[1] == "set" || call[1] == "rm") {
			t.Fatalf("dispatched %v", call)
		}
	}
}

// filesystemSetupModel publishes an FSMap and pool IDs when fs new applies.
type filesystemSetupModel struct{ poolSetupModel }

func (m filesystemSetupModel) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	code, out, err := m.poolSetupModel.Exec(ctx, args, opts...)
	words := clustertest.ModuleArgs(args)
	if code == 0 && err == nil && len(words) > 4 && words[0] == "fs" && words[1] == "new" {
		m.Filesystems = []clustertest.FakeFilesystem{{Name: words[2], Metadata: words[3], Data: []string{words[4]}}}
		ids := map[string]int{}
		for _, pool := range m.Pools {
			ids[pool.Name] = pool.ID
		}
		m.Output["fs dump --format json"] = fmt.Sprintf(`{"standbys":[],"filesystems":[{"id":41,"mdsmap":{"fs_name":"%s","metadata_pool":%d,"data_pools":[%d]}}]}`, words[2], ids[words[3]], ids[words[4]])
		m.Output["fs get app --format json"] = shutdownMap(41, 0, `{}`)
	}
	return code, out, err
}

func TestPartialStartWithCapturedFilesystemCanBeRemoved(t *testing.T) {
	model := newCephStateFake()
	fstest.Monitors(model.Output, "20.2.6")["fs dump --format json"] = `{"standbys":[],"filesystems":[]}`
	model.FailNext("fs set app allow_standby_replay false", 1)
	cluster := poolFixtureCluster(filesystemSetupModel{poolSetupModel{model}}, 3)
	fs, err := Start(t.Context(), cluster, Config{Name: "app"})
	if err == nil || fs == nil || fs.base().Native() == nil {
		t.Fatalf("partial Start=%v, %v", fs, err)
	}
	if err := fs.Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(model.Filesystems) != 0 || model.HasPool("app-metadata") || model.HasPool("app-data") || model.HasRule("tc-app-metadata-replicated") || model.HasRule("tc-app-data-replicated") {
		t.Fatal("original partial resources remain", model)
	}
}
