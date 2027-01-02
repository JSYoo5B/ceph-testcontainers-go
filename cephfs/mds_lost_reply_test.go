package cephfs

import (
	"context"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// failingCLI fails every command listed in fail and sends the others to the
// wrapped fixture. The wrapped fixture sees the failed ones too, as a cluster
// does when only the reply is lost.
type failingCLI struct {
	*poolFixtureContainer
	fail []string
}

func (c *failingCLI) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	code, out, err := c.poolFixtureContainer.Exec(ctx, args, opts...)
	if slices.Contains(c.fail, strings.Join(clustertest.ModuleArgs(args), " ")) {
		return 1, strings.NewReader(""), err
	}
	return code, out, err
}

const (
	replayOff = "fs set tenant allow_standby_replay false"
	replayOn  = "fs set tenant allow_standby_replay true"
)

// replayScaleFixture is a ready filesystem with one active MDS and its replay
// follower. The native map never changes, so a scale to one active and one
// standby finds nothing else to do.
func replayScaleFixture(t *testing.T) (*Filesystem, *failingCLI) {
	t.Helper()
	pool := `{"pool_id":%,"pool_name":"NAME","type":1,"size":2,"min_size":1,"pg_num":8,"crush_rule":0,"pg_autoscale_mode":"off","erasure_code_profile":"","flags_names":"","quota_max_bytes":0,"quota_max_objects":0}`
	control := &failingCLI{poolFixtureContainer: &poolFixtureContainer{Output: map[string]string{
		"fs dump --format json": `{"standbys":[],"filesystems":[{"id":7,"mdsmap":{"fs_name":"tenant","max_mds":1,"metadata_pool":1,"data_pools":[2],"info":{
"gid_20":{"name":"tenant-0","gid":20,"rank":0,"state":"up:active","join_fscid":7},
"gid_21":{"name":"tenant-1","gid":21,"rank":0,"state":"up:standby-replay","join_fscid":7}}}}]}`,
		"osd pool ls detail --format json": "[" + strings.NewReplacer("%", "1", "NAME", "metadata").Replace(pool) + "," + strings.NewReplacer("%", "2", "NAME", "data").Replace(pool) + "]",
	}}}
	cluster := poolFixtureCluster(control, 2)
	first := &mdsScaleFixtureContainer{id: "first", control: control.poolFixtureContainer}
	second := &mdsScaleFixtureContainer{id: "second", control: control.poolFixtureContainer}
	fs := newFilesystem(cluster, Config{Name: "tenant", MetadataPool: ceph.PoolConfig{Name: "metadata"}, DataPool: ceph.PoolConfig{Name: "data"}, ActiveMDS: 1, StandbyMDS: 1, StandbyReplay: true}, nil)
	fs.Container = first
	fs.base().ReplaceNative(&fsbase.NativeIdentity{ID: 7, MetadataPool: 1, DefaultPool: 2})
	fs.mds.roster = mdsRoster{nextIndex: 2, daemons: []*MDS{{Container: first, ID: "tenant-0", FilesystemName: "tenant"}, {Container: second, ID: "tenant-1", FilesystemName: "tenant"}}}
	filesystems(cluster).byName = map[string]*Filesystem{"tenant": fs}
	setServices(cluster, map[string]testcontainers.Container{"mds.tenant-0": first, "mds.tenant-1": second})
	return fs, control
}

func replayCalls(control *failingCLI) []string {
	var calls []string
	for _, call := range control.Calls {
		if text := strings.Join(call, " "); text == replayOff || text == replayOn {
			calls = append(calls, text)
		}
	}
	return calls
}

// The MON may have applied a pause whose reply was lost, so a scale that fails
// there still turns standby replay back on.
func TestScaleRestoresStandbyReplayAfterALostPauseReply(t *testing.T) {
	fs, control := replayScaleFixture(t)
	control.fail = []string{replayOff}
	if err := fs.ScaleMDS(t.Context(), 2, 1); err == nil || !strings.Contains(err.Error(), "prepare replay followers for rank growth") {
		t.Fatalf("ScaleMDS error = %v", err)
	}
	if calls := replayCalls(control); !slices.Equal(calls, []string{replayOff, replayOn}) {
		t.Fatalf("standby replay commands = %q", calls)
	}
	control.fail, control.Calls = nil, nil
	if err := fs.ScaleMDS(t.Context(), 1, 1); err != nil {
		t.Fatal(err)
	}
	if calls := replayCalls(control); len(calls) != 0 {
		t.Fatalf("a restored preference was set again: %q", calls)
	}
}

// A restore that failed too is retried by the next scale, even one that adds
// no rank.
func TestScaleRetriesAFailedStandbyReplayRestore(t *testing.T) {
	fs, control := replayScaleFixture(t)
	control.fail = []string{replayOff, replayOn}
	if err := fs.ScaleMDS(t.Context(), 2, 1); err == nil || !strings.Contains(err.Error(), "restore cephfs standby replay") {
		t.Fatalf("ScaleMDS error = %v", err)
	}
	control.fail, control.Calls = nil, nil
	for range 2 {
		if err := fs.ScaleMDS(t.Context(), 1, 1); err != nil {
			t.Fatal(err)
		}
	}
	if calls := replayCalls(control); !slices.Equal(calls, []string{replayOn}) {
		t.Fatalf("standby replay commands = %q", calls)
	}
}

// The MON may have created a key whose reply was lost. Every kind of start
// keeps its name, so removing the filesystem deletes it.
func TestLostKeyCreationReplyIsCleanedUp(t *testing.T) {
	for _, mode := range []string{"ordinary", "initial", "replacement"} {
		t.Run(mode, func(t *testing.T) {
			var fs *Filesystem
			var err error
			var calls *[]string
			name := "cold-target-0"
			if mode == "replacement" {
				r := newReplacementMDSFixture(t)
				fs, name, calls = r.fs, "target-1", &r.n.calls
				r.n.fail = "auth get-or-create mds.target-1" + startMDSCaps
				_, err = r.add(t.Context())
			} else {
				cold, n := coldMDSTestConstruct(t, false)
				fs, calls = cold, &n.calls
				if mode == "ordinary" {
					fs.mds.coldMDS = nil
				}
				n.fail = "auth get-or-create mds.cold-target-0" + startMDSCaps
				_, err = fs.fleet().startMDSWithAdmission(t.Context(), startMDSNever(t), MDSOptions{}, nil, nil)
			}
			if err == nil || !fs.mds.credentials[name] {
				t.Fatalf("lost reply dropped the key of mds.%s: error=%v keys=%v", name, err, fs.mds.credentials)
			}
			if err := fs.fleet().removeAll(t.Context()); err != nil {
				t.Fatal(err)
			}
			if !slices.Contains(*calls, "auth del mds."+name) {
				t.Fatalf("the removal left the key of mds.%s: %q", name, *calls)
			}
		})
	}
}

// A daemon uses a key that the test created before, but neither the retirement
// of the daemon nor the removal of its filesystem deletes that key.
func TestExistingMDSKeyIsNeverDeleted(t *testing.T) {
	const list = "auth ls --format json"
	for _, existing := range []bool{false, true} {
		fs, control := replayScaleFixture(t)
		fs.mds.roster.nextIndex = 2
		control.Output[list] = `{"auth_dump":[{"entity":"client.admin"}]}`
		if existing {
			control.Output[list] = `{"auth_dump":[{"entity":"client.admin"},{"entity":"mds.tenant-2"}]}`
		}
		third := &mdsScaleFixtureContainer{id: "third", control: control.poolFixtureContainer}
		_, err := fs.fleet().startMDSWithAdmission(t.Context(), func(context.Context, string, string, ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
			return third, nil
		}, MDSOptions{}, nil, nil)
		if err != nil || fs.mds.credentials["tenant-2"] == existing {
			t.Fatalf("existing=%t: error=%v keys=%v", existing, err, fs.mds.credentials)
		}
		if err := fs.fleet().removeAll(t.Context()); err != nil {
			t.Fatal(err)
		}
		deleted := slices.ContainsFunc(control.Calls, func(call []string) bool {
			return slices.Equal(call, []string{"auth", "del", "mds.tenant-2"})
		})
		if deleted == existing {
			t.Fatalf("existing=%t: key deleted=%t", existing, deleted)
		}
	}
}

func TestRetirementKeepsAnExistingMDSKey(t *testing.T) {
	fs, control := replayScaleFixture(t)
	retired := fs.mds.roster.daemons[1].Container.(*mdsScaleFixtureContainer)
	retired.afterStop = `{"standbys":[],"filesystems":[{"id":7,"mdsmap":{"fs_name":"tenant","max_mds":1,"metadata_pool":1,"data_pools":[2],"info":{"gid_20":{"name":"tenant-0","gid":20,"rank":0,"state":"up:active","join_fscid":7}}}}]}`
	if err := fs.ScaleMDS(t.Context(), 1, 0); err != nil {
		t.Fatal(err)
	}
	if retired.removes != 1 || len(fs.MDSs()) != 1 {
		t.Fatal("the surplus daemon was not retired")
	}
	for _, call := range control.Calls {
		if slices.Contains(call, "del") {
			t.Fatalf("retirement deleted a key it did not create: %q", call)
		}
	}
}

// An unreadable key list cannot tell whose key it is, so the start creates
// nothing.
func TestMDSStartRefusesAnUnreadableKeyList(t *testing.T) {
	fs, control := replayScaleFixture(t)
	control.fail = []string{"auth ls --format json"}
	_, err := fs.fleet().startMDSWithAdmission(t.Context(), startMDSNever(t), MDSOptions{}, nil, nil)
	if err == nil || len(fs.mds.credentials) != 0 {
		t.Fatalf("error=%v keys=%v", err, fs.mds.credentials)
	}
	for _, call := range control.Calls {
		if slices.Contains(call, "get-or-create") {
			t.Fatalf("a key was created: %q", call)
		}
	}
}
