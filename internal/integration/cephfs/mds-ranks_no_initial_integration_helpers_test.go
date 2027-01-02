package cephfs_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/google/uuid"
	"github.com/moby/moby/api/types/container"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func testNoInitialMDS(t *testing.T, host bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	opts = append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(2)))
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	oracle := harness.NewNoInitialOSDOracle(t, ctx)
	cluster, err := ceph.Run(ctx, image, opts...)
	harness.NoInitialOSDCleanup(t, cluster) // Install partial ownership cleanup before checking error.
	coldMDSFailureLogs(t, cluster)          // LIFO: preserve native startup grounds before cluster removal.
	if err != nil {
		t.Fatal(err)
	}
	if !harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityCephFSStandbyIsolation) {
		testSingleFilesystemMDS(t, ctx, cluster)
		return
	}
	q, err := harness.ObserveCluster(cluster).QuorumStatus(ctx)
	if err != nil {
		t.Fatal(err)
	}
	fsid, err := uuid.Parse(q.MonMap.FSID)
	if err != nil || fsid == uuid.Nil || fsid.String() != q.MonMap.FSID {
		t.Fatal("original cluster FSID unavailable")
	}
	client, err := testcontainers.Run(ctx, harness.NativeClientImage(t, image), cluster.WithClient(), ceph.WithIdleEntrypoint(), testcontainers.WithWaitStrategy(wait.ForExec([]string{"python3", "-c", "import cephfs, rados"})))
	clientTerminated := false
	if client != nil {
		t.Cleanup(func() {
			if clientTerminated {
				return
			}
			cleanup, done := context.WithTimeout(context.Background(), time.Minute)
			defer done()
			if err := client.Terminate(cleanup); err != nil {
				t.Error(err)
			}
		})
	}
	if err != nil {
		t.Fatal("native client setup failed", err)
	}
	pool := func(name string) ceph.PoolConfig {
		return ceph.PoolConfig{Name: name, PGNum: 8, Replicas: 2, MinSize: 1}
	}
	sibling, err := cephfs.Start(ctx, cluster, cephfs.Config{Name: "warm-sibling", MetadataPool: pool("warm-sibling-meta"), DataPool: pool("warm-sibling-data")})
	if err != nil || sibling == nil {
		t.Fatal("ordinary sibling setup failed", err)
	}
	beforeSibling := coldMDSMap(t, ctx, cluster, sibling.FilesystemName, "warm-sibling-0")
	siblingMembers := sibling.MDSs()
	if len(siblingMembers) != 1 || sibling.Container != siblingMembers[0].Container {
		t.Fatal("ordinary sibling compatibility/owned handle differs")
	}
	siblingProcess := coldMDSProcess(t, ctx, oracle, siblingMembers[0])
	siblingNonce, targetNonce := uuid.NewString(), uuid.NewString()
	coldMDSBytes(t, ctx, client, q.MonMap.FSID, sibling, siblingNonce, "seed", sibling.DataPool)
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	coldMDSHealth(t, ctx, cluster, "before-cold-target", "cold-target", true)
	coldMDSResources(t, ctx, oracle, cluster, client, "before-cold-target")
	var customizers atomic.Int32
	target, err := cephfs.Start(ctx, cluster, cephfs.Config{Name: "cold-target", MetadataPool: pool("cold-target-meta"), DataPool: pool("cold-target-data"), AdditionalDataPools: []ceph.PoolConfig{pool("cold-target-extra")}, NoInitialMDS: true}, testcontainers.CustomizeRequestOption(func(*testcontainers.GenericContainerRequest) error { customizers.Add(1); return nil }))
	if err != nil || target == nil {
		t.Fatal("cold target construction failed", err)
	}
	beforeTarget := coldMDSMap(t, ctx, cluster, target.FilesystemName, "")
	if target.Container != nil || len(target.MDSs()) != 0 || customizers.Load() != 0 || len(clusteraccess.ServiceContainers(t, cluster)) != 1 {
		t.Fatal("cold target launched or customized an MDS")
	}
	identities := map[string]int64{}
	for _, fs := range []*cephfs.Filesystem{sibling, target} {
		for _, name := range append([]string{fs.MetadataPool, fs.DataPool}, fs.AdditionalDataPools...) {
			p, err := harness.PoolHandle(t, ctx, cluster, name).Status(ctx)
			if err != nil || p.ID < 0 || p.Size != 2 || p.MinSize != 1 {
				t.Fatal("original replicated FS pool identity unavailable", err)
			}
			identities[name] = p.ID
		}
	}
	if beforeTarget.metadata != identities[target.MetadataPool] || !slices.Equal(beforeTarget.data, []int64{identities[target.DataPool], identities["cold-target-extra"]}) || beforeSibling.metadata != identities[sibling.MetadataPool] || !slices.Equal(beforeSibling.data, []int64{identities[sibling.DataPool]}) {
		t.Fatal("native FSMap does not retain exact original pool attachments")
	}
	recheck := func(cold bool) {
		t.Helper()
		expectedID := "cold-target-0"
		if cold {
			expectedID = ""
		}
		current := coldMDSMap(t, ctx, cluster, target.FilesystemName, expectedID)
		if current.id != beforeTarget.id || current.metadata != beforeTarget.metadata || !slices.Equal(current.data, beforeTarget.data) {
			t.Fatal("first start replaced original FS/pools/attachments")
		}
		other := coldMDSMap(t, ctx, cluster, sibling.FilesystemName, "warm-sibling-0")
		if other.id != beforeSibling.id || other.metadata != beforeSibling.metadata || !slices.Equal(other.data, beforeSibling.data) || other.active != beforeSibling.active || coldMDSProcess(t, ctx, oracle, siblingMembers[0]) != siblingProcess {
			t.Fatal("cold target affected original ordinary sibling")
		}
		for name, id := range identities {
			p, err := harness.PoolHandle(t, ctx, cluster, name).Status(ctx)
			if err != nil || p.ID != id || p.Size != 2 || p.MinSize != 1 {
				t.Fatal("original FS pool changed", err)
			}
		}
		currentQuorum, err := harness.ObserveCluster(cluster).QuorumStatus(ctx)
		if err != nil || currentQuorum.MonMap.FSID != q.MonMap.FSID {
			t.Fatal("original cluster changed", err)
		}
	}
	coldMDSAuth(t, ctx, cluster, []string{"mds.warm-sibling-0"})
	coldMDSResources(t, ctx, oracle, cluster, client, "cold-target")
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	coldMDSHealth(t, ctx, cluster, "cold-target", "cold-target", false)
	short, stop := context.WithTimeout(ctx, 5*time.Second)
	err = coldMDSWaitReadyChannel(t, short, target)
	stop()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("cold WaitReady implied client readiness or lost caller deadline", err)
	}
	t.Logf("GO_WAIT_CHANNEL filesystem=%s outcome=deadline result_count=1 channel_closed=true worker_joined=true", target.FilesystemName)
	coldMDSAvailability(t, ctx, client, target.FilesystemName)
	coldMDSBytes(t, ctx, client, q.MonMap.FSID, sibling, siblingNonce, "verify", sibling.DataPool)
	recheck(true)
	coldMDSAuth(t, ctx, cluster, []string{"mds.warm-sibling-0"})
	coldMDSResources(t, ctx, oracle, cluster, client, "after-cold-client")
	if customizers.Load() != 0 || target.Container != nil || len(target.MDSs()) != 0 {
		t.Fatal("read-only cold observation launched first worker")
	}
	t.Logf("NO_INITIAL_MDS_ZERO fsid=%s filesystem=%s fscid=%d metadata_pool_id=%d data_pool_ids=%v max_mds=1 owned_mds=0 customizers=0", q.MonMap.FSID, target.FilesystemName, beforeTarget.id, beforeTarget.metadata, beforeTarget.data)
	if err := target.ScaleMDS(ctx, 1, 0); err != nil {
		t.Fatal("first explicit cold ScaleMDS failed", err)
	}
	if err := coldMDSWaitReadyChannel(t, ctx, target); err != nil {
		t.Fatal(err)
	}
	members := target.MDSs()
	if len(members) != 1 || members[0].DaemonName != "cold-target-0" || members[0].FilesystemName != target.FilesystemName || target.Container != members[0].Container || customizers.Load() != 1 {
		t.Fatal("first ScaleMDS lost original handle/customizer/daemon ownership")
	}
	live := coldMDSMap(t, ctx, cluster, target.FilesystemName, members[0].DaemonName)
	process := coldMDSProcess(t, ctx, oracle, members[0])
	reported, err := target.MDSStatus(ctx)
	if result, err := evaluateMDSs(reported, err, expect.MDSs{
		FilesystemID: beforeTarget.id, MaxMDS: 1, Owned: true, Exact: true,
		Ranks:   []expect.MDSRank{{Rank: 0, Name: live.active.name, GID: live.active.gid}},
		Standby: &expect.MDSStandbys{}, StandbyReplay: &expect.MDSStandbys{},
	}); err != nil || !result.Matched {
		t.Fatal("public first rank does not match strict original native FSMap:", result, err)
	}
	// This consumer-side query uses the live parent after the wait worker joined.
	t.Logf("GO_WAIT_CHANNEL filesystem=%s outcome=success result_count=1 channel_closed=true worker_joined=true consumer_reentered=true", target.FilesystemName)
	coldMDSAuth(t, ctx, cluster, []string{"mds.cold-target-0", "mds.warm-sibling-0"})
	coldMDSResources(t, ctx, oracle, cluster, client, "after-first-scale")
	t.Logf("NO_INITIAL_MDS_ACTIVE fsid=%s filesystem=%s fscid=%d rank=0 gid=%d name=%s cid=%s started_at=%s pid=%d customizers=%d", q.MonMap.FSID, target.FilesystemName, live.id, live.active.gid, live.active.name, members[0].GetContainerID(), process.startedAt, process.pid, customizers.Load())
	coldMDSBytes(t, ctx, client, q.MonMap.FSID, target, targetNonce, "seed", "cold-target-extra")
	coldMDSBytes(t, ctx, client, q.MonMap.FSID, target, targetNonce, "verify", "cold-target-extra")
	coldMDSBytes(t, ctx, client, q.MonMap.FSID, sibling, siblingNonce, "verify", sibling.DataPool)
	recheck(false)
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(cluster).WaitForQuorum(ctx); err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(cluster).WaitForPGClean(ctx); err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(cluster).WaitMGRModuleReady(ctx, "rbd_support"); err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(cluster).WaitMGRModuleReady(ctx, "volumes"); err != nil {
		t.Fatal(err)
	}
	t.Logf("GO_WAIT_READINESS fsid=%s quorum=true pg_clean=true rbd_support=true volumes=true", q.MonMap.FSID)
	coldMDSHealth(t, ctx, cluster, "after-first-scale", "cold-target", true)
	cleanup, done := context.WithTimeout(context.Background(), 3*time.Minute)
	defer done()
	if err := client.Terminate(cleanup); err != nil {
		t.Fatal(err)
	}
	clientTerminated = true
	if err := cluster.Terminate(cleanup); err != nil {
		t.Fatal(err)
	}
	oracle.AssertRemoved(t, cleanup)
	t.Logf("NO_INITIAL_MDS_COMPLETE fsid=%s target_fscid=%d sibling_fscid=%d first_gid=%d owned_mds=1 customizers=1", q.MonMap.FSID, beforeTarget.id, beforeSibling.id, live.active.gid)
}

// coldMDSWaitReadyChannel carries one terminal error to one caller. It does not
// change WaitReady's predicate, create a library worker, or broadcast progress.
func coldMDSWaitReadyChannel(t *testing.T, ctx context.Context, fs *cephfs.Filesystem) error {
	t.Helper()
	waitCtx, cancel := context.WithCancel(ctx)
	resultCh := make(chan error, 1)
	var results <-chan error = resultCh
	joined := make(chan struct{})
	// Install before launch; LIFO joins this worker before earlier fixture cleanup.
	t.Cleanup(func() {
		cancel()
		<-joined
	})
	go func() {
		defer close(joined)
		outcomeErr := fs.WaitReady(waitCtx)
		resultCh <- outcomeErr
		close(resultCh)
	}()
	var outcomeErr error
	var open bool
	select {
	case outcomeErr, open = <-results:
	case <-waitCtx.Done():
		cancel()
		<-joined
		outcomeErr, open = <-results
	}
	cancel()
	<-joined
	if !open {
		t.Fatal("WaitReady channel closed without its terminal result")
	}
	if _, open := <-results; open {
		t.Fatal("WaitReady channel sent more than one terminal result")
	}
	return outcomeErr // Keep the actual error; cleanup cancellation is not its cause.
}

// Returned native daemon logs preserve loader/module/startup grounds on failure.
// This reads existing logs only; it never queries auth dumps or keyring files.
func coldMDSFailureLogs(t *testing.T, cluster *ceph.Container) {
	if cluster == nil {
		return
	}
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		containers := []testcontainers.Container{}
		for _, mon := range clusteraccess.Monitors(t, cluster) {
			containers = append(containers, mon.Container)
		}
		for _, mgr := range clusteraccess.Managers(t, cluster) {
			containers = append(containers, mgr.Container)
		}
		for _, osd := range clusteraccess.OSDs(t, cluster) {
			containers = append(containers, osd.Container)
		}
		serviceCtx, cancelServices := context.WithTimeout(context.Background(), 5*time.Second)
		services, inventoryErr := harness.ObserveCluster(cluster).ServiceContainers(serviceCtx)
		cancelServices()
		if inventoryErr != nil {
			t.Logf("service inventory unavailable: %v", inventoryErr)
		}
		containers = append(containers, services...)
		seen := map[string]bool{}
		for _, ctr := range containers {
			if ctr == nil || seen[ctr.GetContainerID()] {
				continue
			}
			seen[ctr.GetContainerID()] = true
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			logs, err := ctr.Logs(ctx)
			if err != nil {
				t.Logf("NO_INITIAL_MDS_FAILURE_LOG cid=%s unavailable=%v", ctr.GetContainerID(), err)
			} else {
				data, readErr := io.ReadAll(io.LimitReader(logs, 2<<20))
				_ = logs.Close()
				t.Logf("NO_INITIAL_MDS_FAILURE_LOG cid=%s read_error=%v\n%s", ctr.GetContainerID(), readErr, data)
			}
			cancel()
		}
	})
}

type coldMDSInfo struct {
	Name  *string `json:"name"`
	GID   *uint64 `json:"gid"`
	Rank  *int    `json:"rank"`
	State *string `json:"state"`
	Join  *int64  `json:"join_fscid"`
}

type coldMDSActive struct {
	name string
	gid  uint64
}

type coldMDSScope struct {
	id, metadata int64
	data         []int64
	active       coldMDSActive
}

func coldMDSMap(t *testing.T, parent context.Context, cluster *ceph.Container, name, activeID string) coldMDSScope {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	data, err := cluster.Ceph(ctx, "fs", "dump", "--format", "json")
	if err != nil {
		t.Fatalf("ceph fs dump: %v", err)
	}
	var native struct {
		Standbys    *[]coldMDSInfo `json:"standbys"`
		Filesystems *[]struct {
			ID  *int64 `json:"id"`
			Map *struct {
				Name     *string                 `json:"fs_name"`
				Max      *int                    `json:"max_mds"`
				Wanted   *int                    `json:"standby_count_wanted"`
				Metadata *int64                  `json:"metadata_pool"`
				Data     *[]int64                `json:"data_pools"`
				In       *[]int                  `json:"in"`
				Up       *map[string]uint64      `json:"up"`
				Info     *map[string]coldMDSInfo `json:"info"`
				Failed   *[]int                  `json:"failed"`
				Damaged  *[]int                  `json:"damaged"`
				Stopped  *[]int                  `json:"stopped"`
				Flags    *struct {
					Replay   *bool `json:"allow_standby_replay"`
					Refuse   *bool `json:"refuse_standby_for_another_fs"`
					Joinable *bool `json:"joinable"`
				} `json:"flags_state"`
			} `json:"mdsmap"`
		} `json:"filesystems"`
	}
	if json.Unmarshal(data, &native) != nil || native.Standbys == nil || native.Filesystems == nil || len(*native.Standbys) != 0 {
		t.Fatal("strict fresh FSMap/global standby absence unavailable")
	}
	names, ids, gids, daemonNames := map[string]bool{}, map[int64]bool{}, map[uint64]bool{}, map[string]bool{}
	var selected coldMDSScope
	found := 0
	for _, fs := range *native.Filesystems {
		m := fs.Map
		if fs.ID == nil || *fs.ID <= 0 || m == nil || m.Name == nil || *m.Name == "" || names[*m.Name] || ids[*fs.ID] || m.Max == nil || m.Wanted == nil || m.Metadata == nil || *m.Metadata < 0 || m.Data == nil || len(*m.Data) == 0 || m.In == nil || m.Up == nil || m.Info == nil || m.Failed == nil || m.Damaged == nil || m.Stopped == nil || m.Flags == nil || m.Flags.Replay == nil || m.Flags.Refuse == nil || m.Flags.Joinable == nil || *m.Max != 1 || *m.Wanted != 0 || *m.Flags.Replay || !*m.Flags.Refuse || !*m.Flags.Joinable || len(*m.Failed)+len(*m.Damaged)+len(*m.Stopped) != 0 {
			t.Fatal("strict original FS identity/policy/rank arrays unavailable")
		}
		names[*m.Name], ids[*fs.ID] = true, true
		for key, info := range *m.Info {
			if info.Name == nil || *info.Name == "" || info.GID == nil || *info.GID == 0 || info.Rank == nil || *info.Rank != 0 || info.State == nil || *info.State != "up:active" || info.Join == nil || *info.Join != *fs.ID || key != "gid_"+strconv.FormatUint(*info.GID, 10) || gids[*info.GID] || daemonNames[*info.Name] {
				t.Fatal("strict FSMap native worker identity/state/affinity unavailable")
			}
			gids[*info.GID], daemonNames[*info.Name] = true, true
		}
		if *m.Name != name {
			continue
		}
		found++
		selected = coldMDSScope{id: *fs.ID, metadata: *m.Metadata, data: slices.Clone(*m.Data)}
		if activeID == "" {
			if len(*m.Info) != 0 || len(*m.Up) != 0 || len(*m.In) != 0 {
				t.Fatal("cold original FS has active/replay/assigned native worker")
			}
		} else {
			if len(*m.Info) != 1 || len(*m.Up) != 1 || !slices.Equal(*m.In, []int{0}) {
				t.Fatal("first original FS rank is not exact active rank zero")
			}
			for _, info := range *m.Info {
				if *info.Name != activeID || (*m.Up)["mds_0"] != *info.GID {
					t.Fatal("native active GID/name/rank differs from original owner")
				}
				selected.active = coldMDSActive{*info.Name, *info.GID}
			}
		}
	}
	if found != 1 {
		t.Fatal("original filesystem missing/ambiguous")
	}
	t.Logf("NO_INITIAL_MDS_MAP filesystem=%s fscid=%d metadata_pool_id=%d data_pool_ids=%v active_name=%s active_gid=%d", name, selected.id, selected.metadata, selected.data, selected.active.name, selected.active.gid)
	return selected
}

func coldMDSAuth(t *testing.T, parent context.Context, cluster *ceph.Container, want []string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	data, err := cluster.Ceph(ctx, "auth", "ls", "--format", "json")
	if err != nil {
		t.Fatal("native MDS auth listing unavailable", ctx.Err())
	}
	var native struct {
		Entries *[]struct {
			Entity *string `json:"entity"`
		} `json:"auth_dump"`
	}
	if json.Unmarshal(data, &native) != nil || native.Entries == nil {
		t.Fatal("native auth entity schema unavailable")
	}
	names, seen := []string{}, map[string]bool{}
	for _, entry := range *native.Entries {
		if entry.Entity == nil || *entry.Entity == "" || seen[*entry.Entity] {
			t.Fatal("native auth entity missing/duplicated")
		}
		seen[*entry.Entity] = true
		if strings.HasPrefix(*entry.Entity, "mds.") {
			names = append(names, *entry.Entity)
		}
	}
	slices.Sort(names)
	if !slices.Equal(names, want) {
		t.Fatal("native MDS auth entity names differ from exact owned set")
	}
	// Key-bearing JSON is private input and never emitted, including error chains.
	t.Logf("NO_INITIAL_MDS_AUTH entities=%v count=%d", names, len(names))
}

type coldMDSTask struct {
	startedAt string
	pid       int
}

// requireOriginalEngine fails unless the Docker engine of o still answers.
func requireOriginalEngine(t *testing.T, ctx context.Context, o *harness.NoInitialOSDOracle, when string) {
	t.Helper()
	info, err := o.Client.Info(ctx, mobycl.InfoOptions{})
	if err != nil {
		t.Fatalf("read the Docker engine %s: %v", when, err)
	}
	if info.Info.ID != o.Engine {
		t.Fatalf("the Docker engine %s is %s, want %s", when, info.Info.ID, o.Engine)
	}
}

// inspectOriginal inspects the container with the full ID cid, which has a
// configuration and a state.
func inspectOriginal(t *testing.T, ctx context.Context, o *harness.NoInitialOSDOracle, what, cid string) container.InspectResponse {
	t.Helper()
	if len(cid) != 64 || strings.Trim(cid, "0123456789abcdef") != "" {
		t.Fatalf("%s has the container ID %q, want 64 hexadecimal digits", what, cid)
	}
	raw, err := o.Client.ContainerInspect(ctx, cid, mobycl.ContainerInspectOptions{})
	if err != nil {
		t.Fatalf("inspect %s %s: %v", what, cid, err)
	}
	if raw.Container.ID != cid || raw.Container.Config == nil || raw.Container.State == nil {
		t.Fatalf("the inspection of %s %s is of %q, with configuration %t and state %t", what, cid, raw.Container.ID, raw.Container.Config != nil, raw.Container.State != nil)
	}
	return raw.Container
}

func coldMDSProcess(t *testing.T, parent context.Context, o *harness.NoInitialOSDOracle, mds *cephfs.MDS) coldMDSTask {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	requireOriginalEngine(t, ctx, o, "before the process check")
	raw := inspectOriginal(t, ctx, o, "the MDS "+mds.DaemonName, mds.GetContainerID())
	s := raw.State
	start, err := time.Parse(time.RFC3339Nano, s.StartedAt)
	if err != nil || start.IsZero() || !s.Running || s.Paused || s.Restarting || s.Dead || s.Status != "running" || s.Pid <= 0 || s.Error != "" || !slices.Equal(raw.Config.Entrypoint, []string{"/bin/sh", "/tc/mds.sh"}) || !slices.Contains(raw.Config.Env, "CEPH_MDS_ID="+mds.DaemonName) || !slices.Contains(raw.Config.Env, "CEPH_FILESYSTEM="+mds.FilesystemName) {
		t.Fatalf("the MDS %s does not run as it was started (start time error %v): state %+v, entrypoint %q", mds.DaemonName, err, *s, raw.Config.Entrypoint)
	}
	actual, err := mds.State(ctx)
	if err != nil || actual == nil {
		t.Fatalf("State of the MDS %s: %+v, %v", mds.DaemonName, actual, err)
	}
	if actual.StartedAt != s.StartedAt || actual.Pid != s.Pid || !actual.Running {
		t.Fatalf("State of the MDS %s is %+v, the inspection shows %+v", mds.DaemonName, *actual, *s)
	}
	requireOriginalEngine(t, ctx, o, "after the process check")
	return coldMDSTask{s.StartedAt, s.Pid}
}

func coldMDSResources(t *testing.T, parent context.Context, o *harness.NoInitialOSDOracle, cluster *ceph.Container, client testcontainers.Container, phase string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	requireOriginalEngine(t, ctx, o, "before the resource check")
	expected := map[string]string{}
	add := func(c testcontainers.Container, role string) {
		if c == nil {
			t.Fatalf("the fixture returned no %s container", role)
		}
		if id := c.GetContainerID(); len(id) != 64 || expected[id] != "" {
			t.Fatalf("the %s container %q has no full ID or is also the %q container", role, id, expected[id])
		}
		expected[c.GetContainerID()] = role
	}
	add(clusteraccess.ControlContainer(t, cluster), "mon")
	for _, mgr := range clusteraccess.Managers(t, cluster) {
		add(mgr.Container, "mgr")
	}
	for _, osd := range clusteraccess.OSDs(t, cluster) {
		add(osd.Container, "osd")
	}
	for _, fs := range cephfs.Filesystems(cluster) {
		for _, mds := range fs.MDSs() {
			add(mds.Container, "mds")
		}
	}
	add(client, "client")
	session := inspectOriginal(t, ctx, o, "the MON", cluster.GetContainerID()).Config.Labels["org.testcontainers.sessionId"]
	if session == "" {
		t.Fatal("the MON container has no session label")
	}
	listed, err := o.Client.ContainerList(ctx, mobycl.ContainerListOptions{All: true})
	if err != nil {
		t.Fatalf("list the containers: %v", err)
	}
	seen, auxiliary := map[string]bool{}, 0
	for _, item := range listed.Items {
		if o.Before[item.ID] {
			continue
		}
		raw := inspectOriginal(t, ctx, o, "the new container", item.ID)
		config, state := raw.Config, raw.State
		if state.Status != "running" || !state.Running || state.Paused || state.Restarting || state.Dead || state.Pid <= 0 || state.Error != "" || config.Labels["org.testcontainers.sessionId"] != session {
			t.Fatalf("the new container %s of session %q is not a plain running container of session %q: %+v", item.ID, config.Labels["org.testcontainers.sessionId"], session, *state)
		}
		role, owned := expected[item.ID]
		if !owned {
			if config.Labels["org.testcontainers.reaper"] != "true" || config.Labels["org.testcontainers.ryuk"] != "true" {
				t.Fatalf("the new container %s of image %s is neither returned by the fixture nor the session reaper", item.ID, config.Image)
			}
			auxiliary++
			if auxiliary > 1 {
				t.Fatalf("%s is another session reaper", item.ID)
			}
			continue
		}
		if err := harness.CheckRoleCommand(role, config); err != nil {
			t.Fatalf("the %s container %s changed: %v", role, item.ID, err)
		}
		seen[item.ID] = true
		if !slices.Contains(o.Owned, item.ID) {
			o.Owned = append(o.Owned, item.ID)
		}
	}
	if len(seen) != len(expected) {
		t.Fatalf("listed %v of the returned containers %v", slices.Collect(maps.Keys(seen)), expected)
	}
	if len(o.Networks) == 0 && !harness.StaticFacts(cluster).UsesHostNetwork {
		n, err := o.Client.NetworkInspect(ctx, harness.StaticFacts(cluster).NetworkName, mobycl.NetworkInspectOptions{})
		if err != nil || n.Network.ID == "" {
			t.Fatalf("inspect the network %s: ID %q, %v", harness.StaticFacts(cluster).NetworkName, n.Network.ID, err)
		}
		o.Networks = append(o.Networks, n.Network.ID)
	}
	requireOriginalEngine(t, ctx, o, "after the resource check")
	t.Logf("NO_INITIAL_MDS_RESOURCES phase=%s engine=%s owned=%d auxiliary=%d", phase, o.Engine, len(expected), auxiliary)
}

func coldMDSBytes(t *testing.T, ctx context.Context, client testcontainers.Container, fsid string, fs *cephfs.Filesystem, nonce, phase, pool string) {
	t.Helper()
	data := harness.TopologyExecOutput(t, ctx, client, "python3", "-c", coldMDSBytesScript, fsid, fs.FilesystemName, "/nonce", nonce, phase, pool)
	var result struct {
		FSID       string `json:"fsid"`
		Filesystem string `json:"filesystem"`
		Phase      string `json:"phase"`
		Pool       string `json:"pool"`
		Bytes      int    `json:"bytes"`
		SHA256     string `json:"sha256"`
	}
	expected := []byte(strings.Repeat(nonce, (128<<10)/len(nonce)+1))[:128<<10]
	// libcephfs logs to stderr around the JSON result.
	if json.Unmarshal([]byte(harness.LastJSONLine(string(data))), &result) != nil || result.FSID != fsid || result.Filesystem != fs.FilesystemName || result.Phase != phase || result.Pool != pool || result.Bytes != len(expected) || result.SHA256 != fmt.Sprintf("%x", sha256.Sum256(expected)) {
		t.Fatalf("fresh userspace CephFS identity/layout/nonce bytes differ: %s", data)
	}
	t.Logf("NO_INITIAL_MDS_BYTES filesystem=%s phase=%s fsid=%s pool=%s bytes=%d sha256=%s client_cid=%s", fs.FilesystemName, phase, fsid, pool, result.Bytes, result.SHA256, client.GetContainerID())
}

func coldMDSAvailability(t *testing.T, ctx context.Context, client testcontainers.Container, name string) {
	t.Helper()
	data := harness.TopologyExecOutput(t, ctx, client, "python3", "-c", coldMDSMountScript, name)
	var result struct {
		Filesystem     string `json:"filesystem"`
		Operation      string `json:"operation"`
		Classification string `json:"classification"`
		Errno          *int   `json:"errno"`
		Prepared       bool   `json:"prepared"`
		Mounted        bool   `json:"mounted"`
		Killed         bool   `json:"killed"`
		ReturnCode     *int   `json:"return_code"`
	}
	if json.Unmarshal(data, &result) != nil || result.Filesystem != name || result.Operation != "mount" || !result.Prepared || result.Mounted || !(result.Classification == "native-availability" && result.Errno != nil && (*result.Errno == 110 || *result.Errno == 112) && !result.Killed && result.ReturnCode != nil && *result.ReturnCode == 0 || result.Classification == "outer-deadline" && result.Errno == nil && result.Killed && result.ReturnCode == nil) {
		t.Fatalf("cold mount was not a classified availability failure; inspect payload/auth separately: %s", data)
	}
	t.Logf("NO_INITIAL_MDS_AVAILABILITY %s", data)
}

// Cold health admits only exact target-absence details from pinned v20.2.4
// MDSMap::get_health_checks; damage/laggy/module/other warnings never pass.
func coldMDSHealth(t *testing.T, parent context.Context, cluster *ceph.Container, phase, target string, wantOK bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 90*time.Second)
	defer cancel()
	for {
		data := harness.TopologyExecOutput(t, ctx, clusteraccess.ControlContainer(t, cluster), "ceph", "--connect-timeout", "5", "health", "detail", "--format", "json")
		var health struct {
			Status *string `json:"status"`
			Checks *map[string]struct {
				Severity *string `json:"severity"`
				Detail   *[]struct {
					Message *string `json:"message"`
				} `json:"detail"`
			} `json:"checks"`
			Mutes *[]json.RawMessage `json:"mutes"`
		}
		if json.Unmarshal(data, &health) != nil || health.Status == nil || health.Checks == nil || health.Mutes == nil || len(*health.Mutes) != 0 || !slices.Contains([]string{"HEALTH_OK", "HEALTH_WARN", "HEALTH_ERR"}, *health.Status) {
			t.Fatalf("ceph health detail is incomplete, unknown or muted: %s", data)
		}
		t.Logf("NO_INITIAL_MDS_HEALTH phase=%s detail=%s", phase, data)
		maxSeverity := "HEALTH_OK"
		for code, check := range *health.Checks {
			if strings.HasPrefix(code, "MGR_MODULE") {
				t.Fatalf("observed required manager module/dependency failure; stop for fixed image-policy classification: %s", data)
			}
			expected, severity := "", "HEALTH_WARN"
			switch code {
			case "MDS_ALL_DOWN":
				expected = "fs " + target + " is offline because no MDS is active for it."
				severity = "HEALTH_ERR"
			case "MDS_UP_LESS_THAN_MAX":
				expected = "fs " + target + " has 0 MDS online, but wants 1"
			case "FS_DEGRADED":
				expected = "fs " + target + " is degraded"
			default:
				t.Fatalf("unexpected native health beyond exact cold target absence: %s", data)
			}
			if check.Severity == nil || *check.Severity != severity || check.Detail == nil || len(*check.Detail) != 1 || (*check.Detail)[0].Message == nil || *(*check.Detail)[0].Message != expected {
				t.Fatalf("cold health cause/severity is not original target absence: %s", data)
			}
			if severity == "HEALTH_ERR" || maxSeverity == "HEALTH_OK" {
				maxSeverity = severity
			}
		}
		if *health.Status != maxSeverity {
			t.Fatal("native health status/checks contradict")
		}
		if !wantOK || *health.Status == "HEALTH_OK" {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("native health did not reach strict OK", ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
	data := harness.TopologyExecOutput(t, ctx, clusteraccess.ControlContainer(t, cluster), "ceph", "--connect-timeout", "5", "mgr", "dump", "--format", "json")
	modules, err := harness.CheckBaselineMGRModules(data)
	if err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(modules.Runnable)
	t.Logf("NO_INITIAL_MDS_MODULES phase=%s active_gid=%d can_run=%s absent_enabled=%v", phase, modules.ActiveGID, encoded, modules.AbsentEnabled)
}

// coldMDSBytesScript writes (seed) or reads (verify) a payload made of nonce in
// directory and checks its data pool.
const coldMDSBytesScript = `import cephfs, hashlib, json, os, rados, sys
fsid, filesystem, directory, nonce, phase, pool = sys.argv[1:]
with rados.Rados(conffile='/etc/ceph/ceph.conf', name='client.admin', conf={'rados_mon_op_timeout':'10'}) as cluster:
    assert cluster.get_fsid() == fsid
fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
fs.conf_set('client_mount_timeout', '15')
fs.conf_set('rados_osd_op_timeout', '10')
fs.mount(filesystem_name=filesystem.encode())
payload = (nonce.encode() * ((128 << 10) // len(nonce) + 1))[:128 << 10]
try:
    if phase == 'seed':
        fs.mkdir(directory, 0o700)
        fs.setxattr(directory, 'ceph.dir.layout.pool', pool.encode(), 0)
        fd = fs.open(directory + '/payload', os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o600)
        try:
            assert fs.write(fd, payload, 0) == len(payload)
            fs.fsync(fd, False)
        finally:
            fs.close(fd)
    else:
        assert phase == 'verify'
    fd = fs.open(directory + '/payload', os.O_RDONLY)
    try:
        actual = fs.read(fd, 0, len(payload) + 1)
        assert actual == payload
    finally:
        fs.close(fd)
    assert fs.getxattr(directory + '/payload', 'ceph.file.layout.pool_name').decode() == pool
    fs.sync_fs()
    print(json.dumps({'fsid': fsid, 'filesystem': filesystem, 'phase': phase, 'pool': pool, 'bytes':len(payload), 'sha256':hashlib.sha256(actual).hexdigest()}))
finally:
    fs.shutdown()
`

// The parent Python subprocess watchdog kills/waits the native mount child;
// payload import/setup and auth-denied results stay distinct from availability.
const coldMDSMountScript = `import json, subprocess, sys
filesystem = sys.argv[1]
child = r'''import json, sys
name = sys.argv[1]
try:
    import cephfs
    fs = cephfs.LibCephFS(conffile='/etc/ceph/ceph.conf', auth_id='admin')
    fs.conf_set('client_mount_timeout', '8')
    fs.conf_set('rados_mon_op_timeout', '8')
except Exception as error:
    print(json.dumps({'stage':'setup-failure', 'error_class':type(error).__name__}), flush=True)
    sys.exit(42)
print(json.dumps({'stage':'mount-admitted'}), flush=True)
try:
    fs.mount(filesystem_name=name.encode())
    print(json.dumps({'stage':'mounted'}), flush=True)
except Exception as error:
    number = getattr(error, 'errno', None)
    if number is None and error.args and isinstance(error.args[0], int):
        number = error.args[0]
    if isinstance(number, int):
        number = abs(number)
    print(json.dumps({'stage':'mount-error', 'errno':number, 'error_class':type(error).__name__}), flush=True)
finally:
    fs.shutdown()
'''
killed = False
return_code = None
try:
    result = subprocess.run([sys.executable, '-c', child, filesystem], stdout=subprocess.PIPE, stderr=subprocess.PIPE, universal_newlines=True, timeout=20)
    text = result.stdout
    return_code = result.returncode
except subprocess.TimeoutExpired as error:
    killed = True
    text = error.stdout or ''
    if isinstance(text, bytes):
        text = text.decode(errors='strict')
records = [json.loads(line) for line in text.splitlines() if line]
prepared = any(x.get('stage') == 'mount-admitted' for x in records)
mounted = any(x.get('stage') == 'mounted' for x in records)
failures = [x for x in records if x.get('stage') == 'mount-error']
number = failures[0].get('errno') if len(failures) == 1 else None
setup = [x for x in records if x.get('stage') == 'setup-failure']
error_class = setup[0].get('error_class') if len(setup) == 1 else failures[0].get('error_class') if len(failures) == 1 else None
classification = 'unexpected-result'
if any(x.get('stage') == 'setup-failure' for x in records):
    classification = 'payload-or-setup-failure'
elif number in (110, 112) and return_code == 0:
    classification = 'native-availability'
elif number in (1, 13):
    classification = 'auth-denied'
elif killed and prepared and not mounted and not failures:
    classification = 'outer-deadline'
print(json.dumps({'filesystem':filesystem, 'operation':'mount', 'classification':classification, 'errno':number, 'prepared':prepared, 'mounted':mounted, 'killed':killed, 'error_class':error_class, 'return_code':return_code}))
`

// Exercise cold activation and scale without a sibling.
// The later Start must not even enable multiple filesystems or register pools.
func testSingleFilesystemMDS(t *testing.T, ctx context.Context, c *ceph.Container) {
	fs, err := cephfs.Start(ctx, c, cephfs.Config{Name: "sole", NoInitialMDS: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(fs.MDSs()) != 0 {
		t.Fatal("unexpected cold daemon")
	}
	if err := fs.ScaleMDS(ctx, 1, 0); err != nil {
		t.Fatal(err)
	}
	if err := fs.ScaleMDS(ctx, 1, 1); err != nil {
		t.Fatal(err)
	}
	read := func(args ...string) string {
		data, err := c.Ceph(ctx, append(args, "--format", "json")...)
		if err != nil || len(data) == 0 {
			t.Fatal("read native inventory", err)
		}
		return string(data)
	}
	before, err := fs.MDSStatus(ctx)
	if err != nil || len(before.Standby) != 1 || before.Standby[0].GID == 0 || len(before.Active) != 1 || before.Active[0].Name != fs.MDSs()[0].DaemonName {
		t.Fatal("original rank and standby", err)
	}
	pools, dump := read("osd", "pool", "ls"), read("fs", "dump")
	other, err := cephfs.Start(ctx, c, cephfs.Config{Name: "sibling"})
	if refusal := harness.RequireCapabilityRefused(t, err, c, harness.CapabilityCephFSStandbyIsolation, "isolate standbys"); refusal.Target != "cluster" {
		t.Fatal("unexpected refusal target", refusal.Target)
	}
	if other != nil {
		t.Fatal("expected cross-filesystem refusal", err)
	}
	if pools != read("osd", "pool", "ls") || dump != read("fs", "dump") || !slices.Equal(cephfs.Filesystems(c), []*cephfs.Filesystem{fs}) {
		t.Fatal("second Start changed inventory")
	}
	after, err := fs.MDSStatus(ctx)
	if err != nil || !slices.Equal(before.Active, after.Active) || !slices.Equal(before.Standby, after.Standby) {
		t.Fatal("second Start changed MDS ownership", err)
	}
}
