//go:build all || (integration && topology && (!ci || (ci_topology && (!ci_batch || ci_batch_mon_store_replace))))

//ci: timeout=20m job-timeout=30 image-roles=essential,client

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strconv"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

func TestMonitorStoreRebuild(t *testing.T) {
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		t.Run(mode.Name, func(t *testing.T) { testMonitorStoreRebuild(t, mode.Host) })
	}
}

func testMonitorStoreRebuild(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Minute)
	defer cancel()
	image, opts := harness.IntegrationImages(t)
	opts = append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithOSDCount(3)), ceph.WithMonitorStorage(ceph.MonitorStorage{}.WithVolume()), ceph.WithOSDStorage(ceph.OSDStorage{}.WithVolume().WithStartupBenchmark(ceph.OSDBenchmarkSkip).WithBlockSize(capacityBlockSize(image, 256<<20))))
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	c, err := ceph.Run(ctx, image, opts...)
	if c != nil {
		t.Cleanup(func() {
			cleanup, done := context.WithTimeout(context.Background(), 2*time.Minute)
			defer done()
			if err := c.Terminate(cleanup); err != nil {
				t.Error(err)
			}
		})
	}
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(err)

	toolImage := harness.OfflineToolImage(t, c)
	harness.RequireOfflineSubpath(t, ctx,
		preflight.ImageRequest{Image: toolImage, Contract: preflight.ImageContractObjectstoreTool},
		preflight.ImageRequest{Image: toolImage, Contract: preflight.ImageContractMonstoreTool},
		preflight.ImageRequest{Image: toolImage, Contract: preflight.ImageContractKVStoreTool},
		preflight.ImageRequest{Image: harness.EssentialImage(t), Contract: preflight.ImageContractMonitorValidation},
	)
	client := harness.ToolkitContainer(t, c)
	type runner func(context.Context, ceph.NativeCommand) (ceph.NativeCommandResult, error)
	run := func(exec runner, input []byte, args ...string) []byte {
		t.Helper()
		cmd := ceph.NativeCommand{Argv: args, Timeout: time.Minute, MaxStdout: 1 << 20, MaxStderr: 1 << 20}
		done := make(chan error, 1)
		if input != nil {
			cmd.Input = ceph.NewNativeInput()
			cmd.MaxInput = len(input)
			go func() { done <- errors.Join(cmd.Input.Write(ctx, input), cmd.Input.Close()) }()
		}
		r, err := exec(ctx, cmd)
		check(err)
		if input != nil {
			check(<-done)
		}
		if r.ExitCode != 0 || !r.Complete() {
			t.Fatalf("%s failed (exit %d)", args[0], r.ExitCode)
		}
		return r.Stdout
	}
	live := func(ctx context.Context, cmd ceph.NativeCommand) (ceph.NativeCommandResult, error) {
		return c.RunNativeCommand(ctx, client, cmd)
	}
	before, err := harness.ObserveCluster(c).QuorumStatus(ctx)
	check(err)
	monmap := run(live, nil, "sh", "-ec", "ceph mon getmap -o /tmp/recovery-map >/dev/null; cat /tmp/recovery-map; rm /tmp/recovery-map")
	type credential struct {
		Entity, Key string
		Caps        map[string]string
	}
	credentials := func() map[string]credential {
		t.Helper()
		var list struct {
			Entries []credential `json:"auth_dump"`
		}
		if json.Unmarshal(run(live, nil, "ceph", "auth", "ls", "-f", "json"), &list) != nil || len(list.Entries) == 0 {
			t.Fatal("missing auth database")
		}
		entries := map[string]credential{}
		for _, entry := range list.Entries {
			if entry.Entity == "" || entry.Key == "" || len(entry.Caps) == 0 {
				t.Fatal("incomplete auth entry")
			}
			entries[entry.Entity] = entry
		}
		// The bootstrap mon. key can live outside the original auth dump.
		if _, ok := entries["mon."]; !ok {
			var shared []credential
			if json.Unmarshal(run(live, nil, "ceph", "auth", "get", "mon.", "-f", "json"), &shared) != nil || len(shared) != 1 || shared[0].Entity != "mon." || shared[0].Key == "" {
				t.Fatal("missing shared MON credential")
			}
			entries["mon."] = shared[0]
		}
		return entries
	}
	_, err = c.CreatePool(ctx, ceph.PoolConfig{Name: "drill", Application: "rados", Replicas: 3, MinSize: 2, PGNum: 1})
	check(err)
	check(harness.ObserveCluster(c).WaitForClean(ctx))
	run(live, nil, "ceph", "auth", "get-or-create", "client.drill", "mon", "allow r", "osd", "allow rw pool=drill namespace=allowed", "-o", "/tmp/drill.keyring")
	probe := func(phase string) {
		t.Helper()
		run(live, nil, "python3", "-c", `import rados,sys,errno
with rados.Rados(name="client.drill",conffile="/etc/ceph/ceph.conf",conf={"keyring":"/tmp/drill.keyring","rados_osd_op_timeout":"20"}) as cluster:
    with cluster.open_ioctx("drill") as io:
        io.set_namespace("allowed")
        seed = bytes(range(256))*4096
        if sys.argv[1]=="seed": io.write_full("old",seed)
        assert io.read("old",len(seed)+1)==seed
        if sys.argv[1]=="after":
            io.write_full("new",b"after")
            assert io.read("new",6)==b"after"
        io.set_namespace("denied")
        try: io.write_full("forbidden",b"x")
        except rados.Error as e:
            if abs(e.errno) not in (errno.EACCES,errno.EPERM): raise
        else: raise RuntimeError("write escaped namespace")`, phase)
	}
	probe("seed")
	setConfig := func() { run(live, nil, "ceph", "config", "set", "client.drill", "rados_osd_op_timeout", "37") }
	setKey := func() { run(live, nil, "ceph", "config-key", "set", "drill/example", "sample") }
	central := func() (string, string) {
		t.Helper()
		var entries []struct{ Section, Name, Value string }
		check(json.Unmarshal(run(live, nil, "ceph", "config", "dump", "-f", "json"), &entries))
		var keys map[string]string
		check(json.Unmarshal(run(live, nil, "ceph", "config-key", "dump", "-f", "json"), &keys))
		for _, entry := range entries {
			if entry.Section == "client.drill" && entry.Name == "rados_osd_op_timeout" {
				return entry.Value, keys["drill/example"]
			}
		}
		return "", keys["drill/example"]
	}
	setConfig()
	setKey()
	config, value := central()
	if config != "37" || value != "sample" {
		t.Fatal("missing baseline central state")
	}
	original := credentials()
	auth := run(live, nil, "ceph", "auth", "export")
	key := run(live, nil, "ceph", "auth", "get", "mon.")
	osds, err := c.OSDs(ctx)
	check(err)
	if len(osds) != 3 {
		t.Fatal("missing OSDs")
	}
	var detached []*ceph.DetachedOSD
	for _, o := range osds {
		d, err := o.Detach(ctx)
		check(err)
		detached = append(detached, d)
	}
	group, err := c.DetachMonitorsForRecovery(ctx, detached...)
	check(err)
	dead, stop := context.WithCancel(ctx)
	stop()
	if _, err := group.OpenOSDOfflineTool(dead, detached[0], toolImage, "recovery"); !errors.Is(err, context.Canceled) {
		t.Fatal("ignored canceled attempt")
	}
	var collector *ceph.OSDOfflineTool
	for _, d := range detached {
		tool, err := group.OpenOSDOfflineTool(ctx, d, toolImage, "recovery")
		check(err)
		if err := group.Reopen(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatal("outstanding collector admitted")
		}
		run(tool.Run, nil, "mkdir", "-p", "/work/db")
		run(tool.Run, nil, "ceph-objectstore-tool", "--data-path", "/store", "--no-mon-config", "--op", "update-mon-db", "--mon-store-path", "/work/db")
		collector = tool
		if err := tool.Close(dead); err == nil {
			t.Fatal("canceled close succeeded")
		}
		if err := tool.ReleaseWorkspace(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatal("unconfirmed close released workspace")
		}
		check(tool.Close(ctx))
	}
	members := group.Monitors()
	if len(members) != 3 {
		t.Fatal("missing monitors")
	}
	var recovery *ceph.MonitorOfflineTool
	for i, d := range members {
		tool, err := d.OpenOfflineToolWithWorkspace(ctx, toolImage, "recovery")
		check(err)
		if i == 0 {
			recovery = tool
			if err := collector.ReleaseWorkspace(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatal("MON attachment lost workspace")
			}
			if _, err := d.OpenOfflineTool(ctx, toolImage); !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatal("duplicate tool admitted")
			}
			if err := group.Reopen(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatal("open tool did not block recovery")
			}

			run(tool.Run, monmap, "sh", "-ec", "cat > /tmp/map")
			run(tool.Run, append(key, auth...), "sh", "-ec", "umask 077; cat > /tmp/keys")
			run(tool.Run, nil, "ceph-monstore-tool", "/work/db", "rebuild", "--", "--keyring", "/tmp/keys", "--monmap", "/tmp/map")
		}
		run(tool.Run, nil, "sh", "-ec", "rm -rf /store/store.db && cp -a /work/db/store.db /store/store.db")
		check(tool.Close(ctx))
	}
	for _, fault := range []struct {
		damage, repair string
		want           error
	}{
		{"echo leveldb > /store/kv_backend", "echo rocksdb > /store/kv_backend", ceph.ErrInvalidRequest},
		{"mv /store/keyring /store/keyring.orig; echo invalid > /store/keyring", "mv /store/keyring.orig /store/keyring", ceph.ErrInvalidRequest},
		{"ceph-kvstore-tool rocksdb /store/store.db rm mkfs monmap", "rm -rf /store/store.db; cp -a /work/db/store.db /store/store.db", ceph.ErrNativeFailure},
	} {
		tool, err := members[0].OpenOfflineTool(ctx, toolImage)
		check(err)
		run(tool.Run, nil, "sh", "-ec", fault.damage)
		check(tool.Close(ctx))
		err = group.Reopen(ctx)
		if !errors.Is(err, fault.want) {
			t.Fatalf("damaged store: got %v, want %v", err, fault.want)
		}
		if fault.want == ceph.ErrNativeFailure {
			var failure *ceph.NativeFailure
			if !errors.As(err, &failure) || failure.ExitCode == 0 || errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("missing native read failure: %v", err)
			}
		}
		tool, err = members[0].OpenOfflineToolWithWorkspace(ctx, toolImage, "recovery")
		check(err)
		run(tool.Run, nil, "sh", "-ec", fault.repair)
		check(tool.Close(ctx))
	}

	check(group.Reopen(ctx))
	if _, err := group.OpenOSDOfflineTool(ctx, detached[0], toolImage, "recovery"); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatal("expired outage accepted")
	}
	_, err = c.Ceph(ctx, "status")
	check(err)
	after, err := harness.ObserveCluster(c).QuorumStatus(ctx)
	check(err)
	if !reflect.DeepEqual(before.MonMap, after.MonMap) || len(after.QuorumNames) != 3 {
		t.Fatal("changed MON identity or quorum")
	}
	if !reflect.DeepEqual(original, credentials()) {
		t.Fatal("auth entities, keys or caps changed")
	}
	gotConfig, gotValue := central()
	t.Logf("central config retained=%t config-key retained=%t", gotConfig == config, gotValue == value)
	if gotConfig == "" {
		setConfig()
	}
	if gotValue == "" {
		setKey()
	}
	if a, b := central(); a != config || b != value {
		t.Fatal("central settings differ after restoration")
	}
	mgrs, err := c.Managers(ctx)
	check(err)
	for _, m := range mgrs {
		check(m.Stop(ctx, nil))
		check(m.Start(ctx))
	}
	dump, err := c.Ceph(ctx, "osd", "dump", "-f", "json")
	check(err)
	var state struct {
		OSDs []struct {
			ID   int `json:"osd"`
			UUID string
			Up   int
		}
	}
	check(json.Unmarshal(dump, &state))
	for _, d := range detached {
		found := false
		for _, o := range state.OSDs {
			if o.ID == d.ID() && o.UUID == d.UUID() {
				found = true
				if o.Up != 0 {
					_, err = c.Ceph(ctx, "osd", "down", strconv.Itoa(o.ID))
					check(err)
				}
			}
		}
		if !found {
			t.Fatal("lost retained OSD registration")
		}
		_, err = d.Reopen(ctx)
		check(err)
	}
	check(harness.ObserveCluster(c).WaitForClean(ctx))
	probe("after")
	check(recovery.ReleaseWorkspace(ctx))
}
