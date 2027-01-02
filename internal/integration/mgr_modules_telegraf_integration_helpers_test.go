package integration_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
)

// testManagerTelegrafDelivery plays a metrics SUT that receives the telegraf
// module's line protocol at a receiver the test owns, over UDP and then
// TCP, with only existing primitives: override.SetConfig for
// mgr/telegraf/address and interval, override.SetMGRModule, and the active
// manager's container log. It parses every line on its own and identifies
// the cluster by its fsid tag and a pool by its native pool_id, never by the
// sender. It qualifies the module's semantics, not a telemetry pipeline:
//   - the module reads the address and interval once when it starts and
//     waits 10 seconds before its first pass, so the options are set
//     before it is enabled and a changed address needs a restart;
//   - a pass is one timestamp; over UDP each line is its own datagram, over
//     TCP each pass is one connection;
//   - a send failure is only logged: health stays unchanged, ceph telegraf
//     send still reports success, and passes during an outage are lost;
//   - after a failover the passes come from the new active manager's
//     address, after its 10-second start delay;
//   - disabling the module stops the passes.
func testManagerTelegrafDelivery(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, client := newMGRModulesCluster(t, ctx, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1).WithManagerCount(2).WithPoolDefaults(1, 1)))
	observer := harness.ObserveCluster(cluster)
	managers := map[string]*ceph.ManagerContainer{}
	addresses := map[string]string{}
	for _, manager := range clusteraccess.Managers(t, cluster) {
		address, err := manager.ContainerIP(ctx)
		if err != nil {
			t.Fatal(err)
		}
		managers[manager.DaemonName], addresses[address] = manager, manager.DaemonName
	}
	fsid := strings.TrimSpace(string(harness.MustCeph(t, ctx, cluster, "fsid")))
	// Every batch must report pools, so one exists before the module starts.
	const pool, objects = "tg-probe", 7
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: pool, PGNum: 1, Replicas: 1, Application: "rados"}); err != nil {
		t.Fatal(err)
	}
	poolID := nativePoolID(t, ctx, cluster, pool)
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	health := awaitTelegrafHealthBaseline(t, ctx, cluster, observer)

	// Registered first, so it is terminated after the module is restored.
	const udpPort, tcpPort = "8094", "8095"
	receiver := runModuleReceiver(t, ctx, cluster, "telegraf-sink", telegrafReceiverScript, udpPort, tcpPort)
	records := func() []telegrafRecord {
		t.Helper()
		return moduleReceiverRecords[telegrafRecord](t, ctx, receiver)
	}
	batches := func() []telegrafBatch {
		t.Helper()
		all, err := telegrafBatches(records())
		if err != nil {
			t.Fatal(err)
		}
		return all
	}
	// awaitBatch waits for observed evidence first received after since.
	// Check each UDP timestamp's last arrival, even when a newer timestamp
	// is already present. A quiet period does not establish UDP delivery.
	awaitBatch := func(what string, since time.Time, limit time.Duration, accept func(telegrafBatch) error) telegrafBatch {
		t.Helper()
		deadline := time.Now().Add(limit)
		var last error
		for {
			all := batches()
			now := time.Now()
			for _, batch := range all {
				if telegrafReceiveTime(batch.Received).Before(since) || !batch.ready(now) {
					continue
				}
				if last = accept(batch); last == nil {
					return batch
				}
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: no matching batch within %v: %v", what, limit, last)
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	from := func(name, proto string) func(telegrafBatch) error {
		return func(b telegrafBatch) error {
			if err := checkTelegrafBatch(b, fsid); err != nil {
				return err
			}
			peer, err := b.Peer()
			if err != nil {
				return err
			}
			if addresses[peer] != name || b.Proto != proto {
				return fmt.Errorf("batch %d over %s from %s (mgr.%s), want %s from mgr.%s", b.Timestamp, b.Proto, peer, addresses[peer], proto, name)
			}
			return nil
		}
	}
	failures := func(name string) int {
		t.Helper()
		n := 0
		for _, line := range harness.ContainerLogLines(t, ctx, managers[name]) {
			if strings.Contains(line, "Failed to send statistics to Telegraf") {
				n++
			}
		}
		return n
	}

	var restores []func(context.Context) error
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 2*time.Minute)
		defer stop()
		for i := len(restores) - 1; i >= 0; i-- {
			if err := restores[i](cleanup); err != nil {
				t.Errorf("restore telegraf setting: %v", err)
			}
		}
	})
	set := func(name, value string) *override.ConfigHandle {
		t.Helper()
		change, err := override.SetConfig(ctx, cluster, ceph.ConfigSetting{Section: "mgr", Name: "mgr/telegraf/" + name, Value: value})
		if change != nil {
			restores = append(restores, change.Restore)
		}
		if err != nil {
			t.Fatal(name, err)
		}
		return change
	}
	enable := func() (*override.MGRModuleHandle, time.Time) {
		t.Helper()
		started := time.Now()
		module, err := override.SetMGRModule(ctx, cluster, "telegraf", true)
		if module != nil {
			restores = append(restores, module.Restore)
		}
		if err != nil {
			t.Fatal("enable telegraf", err)
		}
		return module, started
	}

	set("interval", "5")
	address := set("address", "udp://"+receiver.Alias+":"+udpPort)
	module, enabled := enable()
	active := activeManager(t, ctx, cluster)
	first := awaitBatch("first UDP batch", enabled, time.Minute, from(active, "udp"))
	t.Logf("MGR_TELEGRAF first UDP batch %v after enabling: %d lines from mgr.%s, %d cluster, %d pool, %d daemon",
		telegrafReceiveTime(first.Received).Sub(enabled).Round(time.Millisecond), len(first.Points), active,
		len(first.Select("ceph_cluster_stats", nil)), len(first.Select("ceph_pool_stats", nil)), len(first.Select("ceph_daemon_stats", nil)))

	// A controlled change: writes to the pool, identified by its native ID.
	harness.ExecCommand(t, ctx, client, "sh", "-c", fmt.Sprintf(`head -c 4096 /dev/urandom > /tmp/tg && for i in $(seq 1 %d); do rados -p %s put tg-$i /tmp/tg || exit 1; done`, objects, pool))
	written := time.Now()
	tags := func(instance string) map[string]string {
		return map[string]string{"pool_id": poolID, "pool_name": pool, "type_instance": instance}
	}
	change := awaitBatch("batch with the writes", written, 2*time.Minute, func(b telegrafBatch) error {
		if err := from(active, "udp")(b); err != nil {
			return err
		}
		stored, err := b.Value("ceph_pool_stats", tags("objects"))
		if err != nil {
			return err
		}
		writes, err := b.Value("ceph_pool_stats", tags("wr"))
		if err != nil {
			return err
		}
		if stored != objects || writes < objects {
			return fmt.Errorf("pool %s: %d objects and %d writes, want %d and at least %d", poolID, stored, writes, objects, objects)
		}
		return nil
	})
	t.Logf("MGR_TELEGRAF pool %s id %s: %d objects and writes in batch %d, %v after the writes",
		pool, poolID, objects, change.Timestamp, telegrafReceiveTime(change.Received).Sub(written).Round(time.Millisecond))

	// Receiver unavailable: the module only logs the failure.
	before := failures(active)
	receiver.SetAvailable(t, ctx, false)
	down := time.Now()
	if out := strings.TrimSpace(string(harness.MustCeph(t, ctx, cluster, "telegraf", "send"))); out != "Sending data to Telegraf" {
		t.Fatalf("telegraf send while the receiver is down answered %q", out)
	}
	time.Sleep(16 * time.Second)
	logged := failures(active) - before
	if logged == 0 {
		t.Fatalf("mgr.%s logged no send failure while the receiver was down", active)
	}
	during, err := observer.HealthDetails(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := health.unchanged(during); err != nil {
		t.Fatalf("during the outage: %v; pool applications: %s", err, readPoolApplications(t, ctx, cluster))
	}
	// The receiver reopens as soon as it sees the request, before
	// SetAvailable reads the new state back, so the outage ends at the
	// request: a pass can arrive in between and is not lost.
	up := time.Now()
	receiver.SetAvailable(t, ctx, true)
	resumed := awaitBatch("batch after the outage", up, 30*time.Second, from(active, "udp"))
	for _, record := range records() {
		if received := telegrafReceiveTime(record.Time); received.After(down) && received.Before(up) {
			t.Fatalf("%s unit %d received during the outage", record.Proto, record.Unit)
		}
	}
	t.Logf("MGR_TELEGRAF outage of %v: %d logged send failures, health unchanged, next batch %v after the receiver returned with %d lines",
		up.Sub(down).Round(time.Millisecond), logged, telegrafReceiveTime(resumed.Received).Sub(up).Round(time.Millisecond), len(resumed.Points))

	// Failover: the passes come from the promoted manager.
	standby := ""
	for name := range managers {
		if name != active {
			standby = name
		}
	}
	failed := time.Now()
	harness.MustCeph(t, ctx, cluster, "mgr", "fail", active)
	promoted := awaitBatch("batch from the promoted manager", failed, 2*time.Minute, from(standby, "udp"))
	lastOld := 0.0
	for _, batch := range batches() {
		if peer, _ := batch.Peer(); addresses[peer] == active {
			lastOld = max(lastOld, batch.Received)
		}
	}
	t.Logf("MGR_TELEGRAF failover: first batch from mgr.%s %v after mgr fail, %v after the last batch of mgr.%s, %d lines",
		standby, telegrafReceiveTime(promoted.Received).Sub(failed).Round(time.Millisecond),
		time.Duration((promoted.Received-lastOld)*1e9).Round(time.Millisecond), active, len(promoted.Points))

	// Disabling stops the passes.
	if err := module.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	disabled := time.Now()
	time.Sleep(12 * time.Second)
	for _, record := range records() {
		if received := telegrafReceiveTime(record.Time); received.After(disabled.Add(time.Second)) {
			t.Fatalf("%s unit %d arrived %v after the module was disabled", record.Proto, record.Unit, received.Sub(disabled))
		}
	}

	// TCP: the address is read when the module starts, so it changes while
	// the module is disabled.
	if err := address.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	set("address", "tcp://"+receiver.Alias+":"+tcpPort)
	_, enabled = enable()
	active = activeManager(t, ctx, cluster)
	tcp := awaitBatch("first TCP batch", enabled, time.Minute, from(active, "tcp"))
	t.Logf("MGR_TELEGRAF first TCP batch %v after enabling: %d lines from mgr.%s in one connection",
		telegrafReceiveTime(tcp.Received).Sub(enabled).Round(time.Millisecond), len(tcp.Points), active)

	// The sender stops before the receiver goes: the restorations run here,
	// and the receiver is terminated in cleanup.
	for i := len(restores) - 1; i >= 0; i-- {
		if err := restores[i](ctx); err != nil {
			t.Fatal("restore", err)
		}
	}
	restores = nil
	entries, err := observer.Configuration(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name, "mgr/telegraf/") {
			t.Fatalf("restoration left %+v", entry)
		}
	}
	modules, err := observer.MGRModules(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, module := range modules {
		if module.Name == "telegraf" && module.Enabled {
			t.Fatal("telegraf stays enabled after the restoration")
		}
	}
	stopped := time.Now()
	time.Sleep(12 * time.Second)
	for _, record := range records() {
		if telegrafReceiveTime(record.Time).After(stopped.Add(time.Second)) {
			t.Fatalf("%s unit %d arrived after the restoration", record.Proto, record.Unit)
		}
	}
}

func readPoolApplications(t *testing.T, ctx context.Context, cluster *ceph.Container) poolApplications {
	t.Helper()
	pools, err := decodePoolApplications(harness.MustCeph(t, ctx, cluster, "osd", "pool", "ls", "detail", "--format", "json"))
	if err != nil {
		t.Fatal(err)
	}
	return pools
}

// awaitTelegrafHealthBaseline waits for a stable baseline and logs each
// pending state, so that a passing run also names a pool it waited for.
func awaitTelegrafHealthBaseline(t *testing.T, ctx context.Context, cluster *ceph.Container, observer *ceph.Observer) *telegrafHealthBaseline {
	t.Helper()
	managerPool := managerPoolEnabled(t, ctx, cluster)
	baseline := &telegrafHealthBaseline{}
	started, logged := time.Now(), ""
	topologyWaitLast(t, ctx, func(probe context.Context) (bool, error) {
		snapshot, err := observer.HealthDetails(probe)
		if err != nil {
			return false, err
		}
		data, err := cluster.Ceph(probe, "osd", "pool", "ls", "detail", "--format", "json")
		if err != nil {
			return false, err
		}
		pools, err := decodePoolApplications(data)
		if err != nil {
			return false, err
		}
		if _, exists := pools[".mgr"]; managerPool && !exists {
			err = fmt.Errorf("the manager has not created .mgr; pool applications: %s", pools)
		} else {
			err = baseline.observe(time.Now(), snapshot, pools)
		}
		if err != nil && err.Error() != logged {
			logged = err.Error()
			t.Logf("MGR_TELEGRAF health baseline pending after %v: %v", time.Since(started).Round(time.Millisecond), err)
		}
		return err == nil, err
	})
	t.Logf("MGR_TELEGRAF health baseline %v after %v", baseline.codes, time.Since(started).Round(time.Millisecond))
	return baseline
}
