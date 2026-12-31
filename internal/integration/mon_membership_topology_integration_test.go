package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func TestMonitorManagerTopology(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		host, name := mode.Host, mode.Name
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
			defer cancel()
			image, opts := harness.IntegrationImages(t)
			opts = append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(2)), ceph.WithStartupTimeout(3*time.Minute),
				ceph.WithConfigFile(topologyMDSDebugConfig(t)))
			if host {
				opts = append(opts, ceph.WithHostNetwork())
			}
			cluster, err := ceph.Run(ctx, image, opts...)
			if cluster != nil {
				testcontainers.CleanupContainer(t, cluster)
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(clusteraccess.Monitors(t, cluster)) != 3 || len(clusteraccess.Managers(t, cluster)) != 2 || clusteraccess.ControlContainer(t, cluster).GetContainerID() == cluster.GetContainerID() {
				t.Fatal("HA fixture lacks separate control or daemon counts")
			}
			cc, err := cluster.ConnectionConfig(ctx)
			config := cc.Conf
			if err != nil || strings.Count(string(config), "[v2:") != 3 {
				t.Fatalf("fresh client lacks three monitor addrvecs: %v: %s", err, config)
			}
			harness.CephCommand(t, ctx, cluster, "osd", "pool", "create", "tc-topology", "8")
			harness.CephCommand(t, ctx, cluster, "osd", "pool", "application", "enable", "tc-topology", "rados")
			if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
				t.Fatal(err)
			}
			client, err := testcontainers.Run(ctx, harness.NativeClientImage(t, image), cluster.WithClient(),
				ceph.WithIdleEntrypoint(),
				testcontainers.WithWaitStrategy(wait.ForExec([]string{"python3", "-c", "import rados"})))
			if client != nil {
				testcontainers.CleanupContainer(t, client)
			}
			if err != nil {
				t.Fatal(err)
			}
			caps := ceph.ClientCaps{Mon: "allow r", OSD: "allow rw pool=tc-topology namespace=tenant"}
			restricted, err := cluster.CreateClient(ctx, "handoff", caps)
			if err != nil {
				t.Fatal(err)
			}
			original, err := harness.ObserveCluster(cluster).QuorumStatus(ctx)
			if err != nil || original.MonMap.FSID == "" {
				t.Fatal("cannot pin the original MON map")
			}
			var oldConfig []byte
			check := func(phase string, identity *ceph.ClientConfig) {
				t.Helper()
				if !t.Run(phase, func(t *testing.T) {
					checkRestrictedConnection(t, ctx, cluster, client, identity, original.MonMap.FSID, host, oldConfig)
				}) {
					t.FailNow()
				}
			}
			check("initial", restricted)
			creation, err := restricted.ConnectionConfig()
			if err != nil {
				t.Fatal(err)
			}
			oldConfig = creation.Conf
			session := startTopologyRadosSession(t, ctx, client)
			topologyFreshConnection(t, ctx, client, false)
			monitors := clusteraccess.Monitors(t, cluster)
			primary := monitors[0]
			stop := 3 * time.Second
			if err := primary.Stop(ctx, &stop); err != nil {
				t.Fatal(err)
			}
			topologyWait(t, ctx, func() bool {
				q, err := harness.ObserveCluster(cluster).QuorumStatus(ctx)
				return err == nil && len(q.QuorumNames) == 2
			})
			if err := harness.ObserveCluster(cluster).WaitForQuorum(ctx); err != nil {
				t.Fatal(err)
			}
			topologyRados(t, ctx, client, "verify")
			session.Check(t, ctx, client, "one-monitor-down")
			t.Log("MON a stopped: CLI control, the retained native librados session, and fresh authenticated I/O survived on quorum b,c")
			if err := primary.Start(ctx); err != nil {
				t.Fatal(err)
			}
			topologyWait(t, ctx, func() bool {
				q, err := harness.ObserveCluster(cluster).QuorumStatus(ctx)
				return err == nil && len(q.QuorumNames) == 3
			})
			session.Check(t, ctx, client, "one-monitor-restarted")
			// Two stopped members remove the majority. Inspect the surviving
			// daemon's local admin socket: a quorum-dependent CLI would block.
			for _, mon := range monitors[:2] {
				if err := mon.Stop(ctx, &stop); err != nil {
					t.Fatal(err)
				}
			}
			topologyWait(t, ctx, func() bool {
				data := harness.TopologyExecOutput(t, ctx, monitors[2], "ceph", "--admin-daemon", "/var/run/ceph/ceph-mon."+monitors[2].DaemonName+".asok", "mon_status")
				var status struct {
					State  string `json:"state"`
					Quorum []int  `json:"quorum"`
				}
				if err := json.Unmarshal(data, &status); err != nil || status.Quorum == nil {
					t.Fatalf("decode surviving MON's local status: %v: %s", err, data)
				}
				return len(status.Quorum) == 0 && status.State != "leader" && status.State != "peon"
			})
			topologyFreshConnection(t, ctx, client, true)
			t.Log("Two of three MONs stopped: the surviving daemon has no quorum and a fresh native session cannot authenticate within the bounded probe; retained sessions are left idle")
			for _, mon := range monitors[:2] {
				if err := mon.Start(ctx); err != nil {
					t.Fatal(err)
				}
			}
			topologyWait(t, ctx, func() bool {
				q, err := harness.ObserveCluster(cluster).QuorumStatus(ctx)
				return err == nil && len(q.QuorumNames) == 3
			})
			topologyFreshConnection(t, ctx, client, false)
			session.Check(t, ctx, client, "quorum-recovered")
			topologyQuorumStall(t, ctx, cluster, clusteraccess.Monitors(t, cluster))
			// The replacement is recorded phase by phase. A later failure,
			// such as the new MDS below never registering, logs an "after
			// replacement" bundle from the cleanup: the MON session lists
			// (mds.* included), the warm MGR and OSD debug_monc windows, the
			// FSMap and every owned container's state and log tail, the new
			// MDS's MonClient and beacon lines among them.
			recorder := newMonReplacementRecorder("topology", withSockets(t, cluster), monReplacementDefaultBounds)
			t.Cleanup(func() { finishMonReplacement(t, recorder) })
			runMonReplacement(t, ctx, recorder, [][2]string{{"a", "replacement"}})
			if len(clusteraccess.Monitors(t, cluster)) != 3 {
				t.Fatal("replacement did not preserve three owned monitors")
			}
			topologyRados(t, ctx, client, "verify")
			session.Check(t, ctx, client, "monitor-replaced")
			t.Log("MON replacement: 3 -> 4 -> 3, primary a removed, both retained and fresh client sessions retained data")
			harness.CephCommand(t, ctx, cluster, "mgr", "module", "enable", "volumes")
			fs, err := cephfs.Start(ctx, cluster, cephfs.Config{})
			if err != nil {
				t.Fatal(err)
			}
			// The MGR learns a new filesystem from its own FSMap subscription,
			// which can trail the MON's commit; after the MON replacement it
			// did, and a raw volumes command right after Start returned
			// ENOENT. subvolume.Create first waits until the active MGR
			// lists the filesystem, so each create runs against a MGR that
			// knows it, before and after the failover.
			if _, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "before-failover"}); err != nil {
				t.Fatal(err)
			}
			mgrStatus, err := harness.ObserveCluster(cluster).ManagerStatus(ctx)
			if err != nil {
				t.Fatal(err)
			}
			previous := mgrStatus.ActiveName
			for _, mgr := range clusteraccess.Managers(t, cluster) {
				if mgr.DaemonName == previous {
					if err := mgr.Stop(ctx, &stop); err != nil {
						t.Fatal(err)
					}
				}
			}
			// A read that fails and a map that still names the stopped MGR, or
			// no available one, are different failures: keep the last of them.
			// The replacement bundle adds the MGRs' sessions and debug_monc.
			topologyWaitLast(t, ctx, func(ctx context.Context) (bool, error) {
				status, err := harness.ObserveCluster(cluster).ManagerStatus(ctx)
				if err != nil {
					return false, fmt.Errorf("read manager status: %w", err)
				}
				if !status.Available || status.ActiveName == previous {
					return false, fmt.Errorf("manager status after stopping %s: available=%t active=%s gid=%d standbys=%v", previous, status.Available, status.ActiveName, status.ActiveGID, status.Standbys)
				}
				return true, nil
			})
			if _, err := subvolume.Create(ctx, fs, subvolume.Config{Name: "after-failover"}); err != nil {
				t.Fatal(err)
			}
			data, err := cluster.Ceph(ctx, "fs", "subvolume", "ls", fs.FilesystemName, "--format", "json")
			var volumes []struct{ Name string }
			if err != nil || json.Unmarshal(data, &volumes) != nil || len(volumes) != 2 ||
				!slices.ContainsFunc(volumes, func(v struct{ Name string }) bool { return v.Name == "before-failover" }) ||
				!slices.ContainsFunc(volumes, func(v struct{ Name string }) bool { return v.Name == "after-failover" }) {
				t.Fatalf("MGR volumes operation lost state after failover: %v: %s", err, data)
			}
			topologyRados(t, ctx, client, "verify")
			session.Check(t, ctx, client, "manager-failed-over")
			session.Finish(t, ctx, client)
			t.Log("MGR failover: active identity changed, native volumes commands created and listed durable subvolumes")
			check("new monitors", restricted)
			revocation, err := restricted.Revoke(ctx)
			if err != nil {
				t.Fatal(err)
			}
			requireCurrentConfigRefused(t, ctx, restricted)
			if err := revocation.Restore(ctx); err != nil {
				t.Fatal(err)
			}
			check("restored", restricted)
			next, err := restricted.ReplaceKey(ctx)
			if err != nil {
				t.Fatal(err)
			}
			requireCurrentConfigRefused(t, ctx, restricted)
			check("new key", next)
			if err := next.Remove(ctx); err != nil {
				t.Fatal(err)
			}
			requireCurrentConfigRefused(t, ctx, next)
			recreated, err := cluster.CreateClient(ctx, restricted.Name(), caps)
			if err != nil {
				t.Fatal(err)
			}
			requireCurrentConfigRefused(t, ctx, next)
			check("recreated", recreated)
		})
	}
}

// topologyMDSDebugConfig raises only the MDS's MonClient and MDS logging, to
// levels without per-tick lines: hunting, the MON it found, authentication
// and the beacons it sends reach the container output from its first start,
// before it could read the central configuration.
func topologyMDSDebugConfig(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ceph.conf")
	if err := os.WriteFile(path, []byte("[mds]\ndebug_monc = 5/10\ndebug_mds = 5/10\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// Each daemon's own admin socket shows which OSDMap and MonMap epoch it holds
// after a pool creation and a MON addition and removal.
func TestMapPropagationReceipt(t *testing.T) {
	testgate.Docker(t)
	testMapPropagationReceipt(t)
}
