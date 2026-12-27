//go:build all || (integration && features)

package cephfs_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

func testCephFSRemovalWithDeadSurvivor(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, _ := harness.NewServiceCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))
	// The removal turns a daemon of the removed filesystem into a standby
	// without affinity, which would take the dead daemon's rank over. A
	// filesystem without a daemon leaves the row of the dead one in place.
	removed, err := cephfs.Start(ctx, cluster, cephfs.Config{Name: "dead-a", NoInitialMDS: true})
	if err != nil {
		t.Fatal(err)
	}
	survivor, err := cephfs.Start(ctx, cluster, cephfs.Config{Name: "dead-b"})
	if err != nil {
		t.Fatal(err)
	}
	// A stopped MDS tells the MON that it leaves; a killed one stays listed.
	daemon := survivor.MDSs()[0]
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = docker.Close() }()
	if _, err := docker.ContainerKill(ctx, daemon.GetContainerID(), mobycl.ContainerKillOptions{Signal: "KILL"}); err != nil {
		t.Fatal(err)
	}
	// The MON marks the daemon laggy mds_beacon_grace after its last beacon.
	// Remove waits for that at most.
	started := time.Now()
	bounded, done := context.WithTimeout(ctx, 3*time.Minute)
	defer done()
	if err := removed.Remove(bounded); err != nil {
		t.Fatalf("Remove with a dead survivor after %s: %v", time.Since(started).Round(time.Second), err)
	}
	data, err := cluster.Ceph(ctx, "fs", "get", survivor.FilesystemName, "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var native struct {
		ID     int64 `json:"id"`
		MDSMap struct {
			Info map[string]struct {
				Name  string `json:"name"`
				Join  int64  `json:"join_fscid"`
				Laggy string `json:"laggy_since"`
			} `json:"info"`
		} `json:"mdsmap"`
	}
	if err := json.Unmarshal(data, &native); err != nil {
		t.Fatal(err)
	}
	t.Logf("CEPHFS_REMOVAL_DEAD_SURVIVOR elapsed=%s fscid=%d rows=%+v", time.Since(started).Round(time.Second), native.ID, native.MDSMap.Info)
	if len(native.MDSMap.Info) != 1 {
		t.Fatalf("the MON lists %d daemons of %s, want the dead one", len(native.MDSMap.Info), survivor.FilesystemName)
	}
	for _, row := range native.MDSMap.Info {
		// A monitor that keeps the affinity lets Remove return before the
		// daemon is laggy. One that clears it does not.
		if row.Name != daemon.DaemonName || row.Join != native.ID && row.Laggy == "" {
			t.Fatalf("row of the dead daemon: %+v", row)
		}
	}
}
