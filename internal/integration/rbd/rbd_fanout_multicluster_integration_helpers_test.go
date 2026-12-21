//go:build all || (integration && multicluster)

package rbd_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func rbdFanoutThirdCluster(t *testing.T, ctx context.Context, a, b *ceph.Container, aClient, bClient testcontainers.Container) (*ceph.Container, testcontainers.Container) {
	t.Helper()
	image, opts := harness.IntegrationImages(t)
	cluster, err := ceph.Run(ctx, image, append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)))...)
	if cluster != nil {
		t.Cleanup(func() {
			if t.Failed() {
				serviceCtx, cancelServices := context.WithTimeout(context.Background(), 5*time.Second)
				services, inventoryErr := harness.ObserveCluster(cluster).ServiceContainers(serviceCtx)
				cancelServices()
				if inventoryErr != nil {
					t.Logf("service inventory unavailable: %v", inventoryErr)
				}
				ctrs := append([]testcontainers.Container{cluster.Container}, services...)
				ctrs = append(ctrs, harness.OSDContainers(t, cluster)...)
				for _, ctr := range ctrs {
					logCtx, logCancel := context.WithTimeout(context.Background(), 5*time.Second)
					harness.MultiClusterLogContainer(t, logCtx, ctr)
					logCancel()
				}
			}
			cleanupCtx, cleanupCancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cleanupCancel()
			if err := cluster.Terminate(cleanupCtx); err != nil {
				t.Errorf("terminate third fanout cluster: %v", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, other := range []*ceph.Container{a, b} {
		if harness.StaticFacts(cluster).NetworkName == harness.StaticFacts(other).NetworkName {
			t.Fatal("third fanout cluster shares an isolated Ceph network")
		}
		current, err := harness.ObserveCluster(cluster).Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		previous, err := harness.ObserveCluster(other).Status(ctx)
		if err != nil || current.FSID == "" || current.FSID == previous.FSID {
			t.Fatalf("third fanout cluster is not independent: FSID=%s other=%s error=%v", current.FSID, previous.FSID, err)
		}
	}
	client, err := testcontainers.Run(ctx, harness.NativeClientImage(t, image), cluster.WithClient(),
		ceph.WithIdleEntrypoint(),
		testcontainers.WithWaitStrategy(wait.ForExec([]string{"ceph", "--connect-timeout", "5", "status"})))
	if client != nil {
		harness.CleanupMultiClusterContainer(t, client)
	}
	if err != nil {
		t.Fatal(err)
	}
	keyring := harness.MultiClusterReadFile(t, ctx, client, "/etc/ceph/ceph.client.admin.keyring")
	for _, other := range []testcontainers.Container{aClient, bClient} {
		if bytes.Equal(keyring, harness.MultiClusterReadFile(t, ctx, other, "/etc/ceph/ceph.client.admin.keyring")) {
			t.Fatal("third fanout cluster shares another cluster's admin credentials")
		}
	}
	return cluster, client
}

func rbdFanoutRunLink(t *testing.T, ctx context.Context, a, destination *ceph.Container, pool, destinationSite string) *rbdmirror.Container {
	t.Helper()
	image := harness.StaticFacts(a).Images.RBDAux
	link, err := rbdmirror.Run(ctx, harness.NativeMirrorImage(t, "rbd-aux", image), rbdmirror.WithConfig(rbdmirror.Config{
		Source: a, Destination: destination, Pool: pool, SourceSite: "a", DestinationSite: destinationSite,
	}))
	if link != nil {
		t.Cleanup(func() {
			harness.ReleaseAfterDiagnostics(t, 2*time.Minute, func(ctx context.Context) {
				if link.Container != nil {
					harness.MultiClusterLogContainer(t, ctx, link.Container)
				}
			}, func(ctx context.Context) {
				if err := link.Terminate(ctx); err != nil {
					t.Errorf("terminate fanout link A -> %s: %v", destinationSite, err)
				}
			})
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	return link
}

type rbdFanoutPoolInfo struct {
	Mode       string `json:"mode"`
	MirrorUUID string `json:"mirror_uuid"`
	Peers      []struct {
		UUID, Direction string
		SiteName        string  `json:"site_name"`
		MirrorUUID      *string `json:"mirror_uuid"`
	} `json:"peers"`
}

func rbdFanoutWaitPeers(t *testing.T, parent context.Context, a, b, c testcontainers.Container, pool string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 3*time.Minute)
	defer cancel()
	var last string
	for {
		var info [3]rbdFanoutPoolInfo
		valid := true
		last = ""
		for i, client := range []testcontainers.Container{a, b, c} {
			output, err := harness.RBDMirrorPoolInfo(ctx, client, pool, "")
			if err != nil || json.Unmarshal(output, &info[i]) != nil || info[i].Mode != "image" || info[i].MirrorUUID == "" {
				last = fmt.Sprintf("pool %d: error=%v output=%s", i, err, output)
				valid = false
				break
			}
		}
		if valid && len(info[0].Peers) == 2 && len(info[1].Peers) == 1 && len(info[2].Peers) == 1 {
			seen := make(map[string]bool)
			for _, peer := range info[0].Peers {
				index := map[string]int{"b": 1, "c": 2}[peer.SiteName]
				if index == 0 || seen[peer.SiteName] || peer.UUID == "" || peer.Direction != "tx-only" || peer.MirrorUUID == nil || *peer.MirrorUUID != info[index].MirrorUUID {
					valid = false
				}
				seen[peer.SiteName] = true
			}
			for _, destination := range info[1:] {
				peer := destination.Peers[0]
				if peer.SiteName != "a" || peer.UUID == "" || peer.Direction != "rx-only" || peer.MirrorUUID == nil || (*peer.MirrorUUID != "" && *peer.MirrorUUID != info[0].MirrorUUID) {
					valid = false
				}
			}
			if valid && seen["b"] && seen["c"] && info[0].Peers[0].UUID != info[0].Peers[1].UUID && info[0].MirrorUUID != info[1].MirrorUUID && info[0].MirrorUUID != info[2].MirrorUUID && info[1].MirrorUUID != info[2].MirrorUUID {
				t.Logf("native A pool has distinct B/C tx-only peers; each destination has only A as its rx-only source: %+v", info)
				return
			}
		}
		last = fmt.Sprintf("native fanout peer topology not ready: %+v; %s", info, last)
		select {
		case <-ctx.Done():
			t.Fatalf("wait for RBD fanout peer registration: %v; %s", ctx.Err(), last)
		case <-time.After(time.Second):
		}
	}
}

func rbdFanoutAssertImageIdentity(t *testing.T, ctx context.Context, clients []testcontainers.Container, image string) {
	t.Helper()
	var globalID string
	for i, client := range clients {
		harness.RBDMultiClusterAssertPrimary(t, ctx, client, image, i == 0)
		var info struct {
			Mirroring struct {
				GlobalID string `json:"global_id"`
			} `json:"mirroring"`
		}
		if err := json.Unmarshal(harness.RBDOutput(t, ctx, client, "info", image, "--format", "json"), &info); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			globalID = info.Mirroring.GlobalID
		} else if info.Mirroring.GlobalID != globalID {
			t.Fatalf("fanout destination %d has a different mirror image identity: %s instead of %s", i, info.Mirroring.GlobalID, globalID)
		}
	}
}

func rbdFanoutWrite(t *testing.T, ctx context.Context, client testcontainers.Container, fsid, pool, image string, offset int, data []byte) {
	t.Helper()
	rbdFanoutNativeIO(t, ctx, client, "write", fsid, pool, image, offset, data)
}

func rbdFanoutRead(t *testing.T, ctx context.Context, client testcontainers.Container, fsid, pool, image string, expected []byte) {
	t.Helper()
	rbdFanoutNativeIO(t, ctx, client, "read", fsid, pool, image, 0, expected)
}

func rbdFanoutNativeIO(t *testing.T, ctx context.Context, client testcontainers.Container, mode, fsid, pool, image string, offset int, expected []byte) {
	t.Helper()
	const path = "/tmp/rbd-fanout-fixture"
	if err := client.CopyToContainer(ctx, expected, path, 0o600); err != nil {
		t.Fatal(err)
	}
	// The shared native I/O fixture is independent of the replication mode and
	// validates FSID, fresh connection, disabled cache and exact bytes.
	code, output, err := harness.RBDMultiClusterExec(ctx, client, "python3", "-c", harness.RBDJournalIOScript, mode, fsid, pool, image, fmt.Sprint(offset), path)
	if err != nil || code != 0 {
		t.Fatalf("native fanout %s failed: FSID=%s exit=%d error=%v output=%s", mode, fsid, code, err, output)
	}
}

func rbdFanoutWaitBytes(t *testing.T, parent context.Context, client testcontainers.Container, fsid, pool, image string, expected []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 4*time.Minute)
	defer cancel()
	const path = "/tmp/rbd-fanout-fixture"
	if err := client.CopyToContainer(ctx, expected, path, 0o600); err != nil {
		t.Fatal(err)
	}
	var last string
	for {
		attempt, stop := context.WithTimeout(ctx, 35*time.Second)
		code, output, err := harness.RBDMultiClusterExec(attempt, client, "python3", "-c", harness.RBDJournalIOScript, "read", fsid, pool, image, "0", path)
		stop()
		if err == nil && code == 0 {
			t.Logf("fanout destination FSID=%s reached exact %d-byte checkpoint sha256=%x; native evidence=%s", fsid, len(expected), sha256.Sum256(expected), output)
			return
		}
		last = fmt.Sprintf("exit=%d error=%v output=%s", code, err, output)
		select {
		case <-ctx.Done():
			statusCtx, statusCancel := context.WithTimeout(parent, 10*time.Second)
			_, status, _ := harness.RBDMultiClusterExec(statusCtx, client, "rbd", "mirror", "image", "status", pool+"/"+image, "--format", "json")
			statusCancel()
			t.Fatalf("fanout destination %s did not reach expected bytes: %v; %s; status=%s", fsid, ctx.Err(), last, status)
		case <-time.After(2 * time.Second):
		}
	}
}
