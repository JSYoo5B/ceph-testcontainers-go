// Package sitelink tests which copy of a mirrored RBD image stays current
// while the link to the disaster recovery site is down.
package sitelink

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/expect"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
	"github.com/testcontainers/testcontainers-go"
)

const image = "quay.io/ceph/ceph:v20.2.6"

func TestRemoteSiteLinkDown(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Minute)
	defer cancel()

	const disk, size = "journal", 4 << 20

	// Start three independent clusters. The primary and the nearby mirror are
	// one site, and the remote mirror is another:
	//
	//	client -> primary -- near/journal --> nearby     same site
	//	                 \-- far/journal  --> remote     the link that fails
	startCluster := func(pools ...ceph.PoolConfig) *rbd.Container {
		t.Helper()
		cluster, err := rbd.Run(ctx, image, rbd.WithPools(pools...))
		// Register cleanup before checking the error: a failed start can leave
		// containers behind.
		testcontainers.CleanupContainer(t, cluster)
		if err != nil {
			t.Fatal(err)
		}
		observer, err := ceph.Observe(cluster.Container)
		if err != nil {
			t.Fatal(err)
		}
		if err := observer.WaitForClean(ctx); err != nil {
			t.Fatal(err)
		}
		return cluster
	}
	primary := startCluster(ceph.PoolConfig{Name: "near"}, ceph.PoolConfig{Name: "far"})
	nearby := startCluster(ceph.PoolConfig{Name: "near"})
	remote := startCluster(ceph.PoolConfig{Name: "far"})

	// Build the go-ceph client from ./client and start it on the network of
	// the primary, where the application runs. It has no part in the mirrors.
	source := "sitelink/client"
	buildLog := &bytes.Buffer{}
	client, err := testcontainers.Run(ctx, "",
		testcontainers.WithDockerfile(testcontainers.FromDockerfile{
			Context: "..", Dockerfile: "client.Dockerfile",
			BuildArgs: map[string]*string{"CLIENT": &source},
			Repo:      "ceph-walkthrough-sitelink", Tag: "latest", KeepImage: true,
			BuildLogWriter: buildLog,
		}),
		primary.WithClient(), ceph.WithIdleEntrypoint())
	testcontainers.CleanupContainer(t, client)
	if err != nil {
		t.Fatalf("start the client: %v\n%s", err, buildLog)
	}

	// Each path has its own pool, image and mirror. The two images are
	// independent controls: neither one is a copy of the other.
	type replica struct {
		pool, site string
		cluster    *rbd.Container
		link       *rbdmirror.Container
	}
	near := &replica{pool: "near", site: "nearby", cluster: nearby}
	far := &replica{pool: "far", site: "remote", cluster: remote}

	// write runs the application: a new process with a new connection.
	write := func(r *replica, record string) {
		t.Helper()
		result, err := primary.RunNativeCommand(ctx, client, ceph.NativeCommand{
			Argv:    []string{"client", r.pool, disk, record},
			Timeout: time.Minute, MaxStdout: 64 << 10, MaxStderr: 64 << 10,
		})
		if err != nil {
			t.Fatal(err)
		}
		// A nonzero exit is not an error of RunNativeCommand.
		if result.ExitCode != 0 {
			t.Fatalf("write %s/%s: exit %d: %s", r.pool, disk, result.ExitCode, result.Stderr)
		}
	}

	// snapshot takes one mirror snapshot on the primary, a recovery point, and
	// reads its identity once.
	snapshot := func(r *replica) rbdmirror.SnapshotCheckpoint {
		t.Helper()
		out, err := r.link.SourceRBD(ctx, "mirror", "image", "snapshot", r.pool+"/"+disk)
		if err != nil {
			t.Fatal(err)
		}
		var id uint64
		if _, err := fmt.Sscanf(string(out), "Snapshot ID: %d", &id); err != nil {
			t.Fatalf("unexpected output %q: %v", out, err)
		}
		checkpoint, err := r.link.SnapshotCheckpoint(ctx, disk, id)
		if err != nil {
			t.Fatal(err)
		}
		return checkpoint
	}

	// copied asks the fixture whether the destination has all of a snapshot.
	copied := func(r *replica, checkpoint rbdmirror.SnapshotCheckpoint) expect.MirrorSnapshotEvaluation {
		t.Helper()
		observed, err := r.link.SnapshotCopy(ctx, checkpoint)
		if err != nil {
			t.Fatal(err)
		}
		result, err := expect.MirrorSnapshot{Checkpoint: checkpoint, Complete: true}.Evaluate(observed)
		if err != nil {
			t.Fatal(err)
		}
		return result
	}
	waitCopied := func(r *replica, checkpoint rbdmirror.SnapshotCheckpoint, limit time.Duration) {
		t.Helper()
		for deadline := time.Now().Add(limit); ; time.Sleep(time.Second) {
			result := copied(r, checkpoint)
			if result.Matched {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: %v", r.site, result)
			}
		}
	}

	// expectRecord reads the destination image with a new rbd process on the
	// destination's own network. A failed read is inconclusive: it does not
	// show that the old record is still there.
	expectRecord := func(r *replica, want string) {
		t.Helper()
		data, err := r.link.DestinationRBD(ctx, "export", "--no-progress", r.pool+"/"+disk, "-")
		if err != nil {
			t.Fatalf("inconclusive: cannot read the %s copy: %v", r.site, err)
		}
		if len(data) != size {
			t.Fatalf("inconclusive: read %d bytes of the %s copy, want %d", len(data), r.site, size)
		}
		if got := string(data[:len(want)]); got != want {
			t.Fatalf("the %s copy holds %q, want %q", r.site, got, want)
		}
		t.Logf("The %s copy holds %q", r.site, want)
	}

	// Set up both mirrors and check that each one delivers a first record.
	for _, r := range []*replica{near, far} {
		facts, err := ceph.FactsOf(r.cluster.Container)
		if err != nil {
			t.Fatal(err)
		}
		// Cleanup runs in reverse order, so the links go away before the
		// clusters.
		r.link, err = rbdmirror.Run(ctx, facts.Images.RBDAux, rbdmirror.WithConfig(rbdmirror.Config{
			Source: primary.Container, Destination: r.cluster.Container, Pool: r.pool,
			Mode: rbdmirror.ModeSnapshot, SourceSite: "primary", DestinationSite: r.site,
		}))
		testcontainers.CleanupContainer(t, r.link)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.link.WaitReceiverReady(ctx); err != nil {
			t.Fatal(err)
		}
		// A mirror snapshot is kept for the peers that the primary knows when
		// it is taken. Wait until the destination is one of them.
		for deadline := time.Now().Add(2 * time.Minute); ; time.Sleep(time.Second) {
			out, err := r.link.SourceRBD(ctx, "mirror", "pool", "info", r.pool, "--format", "json")
			if err != nil {
				t.Fatal(err)
			}
			var info struct {
				Peers []struct {
					SiteName   string `json:"site_name"`
					MirrorUUID string `json:"mirror_uuid"`
					Direction  string `json:"direction"`
				} `json:"peers"`
			}
			if err := json.Unmarshal(out, &info); err != nil {
				t.Fatal(err)
			}
			listed := false
			for _, peer := range info.Peers {
				listed = listed || peer.SiteName == r.site && peer.MirrorUUID != "" &&
					(peer.Direction == "tx-only" || peer.Direction == "rx-tx")
			}
			if listed {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("the primary does not list %s as a transmit peer: %s", r.site, out)
			}
		}
		if _, err := r.link.SourceRBD(ctx, "create", "--size", fmt.Sprintf("%dB", size),
			"--image-feature", "layering,exclusive-lock", r.pool+"/"+disk); err != nil {
			t.Fatal(err)
		}
		if err := r.link.EnableImage(ctx, disk); err != nil {
			t.Fatal(err)
		}
		if _, err := r.link.WaitReplayReady(ctx, disk); err != nil {
			t.Fatal(err)
		}
		write(r, r.pool+" record 1")
		waitCopied(r, snapshot(r), 2*time.Minute)
		expectRecord(r, r.pool+" record 1")
	}

	// Drop every packet, in both directions, between the remote receiver and
	// the primary's daemons. The receiver runs at the remote site and pulls
	// from the primary. The nearby receiver and the client are not selected.
	path := fault.ReplicationPath{Home: remote.Container, Peer: primary.Container, Daemon: far.link.Daemons()[0]}
	lease, err := fault.ApplySiteLinkProfile(ctx, fault.SiteLink{
		From:  fault.Site{primary.Container, nearby.Container},
		To:    fault.Site{remote.Container},
		Paths: []fault.ReplicationPath{path},
	}, fault.NetworkProfile{HelperImage: fault.NetemHelperImage, Direction: fault.BothDirections, Loss: 100})
	if lease != nil {
		// Restore also when the test fails, and when only a part of the fault
		// was applied. The test's own context may have ended by then.
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			if err := lease.Restore(cleanup); err != nil {
				t.Errorf("restore the site link: %v", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}

	// The application keeps writing, and the primary keeps taking recovery
	// points of both images.
	write(near, "near record 2")
	write(far, "far record 2")
	nearPoint, farPoint := snapshot(near), snapshot(far)

	// The nearby mirror delivers its new record during the fault.
	waitCopied(near, nearPoint, 2*time.Minute)
	expectRecord(near, "near record 2")

	// Both senders must have lost packets on the selected path. Otherwise an
	// old record at the remote site could just be a slow mirror.
	for deadline := time.Now().Add(time.Minute); ; time.Sleep(time.Second) {
		var toPrimary, toRemote uint64
		for _, profile := range lease.Profiles {
			status, err := profile.Status(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !status.Applied || status.Loss != 100 {
				t.Fatalf("the fault is not in place on %s: applied is %t, loss is %v%%", profile.Interface, status.Applied, status.Loss)
			}
			if profile.ContainerID == path.Daemon.GetContainerID() {
				toPrimary += status.Drops
			} else {
				toRemote += status.Drops
			}
		}
		if toPrimary > 0 && toRemote > 0 {
			t.Logf("Dropped %d packets to the primary and %d to the remote receiver", toPrimary, toRemote)
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no proof of the fault: dropped %d packets to the primary and %d to the remote receiver", toPrimary, toRemote)
		}
	}
	if result := copied(far, farPoint); result.Matched {
		t.Fatalf("the snapshot crossed the broken link: %v", result)
	}
	expectRecord(far, "far record 1")

	// Restore the link. The remote mirror has to catch up by itself: the
	// application does not write again.
	if err := lease.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	restored := time.Now()
	waitCopied(far, farPoint, 8*time.Minute)
	t.Logf("The remote mirror caught up %v after the link was restored", time.Since(restored).Round(time.Second))
	expectRecord(far, "far record 2")
}
