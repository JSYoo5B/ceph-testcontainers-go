package integration_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func TestSiteReplication(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "bridge") {
		t.Run(mode.Name, func(t *testing.T) {
			t.Run("regional", func(t *testing.T) { siteReplication(t, true) })
			t.Run("mixed", func(t *testing.T) { siteReplication(t, false) })
		})
	}
}

func siteCheck(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func siteCleanup(t *testing.T, restore func(context.Context) error) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := restore(ctx); err != nil {
			t.Error(err)
		}
	})
}

type siteImage struct {
	receiver *rbdmirror.Daemon
	write    func(int) []byte
	verify   func([]byte)
}

func siteMirror(t *testing.T, ctx context.Context, source, destination *ceph.Container, sourceClient, destinationClient testcontainers.Container, pool string) siteImage {
	t.Helper()
	harness.RBDMultiClusterPool(t, ctx, source, sourceClient, pool)
	harness.RBDMultiClusterPool(t, ctx, destination, destinationClient, pool)
	m, err := rbdmirror.Run(ctx, harness.NativeMirrorImage(t, "rbd-aux", harness.StaticFacts(source).Images.RBDAux), rbdmirror.WithConfig(rbdmirror.Config{Source: source, Destination: destination, Pool: pool, NoInitialDaemons: true}))
	if m != nil {
		siteCleanup(t, func(ctx context.Context) error { return m.Terminate(ctx) })
	}
	siteCheck(t, err)
	d, err := m.AddDaemon(ctx, "receiver")
	siteCheck(t, err)
	ready, err := m.WaitReceiverReady(ctx)
	siteCheck(t, err)
	if !ready.Ready || ready.PeerID == "" {
		t.Fatal("no native receiver identity")
	}
	image := pool + "/checkpoint"
	before := harness.RBDMultiClusterPayload(1<<20, 17)
	siteCheck(t, sourceClient.CopyToContainer(ctx, before, "/tmp/site-seed", 0600))
	harness.ExecCommand(t, ctx, sourceClient, "rbd", "import", "/tmp/site-seed", image, "--object-size", "1M", "--image-feature", "layering,exclusive-lock", "--no-progress")
	siteCheck(t, m.EnableImage(ctx, "checkpoint"))
	verify := func(payload []byte) { harness.RBDMultiClusterWaitMirror(t, ctx, destinationClient, image, payload) }
	verify(before)
	return siteImage{d, func(seed int) []byte {
		payload := harness.RBDMultiClusterPayload(len(before), seed)
		harness.RBDMultiClusterWriteRange(t, ctx, sourceClient, image, uint64(len(before)), 0, payload)
		harness.ExecCommand(t, ctx, sourceClient, "rbd", "mirror", "image", "snapshot", image)
		harness.VerifyRBDBytes(t, ctx, sourceClient, image, payload)
		return payload
	}, verify}
}

func siteReplication(t *testing.T, zoned bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Minute)
	defer cancel()
	source, sourceClient := harness.SiteCluster(t, true)
	destination, destinationClient := harness.SiteCluster(t, zoned)
	remote := siteMirror(t, ctx, source, destination, sourceClient, destinationClient, "remote")
	sourceFS, err := cephfs.Start(ctx, source, cephfs.Config{})
	if err != nil {
		t.Fatal(err)
	}
	destinationFS, err := cephfs.Start(ctx, destination, cephfs.Config{})
	if err != nil {
		t.Fatal(err)
	}
	for _, cluster := range []*ceph.Container{source, destination} {
		if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
			t.Fatal(err)
		}
	}
	expected := harness.CephFSObservedFilesystemIdentity(t, ctx, sourceFS, destinationFS)
	const script = "/tmp/cephfs-intercluster.py"
	for _, client := range []testcontainers.Container{sourceClient, destinationClient} {
		if err := client.CopyToContainer(ctx, []byte(harness.CephFSInterClusterScript), script, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	fsCommand := func(client testcontainers.Container, filesystem string, args ...string) {
		t.Helper()
		harness.MultiClusterExecOutput(t, ctx, client, append([]string{"python3", script, filesystem}, args...)...)
	}
	// archive captures a source snapshot with the source client and hands it
	// to the destination client, which compares it with the mirrored copy.
	archive := func(name string) {
		t.Helper()
		path := "/tmp/cephfs-path-" + name + ".json"
		fsCommand(sourceClient, sourceFS.FilesystemName, "archive", "/federation/.snap/"+name, path)
		if err := destinationClient.CopyToContainer(ctx, harness.MultiClusterReadFile(t, ctx, sourceClient, path), path, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	verify := func(name string) {
		t.Helper()
		fsCommand(destinationClient, destinationFS.FilesystemName, harness.CephFSVerifyMirror(t, ctx, source, name, "/tmp/cephfs-path-"+name+".json")...)
	}

	fsCommand(sourceClient, sourceFS.FilesystemName, "seed")
	first := harness.CephFSReadSourceSnapshot(t, ctx, sourceClient, sourceFS.FilesystemName, script, "/federation", "backup-1")
	archive("backup-1")
	mirror, err := cephfsmirror.Run(ctx, harness.NativeMirrorImage(t, "cephfs", harness.StaticFacts(source).Images.CephFS), cephfsmirror.WithConfig(cephfsmirror.Config{
		Source: source, Destination: destination,
		SourceFilesystem: sourceFS.FilesystemName, DestinationFilesystem: destinationFS.FilesystemName,
		Directories: []string{"/federation"},
	}))
	if mirror != nil {
		t.Cleanup(func() {
			harness.ReleaseAfterDiagnostics(t, 2*time.Minute, func(ctx context.Context) {
				if mirror.Container != nil {
					harness.MultiClusterLogContainer(t, ctx, mirror.Container)
				}
			}, func(ctx context.Context) {
				if err := mirror.Terminate(ctx); err != nil {
					t.Error(err)
				}
			})
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	peers, err := mirror.PeerIDs(ctx)
	if err != nil || len(peers) != 1 {
		t.Fatalf("mirror peers: %v, %v; want one", peers, err)
	}
	expected.PeerID = peers[0]
	harness.CephFSWaitObservedSnapshot(t, ctx, mirror, sourceClient, script, expected, "/federation", first)

	verify("backup-1")
	daemon := mirror.Daemons()[0]
	for _, interrupt := range []func(context.Context) (*fault.NetworkInterruption, error){remote.receiver.InterruptPeerLink, daemon.InterruptPeerLink} {
		lease, err := interrupt(ctx)
		if lease != nil {
			siteCleanup(t, lease.Restore)
		}
		siteCheck(t, err)
		siteCheck(t, lease.Restore(ctx))
	}
	layout, err := source.Zones(ctx)
	siteCheck(t, err)
	peer, _ := harness.ZoneMemberByContainer(t, layout, remote.receiver.GetContainerID())
	home, _ := harness.ZoneMemberByContainer(t, layout, daemon.GetContainerID())
	if len(layout.Unzoned) != 0 || !strings.HasPrefix(peer.Name, "peer.") || strings.HasPrefix(home.Name, "peer.") {
		t.Fatalf("unexpected placement %+v", layout)
	}
	local, localClient := harness.SiteCluster(t, false)
	control := siteMirror(t, ctx, source, local, sourceClient, localClient, "local")
	link := fault.SiteLink{From: fault.Site{source, local}, To: fault.Site{destination}, Paths: []fault.ReplicationPath{
		{Home: destination, Peer: source, Daemon: remote.receiver},
		{Home: source, Peer: destination, Daemon: daemon},
	}}
	helper := harness.NetemImage(t)
	paced, err := fault.ApplySiteLinkProfile(ctx, link, fault.NetworkProfile{HelperImage: helper, Delay: 15 * time.Millisecond, Rate: 8000000, Loss: 1})
	if paced != nil {
		siteCleanup(t, paced.Restore)
	}
	siteCheck(t, err)
	checkSiteHelperOwners(t, ctx, source, paced)
	for _, profile := range paced.Profiles {
		state, err := profile.Status(ctx)
		siteCheck(t, err)
		if !state.Applied || state.Rate != 8000000 || state.Delay != 15*time.Millisecond || state.Loss < 0.99 {
			t.Fatalf("incorrect one-way profile %+v", state)
		}
	}
	conflict, err := fault.ApplySiteLinkProfile(ctx, link, fault.NetworkProfile{HelperImage: helper, Loss: 100})
	if conflict != nil {
		siteCleanup(t, conflict.Restore)
	}
	if err == nil || conflict != nil {
		t.Fatal("duplicate site link ownership")
	}
	siteCheck(t, paced.Restore(ctx))
	az, err := fault.ApplyZoneProfile(ctx, source, "b", fault.NetworkProfile{HelperImage: helper, Plane: ceph.PublicNetworkPlane, Delay: 5 * time.Millisecond})
	if az != nil {
		siteCleanup(t, az.Restore)
	}
	siteCheck(t, err)
	// Open fresh TCP connections from the receiver to the native OSD.
	// Its SYN-ACK traverses the sender's AZ router and the site profile.
	native, err := harness.ObserveCluster(source).DaemonAddresses(ctx)
	siteCheck(t, err)
	target, err := harness.EntityAddrPort(native.OSDs[0].Public, "v2")
	siteCheck(t, err)
	probe := harness.NewZoneProbe(t, ctx, "receiver", remote.receiver.GetContainerID())
	measure := func() harness.ZoneRTT {
		sample, err := probe.ConnectRTT(ctx, target, 12, time.Second)
		siteCheck(t, err)
		siteCheck(t, harness.ZoneComplete(sample))
		return sample
	}
	azOnly := measure()
	delayed, err := fault.ApplySiteLinkProfile(ctx, link, fault.NetworkProfile{HelperImage: helper, Delay: 25 * time.Millisecond})
	if delayed != nil {
		siteCleanup(t, delayed.Restore)
	}
	siteCheck(t, err)
	combined := measure()
	siteCheck(t, harness.CheckZoneShaped(azOnly, combined, 25*time.Millisecond))
	siteCheck(t, delayed.Restore(ctx))
	siteCheck(t, harness.CheckZoneControl(azOnly, measure()))
	t.Logf("receiver to OSD RTT with AZ %.2f ms, AZ plus site %.2f ms", azOnly.Median, combined.Median)
	cut, err := fault.ApplySiteLinkProfile(ctx, link, fault.NetworkProfile{HelperImage: helper, Loss: 100, Direction: fault.BothDirections})
	if cut != nil {
		siteCleanup(t, cut.Restore)
	}
	siteCheck(t, err)
	next := remote.write(41)
	fsCommand(sourceClient, sourceFS.FilesystemName, "membership-checkpoint", "site-cut", "backup-2")
	second := harness.CephFSReadSourceSnapshot(t, ctx, sourceClient, sourceFS.FilesystemName, script, "/federation", "backup-2")
	archive("backup-2")
	control.verify(control.write(92))
	harness.VerifyRBDBytes(t, ctx, destinationClient, "remote/checkpoint", harness.RBDMultiClusterPayload(1<<20, 17))
	fsCommand(destinationClient, destinationFS.FilesystemName, "snapshot-state", "backup-2", "absent")
	for _, path := range link.Paths {
		id := path.Daemon.GetContainerID()
		network := harness.StaticFacts(path.Peer).NetworkName
		dropped := false
		for _, p := range cut.Profiles {
			if p.ContainerID == id && p.NetworkName == network {
				status, err := p.Status(ctx)
				siteCheck(t, err)
				t.Logf("peer bridge %s daemon %s drops=%d", network, id, status.Drops)
				dropped = status.Applied && status.Drops > 0
			}
		}
		if !dropped {
			t.Fatalf("no drops on %s/%s", network, id)
		}
	}
	siteCheck(t, cut.Restore(ctx))
	status, err := az.Status(ctx)
	siteCheck(t, err)
	if !status.Applied || status.Delay != 5*time.Millisecond {
		t.Fatal("lost independent AZ profile")
	}
	siteCheck(t, az.Restore(ctx))
	siteCheck(t, harness.CheckZoneShaped(measure(), azOnly, 5*time.Millisecond))
	remote.verify(next)
	harness.CephFSWaitObservedSnapshot(t, ctx, mirror, sourceClient, script, expected, "/federation", second)
	verify("backup-2")
	if !zoned {
		held, err := fault.PauseZone(ctx, source, "b")
		if held != nil {
			siteCleanup(t, held.Restore)
		}
		siteCheck(t, err)
		refused, err := fault.CrashSite(ctx, fault.Site{local, source})
		if refused != nil || err == nil {
			t.Fatalf("crash reached an earlier cluster before refusal: %v %v", refused, err)
		}
		state, err := local.Container.State(ctx)
		siteCheck(t, err)
		if !state.Running {
			t.Fatal("refused site crash killed the first cluster's MON")
		}
		partial, err := fault.PauseSite(ctx, fault.Site{local, source})
		if partial != nil {
			siteCleanup(t, partial.Restore)
		}
		if err == nil || partial == nil {
			t.Fatal("expected partial site pause")
		}
		siteCheck(t, partial.Restore(ctx))
		osd, err := harness.OSDContainers(t, source)[0].State(ctx)
		siteCheck(t, err)
		if !osd.Paused {
			t.Fatal("site recovery resumed the AZ owner's OSD")
		}
		siteCheck(t, held.Restore(ctx))
		return
	}
	for _, crash := range []bool{false, true} {
		inject := fault.PauseSite
		if crash {
			inject = fault.CrashSite
		}
		before, err := source.Container.State(ctx)
		siteCheck(t, err)
		status := []string{"timeout", "5", "ceph", "status"}
		code, output, err := harness.SessionExec(ctx, sourceClient, status...)
		siteCheck(t, err)
		if code != 0 {
			t.Fatalf("ceph status before the outage exited %d: %s", code, output)
		}
		lease, err := inject(ctx, link.From)
		if lease != nil {
			siteCleanup(t, lease.Restore)
		}
		siteCheck(t, err)
		for _, ctr := range []testcontainers.Container{source.Container, local.Container, control.receiver, daemon} {
			state, err := ctr.State(ctx)
			siteCheck(t, err)
			if !slices.Contains(lease.ContainerIDs, ctr.GetContainerID()) || state.Running == crash || state.Paused == crash {
				t.Fatalf("unexpected process state %+v", state)
			}
		}
		for _, ctr := range []testcontainers.Container{sourceClient, localClient, remote.receiver, destination.Container} {
			state, err := ctr.State(ctx)
			siteCheck(t, err)
			if !state.Running || state.Paused || slices.Contains(lease.ContainerIDs, ctr.GetContainerID()) {
				t.Fatal("affected external endpoint")
			}
		}
		code, output, err = harness.SessionExec(ctx, sourceClient, status...)
		siteCheck(t, err)
		// timeout exits 124 when it ends the command; other codes do not show
		// that the site is unreachable.
		if code != 124 && (code == 0 || !strings.Contains(output, "RADOS timed out")) {
			t.Fatalf("ceph status during the outage exited %d, want a timeout: %s", code, output)
		}
		harness.VerifyRBDBytes(t, ctx, destinationClient, "remote/checkpoint", next)
		cancelled, stop := context.WithCancel(ctx)
		stop()
		if err := lease.Restore(cancelled); err == nil {
			t.Fatal("cancelled recovery succeeded")
		}
		siteCheck(t, lease.Restore(ctx))
		after, err := source.Container.State(ctx)
		siteCheck(t, err)
		if (after.StartedAt == before.StartedAt) == crash {
			t.Fatal("unexpected MON restart")
		}
		for _, c := range link.From {
			siteCheck(t, harness.ObserveCluster(c).WaitForClean(ctx))
		}
		next = remote.write(int(next[0]) + 5)
		remote.verify(next)
	}
	mgr := harness.ManagerHandle(t, ctx, source, "a")
	id := mgr.GetContainerID()
	checkPeer := func(want bool) {
		t.Helper()
		layout, err := destination.Zones(ctx)
		siteCheck(t, err)
		found := false
		for _, z := range layout.Zones {
			for _, m := range z.Members {
				found = found || m.ContainerID == id
			}
		}
		if found != want || len(layout.Unzoned) != 0 {
			t.Fatalf("peer enrolled %t, want %t, unzoned %v", found, want, layout.Unzoned)
		}
	}
	checkPeer(true)
	siteCheck(t, mgr.Stop(ctx, nil))
	checkPeer(false)
	harness.RegionalClient(t, ctx, destination, "b")
	siteCheck(t, mgr.Start(ctx))
	checkPeer(true)
	_, err = source.AddManager(ctx, "replacement")
	siteCheck(t, err)
	siteCheck(t, mgr.Remove(ctx))
	checkPeer(false)
}

func checkSiteHelperOwners(t *testing.T, ctx context.Context, source *ceph.Container, lease *fault.SiteLinkLease) {
	t.Helper()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	siteCheck(t, err)
	defer func() { _ = docker.Close() }()
	list, err := docker.ContainerList(ctx, mobycl.ContainerListOptions{Filters: mobycl.Filters{}.Add("label", "org.testcontainers.ceph.role=netem-helper")})
	siteCheck(t, err)
	// Both outbound paths send from source. The mirror owns its daemon,
	// so read the cluster label from the source MON.
	mon, err := docker.ContainerInspect(ctx, source.GetContainerID(), mobycl.ContainerInspectOptions{})
	siteCheck(t, err)
	owner := mon.Container.Config.Labels[regionalOwnerLabel]
	for _, profile := range lease.Profiles {
		found := false
		for _, h := range list.Items {
			if h.HostConfig.NetworkMode == "container:"+profile.ContainerID {
				found = true
				if owner == "" || h.Labels[regionalOwnerLabel] != owner {
					t.Fatal("site helper does not belong to the sender's cluster")
				}
			}
		}
		if !found {
			t.Fatalf("no helper for sender %s", profile.ContainerID)
		}
	}
}

func TestSiteTermination(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	for _, apply := range []func(context.Context, fault.Site) (*fault.SiteLease, error){fault.PauseSite, fault.CrashSite} {
		cluster := harness.NewRegionalCluster(t, ceph.Run, ceph.WithZoneConfig(harness.RegionalZoneConfig(t)), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithInitialOSDs(ceph.OSDConfig{Zone: "b"})))
		lease, err := apply(ctx, fault.Site{cluster})
		siteCheck(t, err)
		siteCheck(t, cluster.Terminate(ctx))
		siteCheck(t, lease.Restore(ctx))
	}
}

// A failed readiness check comes after both bridge enrollments. Removing
// the partial receiver must leave exactly the setup clients and their routes.
func TestSitePartialStart(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	source, src := harness.SiteCluster(t, true)
	dest, dst := harness.SiteCluster(t, true)
	const pool = "site-partial"
	harness.RBDMultiClusterPool(t, ctx, source, src, pool)
	harness.RBDMultiClusterPool(t, ctx, dest, dst, pool)
	m, err := rbdmirror.Run(ctx, harness.NativeMirrorImage(t, "rbd-aux", harness.StaticFacts(source).Images.RBDAux), rbdmirror.WithConfig(rbdmirror.Config{Source: source, Destination: dest, Pool: pool, NoInitialDaemons: true}))
	if m != nil {
		siteCleanup(t, func(ctx context.Context) error { return m.Terminate(ctx) })
	}
	siteCheck(t, err)
	original := map[*ceph.Container]ceph.ZoneLayout{}
	for _, c := range []*ceph.Container{source, dest} {
		layout, err := c.Zones(ctx)
		siteCheck(t, err)
		original[c] = layout
	}
	d, err := m.AddDaemon(ctx, "partial", testcontainers.WithWaitStrategy(wait.ForExec([]string{"sh", "-c", "exit 1"}).WithStartupTimeout(2*time.Second)))
	if err == nil || d == nil {
		t.Fatalf("want owned partial start: %v", err)
	}
	for c := range original {
		layout, err := c.Zones(ctx)
		siteCheck(t, err)
		harness.ZoneMemberByContainer(t, layout, d.GetContainerID())
	}
	siteCheck(t, d.Remove(ctx))
	for c, before := range original {
		after, err := c.Zones(ctx)
		siteCheck(t, err)
		if len(after.Unzoned) != 0 || !slices.Equal(before.Routes, after.Routes) {
			t.Fatal("partial start left routes or unzoned endpoints")
		}
		for i, z := range after.Zones {
			if !slices.Equal(before.Zones[i].Members, z.Members) {
				t.Fatal("partial start changed membership")
			}
		}
	}

	// A stopped receiver has only a configured endpoint. Restore must
	// complete before Start and leave route installation to the next start.
	receiver, err := m.AddDaemon(ctx, "restart")
	siteCheck(t, err)
	for _, crash := range []bool{false, true} {
		link, err := receiver.InterruptPeerLink(ctx)
		siteCheck(t, err)
		restart := receiver.Start
		if crash {
			lease, err := fault.CrashSite(ctx, fault.Site{dest})
			if lease != nil {
				siteCleanup(t, lease.Restore)
			}
			siteCheck(t, err)
			restart = lease.Restore
		} else {
			siteCheck(t, receiver.Stop(ctx, nil))
		}
		siteCheck(t, link.Restore(ctx))
		siteCheck(t, link.Restore(ctx))
		state, err := receiver.State(ctx)
		siteCheck(t, err)
		if state.Running {
			t.Fatal("link restoration started the receiver")
		}
		siteCheck(t, restart(ctx))
		for c := range original {
			layout, err := c.Zones(ctx)
			siteCheck(t, err)
			if len(layout.Unzoned) != 0 {
				t.Fatalf("unenrolled after restart: %v", layout.Unzoned)
			}
			harness.ZoneMemberByContainer(t, layout, receiver.GetContainerID())
		}
	}
	// A peer OSD can exit without running its stop hooks. Detaching a
	// receiver must not try to remove routes in the dead namespace.
	extra, err := m.AddDaemon(ctx, "withdraw")
	siteCheck(t, err)
	osds, err := source.OSDs(ctx)
	siteCheck(t, err)
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	siteCheck(t, err)
	defer func() { _ = docker.Close() }()
	_, err = docker.ContainerKill(ctx, osds[0].GetContainerID(), mobycl.ContainerKillOptions{Signal: "KILL"})
	siteCheck(t, err)
	siteCheck(t, extra.Stop(ctx, nil))
	siteCheck(t, extra.Remove(ctx))
	siteCheck(t, osds[0].Start(ctx))
	layout, err := source.Zones(ctx)
	siteCheck(t, err)
	harness.ZoneMemberByContainer(t, layout, osds[0].GetContainerID())
	harness.ZoneMemberByContainer(t, layout, receiver.GetContainerID())

	if _, err := receiver.InterruptPeerLink(ctx); err != nil {
		t.Fatal(err)
	}
	siteCheck(t, receiver.Stop(ctx, nil))
	siteCheck(t, m.Terminate(ctx))
}
