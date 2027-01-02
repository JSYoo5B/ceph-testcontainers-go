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

func TestMultiClusterSiteReplication(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "bridge") {
		t.Run(mode.Name, func(t *testing.T) {
			t.Run("regional", testRegionalSites)
			t.Run("mixed", testMixedSites)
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

// siteImage is the image "checkpoint" of one pool, mirrored from source.
type siteImage struct {
	receiver                        *rbdmirror.Daemon
	name                            string
	sourceClient, destinationClient testcontainers.Container
}

const siteImageSize = 1 << 20

// write replaces the image at the source, takes a mirror snapshot and returns
// the payload that the destination must receive.
func (m siteImage) write(t *testing.T, ctx context.Context, seed int) []byte {
	t.Helper()
	payload := harness.RBDMultiClusterPayload(siteImageSize, seed)
	harness.RBDMultiClusterWriteRange(t, ctx, m.sourceClient, m.name, siteImageSize, 0, payload)
	harness.ExecCommand(t, ctx, m.sourceClient, "rbd", "mirror", "image", "snapshot", m.name)
	harness.VerifyRBDBytes(t, ctx, m.sourceClient, m.name, payload)
	return payload
}

func (m siteImage) verify(t *testing.T, ctx context.Context, payload []byte) {
	t.Helper()
	harness.RBDMultiClusterWaitMirror(t, ctx, m.destinationClient, m.name, payload)
}

// siteMirror mirrors a new pool and returns its image and the first payload
// once the destination has it.
func siteMirror(t *testing.T, ctx context.Context, source, destination *ceph.Container, sourceClient, destinationClient testcontainers.Container, pool string) (siteImage, []byte) {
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
	image := siteImage{receiver: d, name: pool + "/checkpoint", sourceClient: sourceClient, destinationClient: destinationClient}
	payload := harness.RBDMultiClusterPayload(siteImageSize, 17)
	siteCheck(t, sourceClient.CopyToContainer(ctx, payload, "/tmp/site-seed", 0600))
	harness.ExecCommand(t, ctx, sourceClient, "rbd", "import", "/tmp/site-seed", image.name, "--object-size", "1M", "--image-feature", "layering,exclusive-lock", "--no-progress")
	siteCheck(t, m.EnableImage(ctx, "checkpoint"))
	image.verify(t, ctx, payload)
	return image, payload
}

// siteFixture replicates the RBD pool "remote" and the CephFS directory
// /federation from a zoned source to destination. local receives the RBD pool
// "local" from the same source and shares its site, so replication to it must
// survive every fault of the site link.
type siteFixture struct {
	source, destination, local                   *ceph.Container
	sourceClient, destinationClient, localClient testcontainers.Container
	sourceFS, destinationFS                      *cephfs.Filesystem
	mirror                                       *cephfsmirror.Container
	daemon                                       *cephfsmirror.Daemon
	expected                                     cephfsmirror.DirectoryStatus
	remote, control                              siteImage
	// latest is the payload last written to the image of remote.
	latest []byte
	link   fault.SiteLink
	helper string
}

const siteScript = "/tmp/cephfs-intercluster.py"

// newSiteFixture returns once the first CephFS snapshot and both RBD images
// have arrived. Only the destination's zoning differs between the tests.
func newSiteFixture(t *testing.T, ctx context.Context, zonedDestination bool) *siteFixture {
	t.Helper()
	source, sourceClient := harness.SiteCluster(t, true)
	destination, destinationClient := harness.SiteCluster(t, zonedDestination)
	remote, payload := siteMirror(t, ctx, source, destination, sourceClient, destinationClient, "remote")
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
	for _, client := range []testcontainers.Container{sourceClient, destinationClient} {
		if err := client.CopyToContainer(ctx, []byte(harness.CephFSInterClusterScript), siteScript, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	f := &siteFixture{
		source: source, sourceClient: sourceClient, sourceFS: sourceFS,
		destination: destination, destinationClient: destinationClient, destinationFS: destinationFS,
		expected: expected, remote: remote, latest: payload, helper: harness.NetemImage(t),
	}

	f.sourceCommand(t, ctx, "seed")
	first := harness.CephFSReadSourceSnapshot(t, ctx, sourceClient, sourceFS.FilesystemName, siteScript, "/federation", "backup-1")
	f.archive(t, ctx, "backup-1")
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
	f.mirror, f.daemon, f.expected.PeerID = mirror, mirror.Daemons()[0], peers[0]
	harness.CephFSWaitObservedSnapshot(t, ctx, mirror, sourceClient, siteScript, f.expected, "/federation", first)
	f.verify(t, ctx, "backup-1")

	f.local, f.localClient = harness.SiteCluster(t, false)
	f.control, _ = siteMirror(t, ctx, source, f.local, sourceClient, f.localClient, "local")
	f.link = fault.SiteLink{From: fault.Site{source, f.local}, To: fault.Site{destination}, Paths: []fault.ReplicationPath{
		{Home: destination, Peer: source, Daemon: remote.receiver},
		{Home: source, Peer: destination, Daemon: f.daemon},
	}}
	return f
}

func (f *siteFixture) sourceCommand(t *testing.T, ctx context.Context, args ...string) {
	t.Helper()
	harness.MultiClusterExecOutput(t, ctx, f.sourceClient, append([]string{"python3", siteScript, f.sourceFS.FilesystemName}, args...)...)
}

func (f *siteFixture) destinationCommand(t *testing.T, ctx context.Context, args ...string) {
	t.Helper()
	harness.MultiClusterExecOutput(t, ctx, f.destinationClient, append([]string{"python3", siteScript, f.destinationFS.FilesystemName}, args...)...)
}

// archive captures a source snapshot with the source client and hands it to
// the destination client, which compares it with the mirrored copy in verify.
func (f *siteFixture) archive(t *testing.T, ctx context.Context, name string) {
	t.Helper()
	path := "/tmp/cephfs-path-" + name + ".json"
	f.sourceCommand(t, ctx, "archive", "/federation/.snap/"+name, path)
	siteCheck(t, f.destinationClient.CopyToContainer(ctx, harness.MultiClusterReadFile(t, ctx, f.sourceClient, path), path, 0o600))
}

func (f *siteFixture) verify(t *testing.T, ctx context.Context, name string) {
	t.Helper()
	f.destinationCommand(t, ctx, harness.CephFSVerifyMirror(t, ctx, f.source, name, "/tmp/cephfs-path-"+name+".json")...)
}

// testRegionalSites runs every contract that needs a zoned destination.
func testRegionalSites(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Minute)
	defer cancel()
	f := newSiteFixture(t, ctx, true)
	testSiteLink(t, ctx, f)
	t.Run("pause site", func(t *testing.T) { testSiteOutage(t, ctx, f, fault.PauseSite, false) })
	t.Run("crash site", func(t *testing.T) { testSiteOutage(t, ctx, f, fault.CrashSite, true) })
	t.Run("manager enrollment", func(t *testing.T) { testSiteManagerEnrollment(t, ctx, f) })
}

// testMixedSites replicates to a destination without zones.
func testMixedSites(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Minute)
	defer cancel()
	f := newSiteFixture(t, ctx, false)
	testSiteLink(t, ctx, f)
	t.Run("site fault over a paused zone", func(t *testing.T) { testSiteFaultOverPausedZone(t, ctx, f) })
}

// testSiteLink runs the contracts of the link itself, which do not depend on
// the zoning of the destination.
func testSiteLink(t *testing.T, ctx context.Context, f *siteFixture) {
	t.Run("peer links and placement", func(t *testing.T) { testSitePeerLinks(t, ctx, f) })
	t.Run("one-way profile", func(t *testing.T) { testSiteProfile(t, ctx, f) })
	t.Run("zone profile under site faults", func(t *testing.T) { testSiteFaultsOverZoneProfile(t, ctx, f) })
}

func testSitePeerLinks(t *testing.T, ctx context.Context, f *siteFixture) {
	for _, interrupt := range []func(context.Context) (*fault.NetworkInterruption, error){f.remote.receiver.InterruptPeerLink, f.daemon.InterruptPeerLink} {
		lease, err := interrupt(ctx)
		if lease != nil {
			siteCleanup(t, lease.Restore)
		}
		siteCheck(t, err)
		siteCheck(t, lease.Restore(ctx))
	}
	layout, err := f.source.Zones(ctx)
	siteCheck(t, err)
	peer, _ := harness.ZoneMemberByContainer(t, layout, f.remote.receiver.GetContainerID())
	home, _ := harness.ZoneMemberByContainer(t, layout, f.daemon.GetContainerID())
	if len(layout.Unzoned) != 0 || !strings.HasPrefix(peer.Name, "peer.") || strings.HasPrefix(home.Name, "peer.") {
		t.Fatalf("unexpected placement %+v", layout)
	}
}

// testSiteProfile shapes only the source's outbound paths and refuses a second
// owner of the same link.
func testSiteProfile(t *testing.T, ctx context.Context, f *siteFixture) {
	paced, err := fault.ApplySiteLinkProfile(ctx, f.link, fault.NetworkProfile{HelperImage: f.helper, Delay: 15 * time.Millisecond, Rate: 8000000, Loss: 1})
	if paced != nil {
		siteCleanup(t, paced.Restore)
	}
	siteCheck(t, err)
	checkSiteHelperOwners(t, ctx, f.source, paced)
	for _, profile := range paced.Profiles {
		state, err := profile.Status(ctx)
		siteCheck(t, err)
		if !state.Applied || state.Rate != 8000000 || state.Delay != 15*time.Millisecond || state.Loss < 0.99 {
			t.Fatalf("incorrect one-way profile %+v", state)
		}
	}
	conflict, err := fault.ApplySiteLinkProfile(ctx, f.link, fault.NetworkProfile{HelperImage: f.helper, Loss: 100})
	if conflict != nil {
		siteCleanup(t, conflict.Restore)
	}
	if err == nil || conflict != nil {
		t.Fatal("duplicate site link ownership")
	}
	siteCheck(t, paced.Restore(ctx))
}

// testSiteFaultsOverZoneProfile keeps a zone profile of the source installed
// while the site link is delayed and then cut. Both site faults must leave it.
func testSiteFaultsOverZoneProfile(t *testing.T, ctx context.Context, f *siteFixture) {
	az, err := fault.ApplyZoneProfile(ctx, f.source, "b", fault.NetworkProfile{HelperImage: f.helper, Plane: ceph.PublicNetworkPlane, Delay: 5 * time.Millisecond})
	if az != nil {
		siteCleanup(t, az.Restore)
	}
	siteCheck(t, err)
	// Open fresh TCP connections from the receiver to the native OSD.
	// Its SYN-ACK traverses the sender's AZ router and the site profile.
	native, err := harness.ObserveCluster(f.source).DaemonAddresses(ctx)
	siteCheck(t, err)
	target, err := harness.EntityAddrPort(native.OSDs[0].Public, "v2")
	siteCheck(t, err)
	probe := harness.NewZoneProbe(t, ctx, "receiver", f.remote.receiver.GetContainerID())
	measure := func(t *testing.T) harness.ZoneRTT {
		t.Helper()
		sample, err := probe.ConnectRTT(ctx, target, 12, time.Second)
		siteCheck(t, err)
		siteCheck(t, harness.ZoneComplete(sample))
		return sample
	}
	azOnly := measure(t)
	t.Run("added delay", func(t *testing.T) {
		delayed, err := fault.ApplySiteLinkProfile(ctx, f.link, fault.NetworkProfile{HelperImage: f.helper, Delay: 25 * time.Millisecond})
		if delayed != nil {
			siteCleanup(t, delayed.Restore)
		}
		siteCheck(t, err)
		combined := measure(t)
		siteCheck(t, harness.CheckZoneShaped(azOnly, combined, 25*time.Millisecond))
		siteCheck(t, delayed.Restore(ctx))
		siteCheck(t, harness.CheckZoneControl(azOnly, measure(t)))
		t.Logf("receiver to OSD RTT with AZ %.2f ms, AZ plus site %.2f ms", azOnly.Median, combined.Median)
	})
	t.Run("cut", func(t *testing.T) { testSiteCut(t, ctx, f) })
	status, err := az.Status(ctx)
	siteCheck(t, err)
	if !status.Applied || status.Delay != 5*time.Millisecond {
		t.Fatal("lost independent AZ profile")
	}
	siteCheck(t, az.Restore(ctx))
	siteCheck(t, harness.CheckZoneShaped(measure(t), azOnly, 5*time.Millisecond))
}

// testSiteCut writes to both replicas of the source while the link is cut.
// Only the local one may advance before the link returns.
func testSiteCut(t *testing.T, ctx context.Context, f *siteFixture) {
	cut, err := fault.ApplySiteLinkProfile(ctx, f.link, fault.NetworkProfile{HelperImage: f.helper, Loss: 100, Direction: fault.BothDirections})
	if cut != nil {
		siteCleanup(t, cut.Restore)
	}
	siteCheck(t, err)
	before := f.latest
	f.latest = f.remote.write(t, ctx, 41)
	f.sourceCommand(t, ctx, "membership-checkpoint", "site-cut", "backup-2")
	second := harness.CephFSReadSourceSnapshot(t, ctx, f.sourceClient, f.sourceFS.FilesystemName, siteScript, "/federation", "backup-2")
	f.archive(t, ctx, "backup-2")
	f.control.verify(t, ctx, f.control.write(t, ctx, 92))
	harness.VerifyRBDBytes(t, ctx, f.destinationClient, "remote/checkpoint", before)
	f.destinationCommand(t, ctx, "snapshot-state", "backup-2", "absent")
	for _, path := range f.link.Paths {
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
	f.remote.verify(t, ctx, f.latest)
	harness.CephFSWaitObservedSnapshot(t, ctx, f.mirror, f.sourceClient, siteScript, f.expected, "/federation", second)
	f.verify(t, ctx, "backup-2")
}

// testSiteFaultOverPausedZone checks that a site fault never takes over the
// zone fault that already owns the source's OSD.
func testSiteFaultOverPausedZone(t *testing.T, ctx context.Context, f *siteFixture) {
	held, err := fault.PauseZone(ctx, f.source, "b")
	if held != nil {
		siteCleanup(t, held.Restore)
	}
	siteCheck(t, err)
	refused, err := fault.CrashSite(ctx, fault.Site{f.local, f.source})
	if refused != nil || err == nil {
		t.Fatalf("crash reached an earlier cluster before refusal: %v %v", refused, err)
	}
	state, err := f.local.Container.State(ctx)
	siteCheck(t, err)
	if !state.Running {
		t.Fatal("refused site crash killed the first cluster's MON")
	}
	partial, err := fault.PauseSite(ctx, fault.Site{f.local, f.source})
	if partial != nil {
		siteCleanup(t, partial.Restore)
	}
	if err == nil || partial == nil {
		t.Fatal("expected partial site pause")
	}
	siteCheck(t, partial.Restore(ctx))
	osd, err := harness.OSDContainers(t, f.source)[0].State(ctx)
	siteCheck(t, err)
	if !osd.Paused {
		t.Fatal("site recovery resumed the AZ owner's OSD")
	}
	siteCheck(t, held.Restore(ctx))
}

// testSiteOutage stops every process of the source's site. restarts says
// whether the fault ends the processes, so that recovery starts them anew.
func testSiteOutage(t *testing.T, ctx context.Context, f *siteFixture, inject func(context.Context, fault.Site) (*fault.SiteLease, error), restarts bool) {
	before, err := f.source.Container.State(ctx)
	siteCheck(t, err)
	status := []string{"timeout", "5", "ceph", "status"}
	code, output, err := harness.SessionExec(ctx, f.sourceClient, status...)
	siteCheck(t, err)
	if code != 0 {
		t.Fatalf("ceph status before the outage exited %d: %s", code, output)
	}
	lease, err := inject(ctx, f.link.From)
	if lease != nil {
		siteCleanup(t, lease.Restore)
	}
	siteCheck(t, err)
	for _, ctr := range []testcontainers.Container{f.source.Container, f.local.Container, f.control.receiver, f.daemon} {
		state, err := ctr.State(ctx)
		siteCheck(t, err)
		if !slices.Contains(lease.ContainerIDs, ctr.GetContainerID()) || state.Running == restarts || state.Paused == restarts {
			t.Fatalf("unexpected process state %+v", state)
		}
	}
	for _, ctr := range []testcontainers.Container{f.sourceClient, f.localClient, f.remote.receiver, f.destination.Container} {
		state, err := ctr.State(ctx)
		siteCheck(t, err)
		if !state.Running || state.Paused || slices.Contains(lease.ContainerIDs, ctr.GetContainerID()) {
			t.Fatal("affected external endpoint")
		}
	}
	code, output, err = harness.SessionExec(ctx, f.sourceClient, status...)
	siteCheck(t, err)
	// timeout exits 124 when it ends the command; other codes do not show
	// that the site is unreachable.
	if code != 124 && (code == 0 || !strings.Contains(output, "RADOS timed out")) {
		t.Fatalf("ceph status during the outage exited %d, want a timeout: %s", code, output)
	}
	harness.VerifyRBDBytes(t, ctx, f.destinationClient, "remote/checkpoint", f.latest)
	cancelled, stop := context.WithCancel(ctx)
	stop()
	if err := lease.Restore(cancelled); err == nil {
		t.Fatal("cancelled recovery succeeded")
	}
	siteCheck(t, lease.Restore(ctx))
	after, err := f.source.Container.State(ctx)
	siteCheck(t, err)
	if (after.StartedAt == before.StartedAt) == restarts {
		t.Fatal("unexpected MON restart")
	}
	for _, c := range f.link.From {
		siteCheck(t, harness.ObserveCluster(c).WaitForClean(ctx))
	}
	f.latest = f.remote.write(t, ctx, int(f.latest[0])+5)
	f.remote.verify(t, ctx, f.latest)
}

// testSiteManagerEnrollment follows one manager of the source through stop,
// start and removal in the zones of the destination.
func testSiteManagerEnrollment(t *testing.T, ctx context.Context, f *siteFixture) {
	mgr := harness.ManagerHandle(t, ctx, f.source, "a")
	id := mgr.GetContainerID()
	checkPeer := func(want bool) {
		t.Helper()
		layout, err := f.destination.Zones(ctx)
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
	harness.RegionalClient(t, ctx, f.destination, "b")
	siteCheck(t, mgr.Start(ctx))
	checkPeer(true)
	_, err := f.source.AddManager(ctx, "replacement")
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
func TestMultiClusterSitePartialStart(t *testing.T) {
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
