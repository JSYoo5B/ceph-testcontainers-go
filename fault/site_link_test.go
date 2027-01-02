package fault

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/testcontainers/testcontainers-go"
)

// linkFixture is two clusters whose replication endpoints are all on the
// fake's one bridge, tc-public. Only the netem backend is fake; the rosters,
// the mirror relationship and the reservations are the production ones.
type linkFixture struct {
	netem      *fakeNetem
	home, peer *ceph.Container
}

// endpoint adds a container with the address 10.88.0.<host> to the bridge.
func (f *linkFixture) endpoint(id string, host int) testcontainers.Container {
	f.netem.targets[id] = &fakeNetemTarget{running: true, mode: "tc-public", sandbox: 1,
		namespace: f.netem.namespace(linkAddress(host).String(), fmt.Sprintf("02:42:0a:58:00:%02x", host))}
	return pauseTestContainer{id: id}
}

func linkAddress(host int) netip.Addr { return netip.AddrFrom4([4]byte{10, 88, 0, byte(host)}) }

func linkCluster(name, network string, osds ...testcontainers.Container) *ceph.Container {
	c := testhelper.TestCluster(pauseTestContainer{id: name + "-control"}, testhelper.TestConfig{NetworkName: network, StartupTimeout: time.Second})
	handles := map[int]*ceph.OSDContainer{}
	for id, osd := range osds {
		handles[id] = &ceph.OSDContainer{ID: id, Container: osd}
	}
	testhelper.TestReplaceOSDs(c, handles)
	return c
}

func (f *linkFixture) apply(t *testing.T, link SiteLink, direction NetworkDirection, backend netemBackend) (*SiteLinkLease, error) {
	t.Helper()
	return applySiteLinkProfile(t.Context(), link, NetworkProfile{HelperImage: "netem-helper:test", Loss: 100, Direction: direction},
		func(*ceph.Container) netemBackend { return backend })
}

// mirrorFixture has one mirror daemon of home on the public bridge of peer,
// which has a MON, peer-control, and two OSDs there.
func mirrorFixture(t *testing.T) (*linkFixture, ReplicationPath) {
	t.Helper()
	f := &linkFixture{netem: newFakeNetem()}
	daemon := f.endpoint("mirror", 20)
	f.endpoint("peer-control", 29)
	f.home = linkCluster("home", "tc-home")
	f.peer = linkCluster("peer", "tc-public", f.endpoint("peer-osd-0", 30), f.endpoint("peer-osd-1", 31))
	var request testcontainers.GenericContainerRequest
	if err := servicehook.Replication(f.home, f.peer, true)(&request); err != nil {
		t.Fatal(err)
	}
	for _, hooks := range request.LifecycleHooks {
		for _, started := range hooks.PostStarts {
			if err := started(t.Context(), daemon); err != nil {
				t.Fatal(err)
			}
		}
	}
	return f, ReplicationPath{Home: f.home, Peer: f.peer, Daemon: daemon}
}

// gatewayFixture has one gateway of each cluster on a multisite HTTP bridge.
func gatewayFixture(t *testing.T, check func(context.Context, faulthook.MultisiteLink) error) (*linkFixture, ReplicationPath) {
	t.Helper()
	f := &linkFixture{netem: newFakeNetem()}
	gateway, receiver := f.endpoint("home-rgw", 20), f.endpoint("peer-rgw", 30)
	f.home, f.peer = linkCluster("home", "tc-home"), linkCluster("peer", "tc-peer")
	testhelper.TestRecordService(f.home, "rgw", gateway)
	testhelper.TestRecordService(f.peer, "rgw", receiver)
	return f, ReplicationPath{Home: f.home, Peer: f.peer, Daemon: faulthook.BindMultisite(gateway, check), PeerGateway: receiver, HTTPNetwork: "tc-public"}
}

// planned maps each shaped container to the peers that its profile selects.
func planned(lease *SiteLinkLease) map[string][]string {
	plan := map[string][]string{}
	for _, part := range lease.Profiles {
		for _, peer := range part.Peers {
			plan[part.ContainerID] = append(plan[part.ContainerID], peer.Addr.String())
		}
		slices.Sort(plan[part.ContainerID])
	}
	return plan
}

func TestSiteLinkPlansBothEndsInEveryDirection(t *testing.T) {
	admit := func(context.Context, faulthook.MultisiteLink) error { return nil }
	for kind, test := range map[string]struct {
		fixture            func() (*linkFixture, ReplicationPath)
		forward, backwards map[string][]string // what the path's own end and its peers send
	}{
		"mirror": {func() (*linkFixture, ReplicationPath) { return mirrorFixture(t) },
			map[string][]string{"mirror": {"10.88.0.29", "10.88.0.30", "10.88.0.31"}},
			map[string][]string{"peer-control": {"10.88.0.20"}, "peer-osd-0": {"10.88.0.20"}, "peer-osd-1": {"10.88.0.20"}}},
		"gateways": {func() (*linkFixture, ReplicationPath) { return gatewayFixture(t, admit) },
			map[string][]string{"home-rgw": {"10.88.0.30"}},
			map[string][]string{"peer-rgw": {"10.88.0.20"}}},
	} {
		both := maps.Clone(test.forward)
		maps.Copy(both, test.backwards)
		for _, end := range []struct {
			name              string
			from              func(*linkFixture) Site
			to                func(*linkFixture) Site
			outbound, inbound map[string][]string
		}{
			{"from home", func(f *linkFixture) Site { return Site{f.home} }, func(f *linkFixture) Site { return Site{f.peer} }, test.forward, test.backwards},
			{"from peer", func(f *linkFixture) Site { return Site{f.peer} }, func(f *linkFixture) Site { return Site{f.home} }, test.backwards, test.forward},
		} {
			for direction, want := range map[NetworkDirection]map[string][]string{Outbound: end.outbound, Inbound: end.inbound, BothDirections: both} {
				t.Run(fmt.Sprintf("%s %s %v", kind, end.name, direction), func(t *testing.T) {
					f, path := test.fixture()
					// A repeated path selects the same peers again.
					lease, err := f.apply(t, SiteLink{From: end.from(f), To: end.to(f), Paths: []ReplicationPath{path, path}}, direction, f.netem)
					if err != nil {
						t.Fatal(err)
					}
					if got := planned(lease); !maps.EqualFunc(got, want, slices.Equal) {
						t.Fatalf("shaped %v, want %v", got, want)
					}
					if err := lease.Restore(t.Context()); err != nil || f.netem.liveHelpers() != 0 {
						t.Fatalf("Restore left %d helpers: %v", f.netem.liveHelpers(), err)
					}
					for id := range want {
						if root := f.netem.root(id); root != nil {
							t.Errorf("Restore left %+v on %s", root, id)
						}
					}
				})
			}
		}
	}
}

func TestSiteLinkRefusesPathsBeforeAnyHelper(t *testing.T) {
	outside := errors.New("the gateway left the zone")
	admit := func(context.Context, faulthook.MultisiteLink) error { return nil }
	for name, test := range map[string]struct {
		check func(context.Context, faulthook.MultisiteLink) error // nil for a mirror path
		edit  func(*linkFixture, *ReplicationPath)
		want  error
	}{
		"path within one site":      {nil, func(f *linkFixture, p *ReplicationPath) { p.Peer = f.home }, ceph.ErrInvalidRequest},
		"path to a third cluster":   {nil, func(_ *linkFixture, p *ReplicationPath) { p.Peer = linkCluster("third", "tc-third") }, ceph.ErrInvalidRequest},
		"no daemon":                 {nil, func(_ *linkFixture, p *ReplicationPath) { p.Daemon = nil }, ceph.ErrInvalidRequest},
		"daemon of no cluster":      {nil, func(f *linkFixture, p *ReplicationPath) { p.Daemon = f.endpoint("foreign", 40) }, ceph.ErrInvalidRequest},
		"mirror over an HTTP path":  {nil, func(_ *linkFixture, p *ReplicationPath) { p.HTTPNetwork = "tc-public" }, ceph.ErrInvalidRequest},
		"stopped receiver":          {nil, func(f *linkFixture, _ *ReplicationPath) { f.netem.targets["peer-osd-1"].running = false }, ceph.ErrInvalidRequest},
		"no HTTP bridge":            {admit, func(_ *linkFixture, p *ReplicationPath) { p.HTTPNetwork = "" }, ceph.ErrInvalidRequest},
		"home's bridge as HTTP":     {admit, func(_ *linkFixture, p *ReplicationPath) { p.HTTPNetwork = "tc-home" }, ceph.ErrInvalidRequest},
		"peer's bridge as HTTP":     {admit, func(_ *linkFixture, p *ReplicationPath) { p.HTTPNetwork = "tc-peer" }, ceph.ErrInvalidRequest},
		"foreign peer gateway":      {admit, func(f *linkFixture, p *ReplicationPath) { p.PeerGateway = f.endpoint("foreign", 40) }, ceph.ErrInvalidRequest},
		"gateway without multisite": {admit, func(_ *linkFixture, p *ReplicationPath) { p.Daemon = pauseTestContainer{id: "home-rgw"} }, ceph.ErrInvalidRequest},
		"refused by multisite":      {func(context.Context, faulthook.MultisiteLink) error { return outside }, func(*linkFixture, *ReplicationPath) {}, outside},
	} {
		t.Run(name, func(t *testing.T) {
			var f *linkFixture
			var path ReplicationPath
			if test.check == nil {
				f, path = mirrorFixture(t)
			} else {
				f, path = gatewayFixture(t, test.check)
			}
			test.edit(f, &path)
			lease, err := f.apply(t, SiteLink{From: Site{f.home}, To: Site{f.peer}, Paths: []ReplicationPath{path}}, BothDirections, f.netem)
			if lease != nil || !errors.Is(err, test.want) || len(f.netem.helpers) != 0 {
				t.Fatalf("lease %v with %d helpers: %v", lease, len(f.netem.helpers), err)
			}
		})
	}
}

func TestSiteLinkChecksTheSelectedGateways(t *testing.T) {
	var checked []faulthook.MultisiteLink
	f, path := gatewayFixture(t, func(_ context.Context, link faulthook.MultisiteLink) error {
		checked = append(checked, link)
		return nil
	})
	lease, err := f.apply(t, SiteLink{From: Site{f.home}, To: Site{f.peer}, Paths: []ReplicationPath{path}}, Outbound, f.netem)
	if err != nil {
		t.Fatal(err)
	}
	if want := (faulthook.MultisiteLink{Home: f.home, Peer: f.peer, Network: "tc-public", Sender: "home-rgw", Receiver: "peer-rgw"}); !slices.Equal(checked, []faulthook.MultisiteLink{want}) {
		t.Fatalf("checked %+v, want %+v once", checked, want)
	}
	if err := lease.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// The kernel refuses the change of the second endpoint, which leaves nothing
// to restore there, or makes it and the reply is lost, which leaves the effect
// in the lease.
func TestSiteLinkPartialLeaseRestoresEveryEffect(t *testing.T) {
	lost := errors.New("the reply of tc was lost")
	for name, test := range map[string]struct {
		lost   error
		want   error
		shaped int
	}{"refused": {nil, ceph.ErrNativeFailure, 1}, "lost reply": {lost, lost, 2}} {
		t.Run(name, func(t *testing.T) {
			f, path := mirrorFixture(t)
			backend := &secondEndpointNetem{fakeNetem: f.netem, lost: test.lost}
			link := SiteLink{From: Site{f.home}, To: Site{f.peer}, Paths: []ReplicationPath{path}}
			lease, err := f.apply(t, link, Inbound, backend)
			if lease == nil || !errors.Is(err, test.want) || len(lease.Profiles) != test.shaped {
				t.Fatalf("partial lease %+v: %v", lease, err)
			}
			roots := func() (n int) {
				for _, id := range []string{"peer-control", "peer-osd-0", "peer-osd-1"} {
					if f.netem.root(id) != nil {
						n++
					}
				}
				return n
			}
			shaped := roots()
			if held := testhelper.TestFaults(f.peer, faulthook.NetworkProfile); shaped != test.shaped || len(held) != test.shaped {
				t.Fatalf("%d endpoints are shaped and the cluster holds %v, want %d", shaped, held, test.shaped)
			}
			if err := lease.Restore(t.Context()); err != nil {
				t.Fatal(err)
			}
			if roots() != 0 || f.netem.liveHelpers() != 0 {
				t.Fatalf("Restore left an effect or one of %d helpers", f.netem.liveHelpers())
			}
			requireNoRegistryEntry(t, f.peer)
		})
	}
}

// secondEndpointNetem fails the root qdisc of the second shaped endpoint: the
// kernel makes the change and lost replaces its reply, or refuses it without lost.
type secondEndpointNetem struct {
	*fakeNetem
	lost  error
	roots int
}

func (n *secondEndpointNetem) run(ctx context.Context, helper testcontainers.Container, label string, argv ...string) (supervised.Report, error) {
	if slices.Contains(argv, "add") && slices.Contains(argv, "root") {
		if n.roots++; n.roots == 2 {
			if n.lost == nil {
				return supervised.Report{ExitCode: 2, Stderr: []byte("RTNETLINK answers: Device or resource busy")}, nil
			}
			if report, err := n.fakeNetem.run(ctx, helper, label, argv...); err != nil || report.ExitCode != 0 {
				return report, err
			}
			return supervised.Report{}, n.lost
		}
	}
	return n.fakeNetem.run(ctx, helper, label, argv...)
}
