package multisite

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

// newReplacementFixture is a synced pair on an HTTP bridge whose zone paths
// name both gateways.
func newReplacementFixture() (*Fixture, *rgwSyncCLI, *rgwLifecycleContainer) {
	f, cli, _, destination := newRGWSyncTestFixture()
	f.httpNetwork = &testcontainers.DockerNetwork{Name: "http", ID: "http-id"}
	f.enrolled = map[string]enrolledGateway{"source": enrollGateway(f.Source, "rgw-source"), "destination": enrollGateway(f.Destination, "rgw-destination")}
	return f, cli, destination
}

// committedStaging is the master's staging period with the committed policy.
func committedStaging(cli *rgwSyncCLI) map[string]any {
	staging := syncJSONClone(cli.current)
	staging["id"] = "realm:staging"
	return staging
}

// Every refusal leaves the old gateway running, the zone path valid and no
// replacement recorded.
func TestGatewayReplacementRefusesBeforeStoppingTheGateway(t *testing.T) {
	for name, test := range map[string]struct {
		zone, image string
		change      func(*testing.T, *Fixture, *rgwSyncCLI)
		want        string
		kind        error
		noCommand   bool
	}{
		"unknown zone": {zone: "other", want: "not attached and owned", noCommand: true},
		"removed zone": {change: func(_ *testing.T, f *Fixture, _ *rgwSyncCLI) {
			f.topology.removed = map[string]*rgwZoneRemoval{"destination": {detached: true, converged: true, gatewayRemoved: true, clientRemoved: true}}
		}, want: "not attached and owned", noCommand: true},
		"removal in progress": {change: func(_ *testing.T, f *Fixture, _ *rgwSyncCLI) {
			f.topology.removed = map[string]*rgwZoneRemoval{"destination": {}}
		}, want: "pending RGW zone removal", noCommand: true},
		"terminated":  {change: func(_ *testing.T, f *Fixture, _ *rgwSyncCLI) { f.closed = true }, want: "terminated", noCommand: true},
		"blank image": {image: " ", want: "must not be empty", noCommand: true},
		"wrong role": {image: "essential:1", change: func(_ *testing.T, f *Fixture, _ *rgwSyncCLI) {
			f.realm.config.Destination = splitRoleCluster("essential:1")
		}, want: "not its rgw image", noCommand: true},
		"host network": {change: func(_ *testing.T, f *Fixture, _ *rgwSyncCLI) { f.httpNetwork = nil }, want: "requires bridge mode", kind: ceph.ErrNotImplemented, noCommand: true},
		"another replacement": {change: func(_ *testing.T, f *Fixture, _ *rgwSyncCLI) {
			f.topology.replacement = &gatewayReplacement{zone: "source"}
		}, want: "replacement of RGW zone source", noCommand: true},
		"unapplied sync group": {change: func(t *testing.T, f *Fixture, _ *rgwSyncCLI) {
			if _, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "pending", Status: SyncAllowed}); err != nil {
				t.Fatal(err)
			}
		}, want: "apply RGW sync policy"},
		"stored zonegroup": {change: func(_ *testing.T, _ *Fixture, cli *rgwSyncCLI) { cli.group["foreign"] = true }, want: "unrelated pending policy"},
		"staging period": {change: func(_ *testing.T, _ *Fixture, cli *rgwSyncCLI) {
			cli.staging = committedStaging(cli)
			cli.staging["period_config"] = map[string]any{"foreign": true}
		}, want: "staging period holds an unpublished change"},
	} {
		t.Run(name, func(t *testing.T) {
			f, cli, gateway := newReplacementFixture()
			if test.change != nil {
				test.change(t, f, cli)
			}
			zone, image, kind := test.zone, test.image, test.kind
			if zone == "" {
				zone = "destination"
			}
			if image == "" {
				image = "custom:rgw"
			}
			if kind == nil {
				kind = ceph.ErrInvalidRequest
			}
			pending, before, old := f.topology.replacement, len(cli.calls), f.Destination
			replaced, err := f.ReplaceGateway(t.Context(), image, zone)
			if replaced != nil || !errors.Is(err, kind) || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("replacement returned %v, %v; want %q", replaced, err, test.want)
			}
			if test.noCommand && len(cli.calls) != before {
				t.Fatalf("the refusal followed %d commands", len(cli.calls)-before)
			}
			for _, args := range cli.calls[before:] {
				if syncTestCommand(args, "period", "update") || syncTestCommand(args, "period", "commit") {
					t.Fatalf("the refusal published: %v", args)
				}
			}
			if !gateway.running || gateway.stops != 0 || gateway.terminates != 0 || f.Destination != old || f.enrolled["destination"].gateway != old || f.topology.replacement != pending {
				t.Fatal("the refusal changed the old gateway or its records")
			}
		})
	}
}

func TestGatewayReplacementAcceptsAPublishedStagingPeriod(t *testing.T) {
	for name, stage := range map[string]func(*rgwSyncCLI){
		"none":      func(*rgwSyncCLI) {},
		"committed": func(cli *rgwSyncCLI) { cli.staging = committedStaging(cli) },
	} {
		f, cli, _ := newReplacementFixture()
		stage(cli)
		if err := f.requirePublished(t.Context()); err != nil {
			t.Errorf("%s staging period: %v", name, err)
		}
	}
}

func TestGatewayReplacementReconcilesTheRegisteredGateways(t *testing.T) {
	cluster := zoneCluster()
	old, successor := registerGateway(t, cluster, "alias", "1"), registerGateway(t, cluster, "alias", "2")
	unrelated, neighbor := registerGateway(t, cluster, "alias", "3"), registerGateway(t, cluster, "second", "4")
	// The editable copy of the name decides nothing.
	unrelated.DaemonName, neighbor.DaemonName = "display", "alias"
	exchanged := registerGateway(t, cluster, "alias", "5")
	exchangedRecord := enrollGateway(exchanged, "alias")
	exchanged.Container = &namedGatewayContainer{id: "6"}
	for name, test := range map[string]struct {
		started    enrolledGateway
		registered []*rgw.Gateway
		image      string
		want       *rgw.Gateway
		refused    string
	}{
		"before the removal":            {registered: []*rgw.Gateway{old, neighbor}, image: "other"},
		"old gateway removed":           {image: "other"},
		"successor started":             {started: enrollGateway(successor, "alias"), registered: []*rgw.Gateway{successor}, image: "image", want: successor},
		"successor with another image":  {started: enrollGateway(successor, "alias"), registered: []*rgw.Gateway{successor}, image: "other", refused: `already started from image "image"`},
		"successor container exchanged": {started: exchangedRecord, registered: []*rgw.Gateway{exchanged}, image: "image", refused: "no longer holds the container"},
		"successor removed":             {started: enrollGateway(successor, "alias"), image: "other"},
		"unrelated gateway":             {registered: []*rgw.Gateway{unrelated}, image: "image", refused: "unrelated gateway"},
	} {
		r := &gatewayReplacement{zone: "z", image: "image", old: enrollGateway(old, "alias"), successor: test.started}
		err := r.reconcile(test.registered, test.image)
		if test.refused != "" {
			if !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), test.refused) {
				t.Errorf("%s: %v", name, err)
			}
			continue
		}
		if err != nil || r.successor.gateway != test.want {
			t.Errorf("%s: successor %p, %v", name, r.successor.gateway, err)
		}
	}
}

// While a replacement is unfinished one zone has no usable gateway, so nothing
// that reloads or adds gateways may start.
func TestPendingGatewayReplacementBlocksTopologyChanges(t *testing.T) {
	f, cli, _ := newReplacementFixture()
	f.realm.system = systemKeys("ACCESS", "SECRET")
	group, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "owned", Status: SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	f.topology.replacement = &gatewayReplacement{zone: "destination"}
	committed := syncJSONClone(cli.current)
	if err := group.Apply(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "pending gateway replacement") || cli.current["epoch"] != committed["epoch"] {
		t.Errorf("Apply: %v", err)
	}
	if err := f.RemoveZone(t.Context(), "destination"); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "pending gateway replacement") {
		t.Errorf("RemoveZone: %v", err)
	}
	if _, err := f.admitZoneAddition(t.Context(), "image", ZoneConfig{Name: "third"}, false); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "pending gateway replacement") {
		t.Errorf("AddZone: %v", err)
	}
	f.topology.replacement = nil
	if err := group.Apply(t.Context()); err != nil {
		t.Errorf("Apply after the replacement: %v", err)
	}
}

func TestResumedGatewayIsConfirmedOnItsOwnContainer(t *testing.T) {
	f, _, _ := newReplacementFixture()
	delete(f.enrolled, "destination")
	container := &rgwLifecycleContainer{running: true, startError: errors.New("not ready")}
	successor := enrollGateway(&rgw.Gateway{Container: container}, "alias")
	if err := f.resumeGateway(t.Context(), successor, "destination"); err == nil || f.enrolled["destination"].gateway != nil {
		t.Fatalf("an unready gateway was confirmed: %v", err)
	}
	if err := f.resumeGateway(t.Context(), successor, "destination"); err != nil || f.enrolled["destination"] != successor {
		t.Fatalf("a ready gateway was not confirmed: %v", err)
	}
}

func TestPublishedGatewayReachesEveryRecordOfItsZone(t *testing.T) {
	f, _, _, _, _ := rgwRemovalFixture(t)
	added := &f.topology.additional["c"].Zone
	for _, name := range []string{"a", "b", "c"} {
		gateway := &rgw.Gateway{DaemonName: name}
		f.publishGateway(name, gateway)
		for _, zone := range f.Zones() {
			if (zone.Gateway == gateway) != (zone.Name == name) {
				t.Errorf("zone %s has the gateway published for %s: %t", zone.Name, name, zone.Gateway == gateway)
			}
		}
	}
	if f.Source.DaemonName != "a" || f.Destination.DaemonName != "b" || added.Gateway.DaemonName != "c" {
		t.Fatal("the pair fields or the added zone's record kept the old gateway")
	}
}

// namedGatewayContainer is a rgwLifecycleContainer with an ID of its own. With
// stopOnFailure, a Terminate that fails has stopped the container before.
type namedGatewayContainer struct {
	rgwLifecycleContainer
	id            string
	stopOnFailure bool
	// inspect replaces the answer of State while it is set.
	inspect func() (*container.State, error)
}

func (c *namedGatewayContainer) State(ctx context.Context) (*container.State, error) {
	if c.inspect != nil {
		return c.inspect()
	}
	return c.rgwLifecycleContainer.State(ctx)
}

func (c *namedGatewayContainer) GetContainerID() string { return c.id }

func (c *namedGatewayContainer) Terminate(ctx context.Context, opts ...testcontainers.TerminateOption) error {
	err := c.rgwLifecycleContainer.Terminate(ctx, opts...)
	if err == nil || c.stopOnFailure {
		c.running = false
	}
	return err
}

// registerGateway registers a running gateway with cluster as rgw.Start does,
// without Docker. Package rgw keeps its registry and a descriptor's identity
// unexported, so both are written through their addresses.
func registerGateway(t *testing.T, cluster *ceph.Container, name, id string) *rgw.Gateway {
	t.Helper()
	return registerGatewayContainer(t, cluster, name, &namedGatewayContainer{rgwLifecycleContainer: rgwLifecycleContainer{running: true}, id: id})
}

// registerGatewayContainer is registerGateway for the gateway container ctr.
func registerGatewayContainer(t *testing.T, cluster *ceph.Container, name string, container testcontainers.Container) *rgw.Gateway {
	t.Helper()
	//nolint:staticcheck // Remove still finds the gateway by GatewayName.
	gateway := &rgw.Gateway{Container: container, DaemonName: name, GatewayName: name, AccessKey: "ACCESS", SecretKey: "SECRET"}
	field := func(owner any, name string) unsafe.Pointer {
		return unsafe.Pointer(reflect.ValueOf(owner).Elem().FieldByName(name).UnsafeAddr())
	}
	*(*gwbase.Handle)(field(gateway, "gatewayHandle")) = gwbase.NewHandle(gwbase.NewCore(gwbase.Params{Cluster: cluster, Name: name, Container: &gateway.Container}))
	if _, err := rgw.Gateways(t.Context(), cluster); err != nil {
		t.Fatal(err)
	}
	registry := servicehook.Extension(cluster, "rgw", func() any { return nil })
	(*(*map[string]*rgw.Gateway)(field(registry, "byName")))[name] = gateway
	testhelper.TestRecordService(cluster, gwbase.ServiceName(name), container)
	return gateway
}

// registerDestination gives f a destination gateway that its cluster
// registers, so that it is removed as a started gateway is, and returns the
// gateway's container.
func registerDestination(t *testing.T, f *Fixture) *rgwLifecycleContainer {
	t.Helper()
	testhelper.TestSetStartupTimeout(f.realm.config.Destination, time.Minute)
	f.Destination = registerGateway(t, f.realm.config.Destination, "rgw-destination", "original")
	return &f.Destination.Container.(*namedGatewayContainer).rgwLifecycleContainer
}

// newRegisteredReplacementFixture is newReplacementFixture with a destination
// gateway that its cluster registers as rgw-destination.
func newRegisteredReplacementFixture(t *testing.T) (*Fixture, *rgwSyncCLI, *namedGatewayContainer) {
	t.Helper()
	f, cli, _ := newReplacementFixture()
	registerDestination(t, f)
	f.enrolled["destination"] = enrollGateway(f.Destination, "rgw-destination")
	return f, cli, f.Destination.Container.(*namedGatewayContainer)
}

func requireRegistered(t *testing.T, cluster *ceph.Container, want ...*rgw.Gateway) {
	t.Helper()
	if registered, err := rgw.Gateways(t.Context(), cluster); err != nil || !slices.Equal(registered, want) {
		t.Fatalf("registered gateways %v, %v; want %v", registered, err, want)
	}
}

// Destination is writable, and the cluster owns every gateway started on it.
// Only the one that the fixture started for the zone may be replaced.
func TestGatewayReplacementRefusesAGatewayTheFixtureDidNotStart(t *testing.T) {
	for name, redirect := range map[string]func(*Fixture, *rgw.Gateway){
		"descriptor": func(f *Fixture, other *rgw.Gateway) { f.Destination = other },
		"container":  func(f *Fixture, other *rgw.Gateway) { f.Destination.Container = other.Container },
	} {
		f, _, original := newRegisteredReplacementFixture(t)
		cluster, owned := f.realm.config.Destination, f.Destination
		other := registerGateway(t, cluster, "another", "other")
		redirect(f, other)
		_, err := f.ReplaceGateway(t.Context(), "custom:rgw", "destination")
		if !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "not the one this fixture started") {
			t.Errorf("%s: %v", name, err)
		}
		requireRegistered(t, cluster, other, owned)
		if unrelated := other.Container.(*namedGatewayContainer); original.terminates != 0 || unrelated.terminates != 0 || f.topology.replacement != nil {
			t.Errorf("%s: the refusal touched a gateway", name)
		}
	}
}

// incompleteCluster is how a synthetic cluster refuses to start a service,
// before any Docker call: the replacement got as far as its successor.
const incompleteCluster = "bootstrap is incomplete"

// The successor starts under the alias that the committed endpoint names,
// whatever the descriptor's editable name says.
func TestGatewayReplacementKeepsTheCommittedAlias(t *testing.T) {
	f, _, original := newRegisteredReplacementFixture(t)
	f.Destination.DaemonName = "display"
	_, err := f.ReplaceGateway(t.Context(), "custom:rgw", "destination")
	if err == nil || !strings.Contains(err.Error(), incompleteCluster) || original.terminates != 1 {
		t.Fatalf("replacement after %d removals: %v", original.terminates, err)
	}
	if alias := f.topology.replacement.old.alias; alias != "rgw-destination" {
		t.Fatalf("the successor's alias is %q", alias)
	}
}

// A removal that fails before it stops the gateway leaves nothing pending:
// the next call checks for unpublished changes again, and Apply can publish
// what it finds.
func TestFailedRemovalOfAServingGatewayIsNotPending(t *testing.T) {
	f, _, original := newRegisteredReplacementFixture(t)
	owned := f.Destination
	original.terminateError = errors.New("Docker refused the stop")
	if _, err := f.ReplaceGateway(t.Context(), "custom:rgw", "destination"); err == nil || !original.running || f.topology.replacement != nil {
		t.Fatalf("failed removal: %v, pending %v", err, f.topology.replacement)
	}
	group, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "between", Status: SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.ReplaceGateway(t.Context(), "custom:rgw", "destination"); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "apply RGW sync policy") {
		t.Fatalf("retry with an unpublished change: %v", err)
	}
	if original.terminates != 1 || !original.running {
		t.Fatal("the refused retry stopped the serving gateway")
	}
	requireRegistered(t, f.realm.config.Destination, owned)
	if err := group.Apply(t.Context()); err != nil {
		t.Fatalf("Apply after the failed removal: %v", err)
	}
}

// Once the old gateway has stopped, the retry finishes its removal although an
// unpublished change exists by then.
func TestStoppedGatewayReplacementStaysPending(t *testing.T) {
	f, _, original := newRegisteredReplacementFixture(t)
	original.terminateError, original.stopOnFailure = errors.New("Docker response lost"), true
	if _, err := f.ReplaceGateway(t.Context(), "custom:rgw", "destination"); err == nil || original.running || f.topology.replacement == nil {
		t.Fatalf("interrupted removal: %v, pending %v", err, f.topology.replacement)
	}
	group, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "between", Status: SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	if err := group.Apply(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("Apply without a gateway: %v", err)
	}
	_, err = f.ReplaceGateway(t.Context(), "custom:rgw", "destination")
	if err == nil || !strings.Contains(err.Error(), incompleteCluster) || original.terminates != 2 || f.topology.replacement == nil {
		t.Fatalf("retry after the stop: %v after %d removals", err, original.terminates)
	}
	requireRegistered(t, f.realm.config.Destination)
}

// A state that cannot be read does not say that the gateway stopped. While it
// is unknown, a retry removes nothing; once it can be read, the retry follows
// what it says.
func TestUnknownGatewayStateNeverSkipsThePublicationCheck(t *testing.T) {
	unreadable := errors.New("Docker does not answer")
	for name, inspect := range map[string]func() (*container.State, error){
		"error":      func() (*container.State, error) { return nil, unreadable },
		"no state":   func() (*container.State, error) { return nil, nil },
		"restarting": func() (*container.State, error) { return &container.State{Restarting: true}, nil },
	} {
		t.Run(name, func(t *testing.T) {
			f, _, original := newRegisteredReplacementFixture(t)
			owned := f.Destination
			original.terminateError, original.inspect = errors.New("Docker refused the stop"), inspect
			if _, err := f.ReplaceGateway(t.Context(), "custom:rgw", "destination"); err == nil || !strings.Contains(err.Error(), "refused the stop") || f.topology.replacement == nil {
				t.Fatalf("failed removal with an unknown state: %v", err)
			}
			group, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "between", Status: SyncAllowed})
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if _, err := f.ReplaceGateway(t.Context(), "custom:rgw", "destination"); err == nil || !strings.Contains(err.Error(), "after its failed removal") || f.topology.replacement == nil {
					t.Fatalf("retry with an unknown state: %v", err)
				}
			}
			original.inspect = nil
			if _, err := f.ReplaceGateway(t.Context(), "custom:rgw", "destination"); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "apply RGW sync policy") {
				t.Fatalf("retry that finds the gateway running: %v", err)
			}
			if original.terminates != 1 || !original.running {
				t.Fatalf("the serving gateway was removed: %d removals, running %t", original.terminates, original.running)
			}
			requireRegistered(t, f.realm.config.Destination, owned)
			if err := group.Apply(t.Context()); err != nil {
				t.Fatalf("Apply once the gateway is known to run: %v", err)
			}
		})
	}
}

// An unknown state that turns out to be a stop, and a container that is
// already gone, both let the retry finish the removal.
func TestStoppedOrMissingGatewayFinishesItsRemoval(t *testing.T) {
	for name, settled := range map[string]func() (*container.State, error){
		"stopped": nil,
		"missing": func() (*container.State, error) { return nil, errdefs.ErrNotFound },
	} {
		t.Run(name, func(t *testing.T) {
			f, _, original := newRegisteredReplacementFixture(t)
			original.terminateError, original.stopOnFailure = errors.New("Docker response lost"), true
			original.inspect = func() (*container.State, error) { return nil, errors.New("Docker does not answer") }
			if _, err := f.ReplaceGateway(t.Context(), "custom:rgw", "destination"); err == nil || f.topology.replacement == nil {
				t.Fatalf("interrupted removal: %v", err)
			}
			original.inspect = settled
			if _, err := f.ReplaceGateway(t.Context(), "custom:rgw", "destination"); err == nil || !strings.Contains(err.Error(), incompleteCluster) || original.terminates != 2 {
				t.Fatalf("retry after the stop: %v after %d removals", err, original.terminates)
			}
			requireRegistered(t, f.realm.config.Destination)
			// The old gateway is no longer registered, so its state is not needed.
			original.inspect = func() (*container.State, error) { return nil, errors.New("Docker does not answer") }
			if _, err := f.ReplaceGateway(t.Context(), "custom:rgw", "destination"); err == nil || !strings.Contains(err.Error(), incompleteCluster) || original.terminates != 2 {
				t.Fatalf("retry after the removal: %v after %d removals", err, original.terminates)
			}
		})
	}
}
