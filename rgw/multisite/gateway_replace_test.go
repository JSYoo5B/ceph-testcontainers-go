package multisite

import (
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
)

// newReplacementFixture is a synced pair on an HTTP bridge whose zone paths
// name both gateways.
func newReplacementFixture() (*Fixture, *rgwSyncCLI, *rgwLifecycleContainer) {
	f, cli, _, destination := newRGWSyncTestFixture()
	f.httpNetwork = &testcontainers.DockerNetwork{Name: "http", ID: "http-id"}
	f.gatewayIDs = map[string]string{"source": "gateway", "destination": "gateway"}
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
			if !gateway.running || gateway.stops != 0 || gateway.terminates != 0 || f.Destination != old || f.gatewayIDs["destination"] != "gateway" || f.topology.replacement != pending {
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
	old, successor := &rgw.Gateway{DaemonName: "alias"}, &rgw.Gateway{DaemonName: "alias"}
	unrelated, neighbor := &rgw.Gateway{DaemonName: "alias"}, &rgw.Gateway{DaemonName: "second"}
	for name, test := range map[string]struct {
		started    *rgw.Gateway
		registered []*rgw.Gateway
		image      string
		want       *rgw.Gateway
		refused    string
	}{
		"before the removal":           {registered: []*rgw.Gateway{old, neighbor}, image: "other"},
		"old gateway removed":          {image: "other"},
		"successor started":            {started: successor, registered: []*rgw.Gateway{successor}, image: "image", want: successor},
		"successor with another image": {started: successor, registered: []*rgw.Gateway{successor}, image: "other", refused: `already started from image "image"`},
		"successor removed":            {started: successor, image: "other"},
		"unrelated gateway":            {registered: []*rgw.Gateway{unrelated}, image: "image", refused: "unrelated gateway"},
	} {
		r := &gatewayReplacement{zone: "z", alias: "alias", image: "image", old: old, successor: test.started}
		err := r.reconcile(test.registered, test.image)
		if test.refused != "" {
			if !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), test.refused) {
				t.Errorf("%s: %v", name, err)
			}
			continue
		}
		if err != nil || r.successor != test.want {
			t.Errorf("%s: successor %p, %v", name, r.successor, err)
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
	delete(f.gatewayIDs, "destination")
	container := &rgwLifecycleContainer{running: true, startError: errors.New("not ready")}
	successor := &rgw.Gateway{Container: container}
	if err := f.resumeGateway(t.Context(), successor, "destination"); err == nil || f.gatewayIDs["destination"] != "" {
		t.Fatalf("an unready gateway was confirmed: %v", err)
	}
	if err := f.resumeGateway(t.Context(), successor, "destination"); err != nil || f.gatewayIDs["destination"] != container.GetContainerID() {
		t.Fatalf("a ready gateway was not confirmed: %v", err)
	}
}

func TestPublishedGatewayReachesEveryRecordOfItsZone(t *testing.T) {
	f, _, _, _, _ := rgwRemovalFixture()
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
