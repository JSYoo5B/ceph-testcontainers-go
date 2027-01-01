package multisite

import (
	"context"
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
)

type pathGateway struct {
	testcontainers.Container
	id, bridge string
}

func (g *pathGateway) GetContainerID() string { return g.id }

func (g *pathGateway) Inspect(context.Context) (*container.InspectResponse, error) {
	return &container.InspectResponse{NetworkSettings: &container.NetworkSettings{Networks: map[string]*network.EndpointSettings{"http": {NetworkID: g.bridge}}}}, nil
}

func TestZonePathChecksCurrentGatewayAndBridge(t *testing.T) {
	ctx := t.Context()
	f := newPairFixture(realmSpec{Source: &ceph.Container{}, Destination: &ceph.Container{}, SourceZone: "a", DestinationZone: "b"})
	f.httpNetwork = &testcontainers.DockerNetwork{Name: "http", ID: "original"}
	f.enrolled = map[string]enrolledGateway{"a": {id: "one"}, "b": {id: "two"}}
	a, b := &pathGateway{id: "one", bridge: "original"}, &pathGateway{id: "two", bridge: "original"}
	f.Source, f.Destination = &rgw.Gateway{Container: a}, &rgw.Gateway{Container: b}
	path, err := f.ZonePath(ctx, "a", "b")
	if err != nil {
		t.Fatal(err)
	}
	link := faulthook.MultisiteLink{Home: path.Home, Peer: path.Peer, Sender: "one", Receiver: "two", Network: "http"}
	check := func(wantValid bool) {
		t.Helper()
		bound, err := faulthook.CheckMultisite(ctx, path.Daemon, link)
		if !bound || (wantValid && err != nil) || (!wantValid && !errors.Is(err, ceph.ErrInvalidRequest)) {
			t.Fatalf("bound=%t err=%v want valid=%t", bound, err, wantValid)
		}
	}
	check(true)
	link.Receiver = "other"
	check(false)
	link.Receiver = "two"
	b.bridge = "same-name-replacement"
	check(false)
	b.bridge = "original"
	f.Destination.Container = &pathGateway{id: "three", bridge: "original"}
	f.enrolled["b"] = enrolledGateway{id: "three"}
	check(false)
	path, err = f.ZonePath(ctx, "a", "b")
	if err != nil {
		t.Fatal(err)
	}
	link.Receiver = "three"
	check(true)
	f.closed = true
	check(false)
}
