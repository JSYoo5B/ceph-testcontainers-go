package fault

import (
	"context"
	"errors"
	"net/netip"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	dockernetwork "github.com/moby/moby/api/types/network"
)

// applyFake returns a fake Docker client whose endpoint is attached until
// disconnect detaches it.
func applyFake(t *testing.T, disconnect func(d *linkDockerFake, ctx context.Context) error) *linkDockerFake {
	t.Helper()
	d := &linkDockerFake{endpoint: &dockernetwork.EndpointSettings{IPAddress: netip.MustParseAddr("172.22.0.8"), Aliases: []string{"osd-0"}, GwPriority: 5}}
	d.disconnect = func(ctx context.Context) error { return disconnect(d, ctx) }
	return d
}

// interruptWithFake is InterruptNetwork on the public plane with d as the
// interruption's Docker client.
func interruptWithFake(ctx context.Context, c *ceph.Container, d *linkDockerFake) (*NetworkInterruption, error) {
	return interruptNetwork(ctx, c, contextLockClient{}, ceph.PublicNetworkPlane, func(context.Context) (networkLinkClient, error) { return d, nil })
}

// A disconnect that Docker applies while the caller's context ends, or whose
// reply is lost, returns its handle with the error. The cluster retains it: a
// second call with a fresh context returns that handle with a refusal and
// changes nothing, and the handle restores the original endpoint.
func TestInterruptNetworkRetainsAnUncertainDisconnect(t *testing.T) {
	for name, outcome := range map[string]func(cancel context.CancelFunc) error{
		"caller cancelled during the call": func(cancel context.CancelFunc) error { cancel(); return context.Canceled },
		"reply lost":                       func(context.CancelFunc) error { return errors.New("transport lost response") },
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			d := applyFake(t, func(d *linkDockerFake, _ context.Context) error {
				d.endpoint = nil
				return outcome(cancel)
			})
			cluster := testhelper.TestCluster(nil, testhelper.TestConfig{NetworkName: "cluster-network"})
			link, err := interruptWithFake(ctx, cluster, d)
			if err == nil || link == nil || testhelper.TestFaults(cluster, faulthook.NetworkInterruption)["cluster-network/osd-0"] != link {
				t.Fatalf("uncertain disconnect returned %v, %v; want its handle, an error and the cluster retaining it", link, err)
			}
			retained, err := interruptWithFake(t.Context(), cluster, d)
			if !errors.Is(err, ErrPreviousFault) || retained != link || d.disconnects != 1 {
				t.Fatalf("second call returned %v, %v after %d disconnects; want the retained handle with a refusal", retained, err, d.disconnects)
			}
			if err := retained.Restore(t.Context()); err != nil || d.connects != 1 || d.endpoint == nil || d.endpoint.IPAddress != link.OriginalAddress || !link.complete {
				t.Fatalf("retained handle did not restore the original endpoint: %v", err)
			}
		})
	}
}

// A disconnect that Docker refuses leaves the endpoint attached. The handle
// is still returned and retained, and its restoration finds the original
// endpoint and completes without reconnecting it; the cluster then accepts
// a new interruption.
func TestInterruptNetworkRetainsARefusedDisconnect(t *testing.T) {
	d := applyFake(t, func(*linkDockerFake, context.Context) error { return errors.New("daemon refused") })
	cluster := testhelper.TestCluster(nil, testhelper.TestConfig{NetworkName: "cluster-network"})
	link, err := interruptWithFake(t.Context(), cluster, d)
	if err == nil || link == nil {
		t.Fatalf("refused disconnect returned %v, %v; want its handle and an error", link, err)
	}
	retained, err := interruptWithFake(t.Context(), cluster, d)
	if !errors.Is(err, ErrPreviousFault) || retained != link {
		t.Fatalf("second call returned %v, %v; want the retained handle with a refusal", retained, err)
	}
	if err := retained.Restore(t.Context()); err != nil || d.connects != 0 || !link.complete {
		t.Fatalf("restoration of an attached endpoint: %v after %d connects", err, d.connects)
	}
	d.disconnect = func(context.Context) error { d.endpoint = nil; return nil }
	next, err := interruptWithFake(t.Context(), cluster, d)
	if err != nil || next == nil || next == link {
		t.Fatalf("interruption after the restoration returned %v, %v; want a new handle", next, err)
	}
	if err := next.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
}
