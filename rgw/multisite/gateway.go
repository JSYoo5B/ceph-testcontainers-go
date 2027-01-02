package multisite

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/rgwhook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
)

// zoneEndpoint is the peer endpoint that a zone's gateway will serve, known
// before the gateway exists, so that the zone is committed with it and the
// gateway's first start already loads a period that contains it. A bridge
// gateway serves its alias in the HTTP bridge. A host gateway serves a host
// port reserved for it, and start starts it on that port.
type zoneEndpoint struct {
	endpoint string
	start    rgwhook.GatewayStart
	release  func(context.Context) error
}

// bridgeEndpoint is the peer endpoint of the gateway with alias in the HTTP
// bridge.
func bridgeEndpoint(alias string) string {
	return "http://" + net.JoinHostPort(alias, strconv.Itoa(gwbase.BridgeHTTPPort))
}

func reserveZoneEndpoint(ctx context.Context, cluster *ceph.Container, hostNetwork bool, alias string) (zoneEndpoint, error) {
	if !hostNetwork {
		return zoneEndpoint{endpoint: bridgeEndpoint(alias)}, nil
	}
	endpoint, start, release, err := rgwhook.ReserveGatewayPort(ctx, cluster)
	if err != nil {
		return zoneEndpoint{}, err
	}
	return zoneEndpoint{endpoint: endpoint, start: start, release: release}, nil
}

// releaseUnused frees a host port reservation that no gateway took. The
// cluster's Terminate frees one whose release failed.
func (z zoneEndpoint) releaseUnused(ctx context.Context) {
	if z.release == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	_ = z.release(ctx)
}

// Only secondaries forward bucket creates to the metadata master. All
// gateways can serve data log reads from peers, including after restart.
func gatewayCompatibility(secondary bool) testcontainers.ContainerCustomizer {
	const signer, beast = "CEPH_RGW_FORWARD_V2", "CEPH_RGW_SYNC_BEAST"
	return testcontainers.CustomizeRequestOption(func(req *testcontainers.GenericContainerRequest) error {
		if req.Env[signer] != "" {
			return servicehook.Invalid(errors.New("RGW forwarding signer is selected by the multisite build"))
		}
		if req.Env[beast] != "" {
			return servicehook.Invalid(errors.New("RGW Beast request mode is selected by the multisite build"))
		}
		if req.Env == nil && (synchronousBeast || secondary && forwardV2) {
			req.Env = make(map[string]string)
		}
		if secondary && forwardV2 {
			req.Env[signer] = "1"
		}
		if synchronousBeast {
			req.Env[beast] = "1"
		}
		return nil
	})
}

// runGateway starts zone's gateway with start, the starter of a reserved host
// port, or with rgw.Start when start is nil.
func (f *Fixture) runGateway(ctx context.Context, image string, cluster *ceph.Container, bridge *testcontainers.DockerNetwork, alias, zone string, start rgwhook.GatewayStart, opts ...testcontainers.ContainerCustomizer) (*rgw.Gateway, error) {
	moduleOpts := []testcontainers.ContainerCustomizer{testcontainers.WithImage(image)}
	if bridge != nil {
		moduleOpts = append(moduleOpts, network.WithNetwork([]string{alias}, bridge))
	}
	if start == nil {
		start = func(ctx context.Context, config rgw.Config, opts ...testcontainers.ContainerCustomizer) (*rgw.Gateway, error) {
			return rgw.Start(ctx, cluster, config, opts...)
		}
	}
	opts = append(slices.Clone(opts), gatewayCompatibility(zone != f.realm.config.SourceZone))
	gateway, err := start(ctx, rgw.Config{
		Name: alias, Realm: f.realm.config.Realm, Zonegroup: f.realm.zoneGroupName(zone), Zone: zone,
		Region: f.realm.zoneGroupName(zone), SkipUserCreation: true,
	}, f.realm.config.Timing.gatewayOptions(moduleOpts, opts)...)
	if gateway != nil {
		if cluster == nil {
			// A caller-supplied starter without a cluster has no registration.
			f.owned.AddContainer(gateway.Container)
		} else {
			f.owned.AddCleanup("remove RGW gateway", func(cleanupCtx context.Context) error {
				gateways, err := rgw.Gateways(cleanupCtx, cluster)
				if err != nil {
					return err
				}
				// RemoveZone may already have removed this exact descriptor.
				if !slices.Contains(gateways, gateway) {
					return nil
				}
				return gateway.Remove(cleanupCtx)
			})
		}
	}
	if err != nil {
		return gateway, fmt.Errorf("run RGW zone %s: %w", zone, err)
	}
	return gateway, f.confirmGateway(ctx, gateway, zone, alias, bridge != nil && cluster != nil)
}

// enrolledGateway is the fixture's own record of the gateway it started for a
// zone on the HTTP bridge: the descriptor, its container and the alias that the
// committed peer endpoint names. The pair's exported fields and a descriptor's
// fields are writable, so they do not establish which gateway that is.
type enrolledGateway struct {
	gateway   *rgw.Gateway
	id, alias string
}

func enrollGateway(gateway *rgw.Gateway, alias string) enrolledGateway {
	return enrolledGateway{gateway: gateway, id: gateway.GetContainerID(), alias: alias}
}

// intact reports whether the descriptor still holds the recorded container.
func (e enrolledGateway) intact() bool {
	return e.gateway != nil && e.gateway.Container != nil && e.id != "" && e.gateway.GetContainerID() == e.id
}

// confirmGateway verifies the timing profile of zone's started gateway and,
// when it is on the HTTP bridge, enrolls it, which zone paths and gateway
// replacements check.
func (f *Fixture) confirmGateway(ctx context.Context, gateway *rgw.Gateway, zone, alias string, bridged bool) error {
	if err := f.realm.config.Timing.verifyGateway(ctx, gateway); err != nil {
		return fmt.Errorf("verify RGW zone %s timing: %w", zone, err)
	}
	if bridged {
		if f.enrolled == nil {
			f.enrolled = make(map[string]enrolledGateway)
		}
		f.enrolled[zone] = enrollGateway(gateway, alias)
	}
	return nil
}
