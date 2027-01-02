package rgw

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"unicode"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/testcontainers/testcontainers-go"
)

// Gateway is an optional S3 gateway owned by its Ceph cluster. AccessKey
// and SecretKey belong to a generated ordinary S3 user for trusted tests.
//
// Gateway embeds testcontainers.Container, so Stop, Start, Logs, Exec and
// Inspect act on the gateway container. Formatting a Gateway, User or
// TLSConfig with any fmt verb, including %+v and %#v, prints only an
// identifying label such as "RGW gateway s3"; credentials and TLS keys are
// read explicitly from the fields or User.CreationKey().Credentials(). A gateway runs with 4
// worker threads: enough for functional tests, not for load tests. Rate limits
// are enforced by each gateway separately. Copies of a Gateway share its
// identity; Remove accepts only the descriptor that Start or Gateways returned.
// Use Remove for managed removal. The embedded Terminate deletes only
// the Docker container. It leaves fixture inventory and native membership
// behind, and subsequent Stop or Start can fail on the missing container.
type Gateway struct {
	testcontainers.Container
	gatewayHandle
	// DaemonName is a copy of the configured gateway name. Edits do not redirect operations.
	DaemonName string
	// Deprecated: As of v1.3.0, use DaemonName. Remove still checks GatewayName and the registered pointer.
	GatewayName string
	AccessKey   string
	SecretKey   string
	// Region is the SigV4 signing region: Config.Region, which defaults to
	// us-east-1, or for a multisite gateway its zonegroup name. RGW itself
	// is not configured with it.
	Region        string
	ports         gwbase.Ports
	tls           *tlsListener
	publicAddress string
	networkName   string
	config        Config
}

// String names the gateway without its S3 credentials or TLS key.
func (g Gateway) String() string { return "RGW gateway " + g.config.Name }

// GoString formats the gateway like String, so %#v does not print its
// credentials.
func (g Gateway) GoString() string { return g.String() }

// Format prints String for every verb and flag, so no verb, such as %d or %t,
// walks the fields.
func (g Gateway) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, g.String()) }

// Config selects a gateway instance and optional native RGW multisite scope.
// Name defaults to default; different names allow multiple gateways in one zone.
// Realm, Zonegroup and Zone must already exist when supplied. Region defaults to
// us-east-1. SkipUserCreation is useful when sharing existing S3 credentials or
// configuring multisite users through radosgw-admin.
type Config struct {
	Name, Realm, Zonegroup, Zone, Region string
	SkipUserCreation                     bool
	TLS                                  *TLSConfig
}

// removeGateway removes one owned gateway container. Zone configuration, S3 users,
// buckets and data remain available through other gateways or a replacement.
// Multisite period endpoints are not changed automatically. The last gateway
// can be removed because RGW is optional. Failed cleanup remains tracked.
func removeGateway(ctx context.Context, c *ceph.Container, handle *Gateway) error {
	name := handle.GatewayName
	if err := gwbase.LockCluster(ctx, c); err != nil {
		return err
	}
	defer servicehook.Unlock(c)
	if servicehook.Closed(c) {
		return servicehook.Invalid(errors.New("ceph cluster is terminated"))
	}
	if name == "" {
		name = "default"
	}
	gateway, ok := gateways(c).byName[name]
	if !ok || gateway != handle || gateway.Container == nil {
		return servicehook.Invalid(fmt.Errorf("RGW gateway %q is not owned by this cluster, or this descriptor is stale", name))
	}
	ctx, cancel := context.WithTimeout(ctx, servicehook.StartupTimeout(c))
	defer cancel()
	if err := gateway.Terminate(ctx); err != nil && !servicehook.OnlyMissingHostResource(err) {
		return fmt.Errorf("remove RGW gateway %s: %w", name, servicehook.ClassifyExec(ctx, err))
	}
	servicehook.DeleteService(c, rgwServiceName(Config{Name: name}))
	delete(gateways(c).byName, name)
	return nil
}

func normalizeRGWConfig(config Config) (Config, error) {
	if config.Name == "" {
		config.Name = "default"
	}
	if !naming.DaemonName.MatchString(config.Name) {
		return Config{}, servicehook.Invalid(errors.New("RGW name must use letters, digits, dots, underscores or hyphens"))
	}
	if config.Region == "" {
		config.Region = "us-east-1"
	}
	for _, value := range []string{config.Realm, config.Zonegroup, config.Zone, config.Region} {
		if strings.TrimSpace(value) != value || strings.HasPrefix(value, "-") || strings.IndexFunc(value, unicode.IsControl) != -1 {
			return Config{}, servicehook.Invalid(errors.New("invalid RGW realm, zonegroup, zone or region"))
		}
	}
	if config.TLS != nil {
		var err error
		config.TLS, err = normalizeRGWTLSConfig(config.TLS)
		if err != nil {
			return Config{}, err
		}
	}
	return config, nil
}

func rgwServiceName(config Config) string { return gwbase.ServiceName(config.Name) }

// DaemonEndpoint returns the HTTP address used by peers in the gateway's Docker
// network or daemon-host namespace. Host mode returns the advertised address;
// bridge mode returns the gateway's IP in its Ceph cluster network. The caller
// must share or reach that network. Use S3Endpoint for host application clients.
//
// On a ceph.AddressDualStack cluster it returns the gateway's IPv4 address; the
// gateway listens on 0.0.0.0:7480 and [::]:7480, so clients in the cluster
// network reach it over its IPv6 address on port 7480 too.
//
//purpose:handoff
func (c *Gateway) DaemonEndpoint(ctx context.Context) (string, error) {
	port := c.ports.HTTP
	if port == 0 {
		port = gwbase.BridgeHTTPPort
	}
	address := c.publicAddress
	if address == "" {
		if c.networkName != "" {
			inspect, err := c.Inspect(ctx)
			if err != nil {
				return "", faulthook.ClassifyDocker(ctx, err)
			}
			if inspect != nil && inspect.NetworkSettings != nil {
				if endpoint := inspect.NetworkSettings.Networks[c.networkName]; endpoint != nil && endpoint.IPAddress.IsValid() {
					address = endpoint.IPAddress.String()
				}
			}
			if address == "" {
				return "", errors.New("RGW has no address in its Ceph cluster network")
			}
		} else {
			var err error
			address, err = c.ContainerIP(ctx)
			if err != nil {
				return "", faulthook.ClassifyDocker(ctx, err)
			}
		}
	}
	return "http://" + net.JoinHostPort(address, strconv.Itoa(port)), nil
}

// S3Endpoint returns the HTTP endpoint for host S3 clients. Bridge mode uses
// its mapped port; host mode uses the selected daemon port. The default
// 127.0.0.1 address uses the Docker provider host, while a custom host address
// is returned directly, matching the gateway's bind address.
// Configure clients to use path-style addressing and the test credentials.
//
// Sign with Gateway.Region. In bridge mode the mapped port can change whenever
// the gateway container restarts (placement activation of package
// rgw/placement, multisite sync group and zone changes, or the caller's own
// Stop and Start): call S3Endpoint again afterwards.
//
//purpose:handoff
func (c *Gateway) S3Endpoint(ctx context.Context) (string, error) {
	port := c.ports.HTTP
	if port == 0 {
		// A Gateway that the caller built itself has no listener port.
		port = gwbase.BridgeHTTPPort
	}
	if c.publicAddress != "" && c.publicAddress != "127.0.0.1" {
		return "http://" + net.JoinHostPort(c.publicAddress, strconv.Itoa(port)), nil
	}
	endpoint, err := c.PortEndpoint(ctx, strconv.Itoa(port)+"/tcp", "http")
	return endpoint, faulthook.ClassifyDocker(ctx, err)
}
