package rgw

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/testcontainers/testcontainers-go"
)

var errNilCluster = servicehook.Invalid(errors.New("ceph cluster is unavailable"))

// Start starts an independently owned, named gateway on an existing
// cluster. A zero config starts the default gateway and creates its test user.
// Customizers are applied last; preserve the required command, network and
// listener settings. A non-nil result returned with an error remains owned by
// the cluster for cleanup.
//
// In host mode the port is reserved on the Docker host and released just before
// the daemon binds it; if another process takes it in between, startup is
// retried with a new port, up to five attempts. Server-side RGW options are
// read when a gateway starts: set them with override.SetConfig on a cluster
// from ceph.Run, then call Start. RGW runs as client.admin, so options in a
// ceph.WithConfigFile file belong in [client] or [client.admin].
//
//purpose:construction
func Start(ctx context.Context, c *ceph.Container, config Config, opts ...testcontainers.ContainerCustomizer) (*Gateway, error) {
	if c == nil {
		return nil, errNilCluster
	}
	return startGateway(ctx, c, config, opts...)
}

// Remove removes this owned gateway container. Zone configuration, S3 users,
// buckets and data remain available through other gateways or a replacement.
// Multisite period endpoints are not changed automatically. The last gateway
// can be removed because RGW is optional. Failed cleanup remains tracked.
// A gateway that Remove already removed, or that is not the one the cluster
// owns for its name, returns an error.
//
//purpose:condition,lifetime
func (g *Gateway) Remove(ctx context.Context) error {
	cluster := g.base().Cluster()
	if cluster == nil {
		return errNilCluster
	}
	return removeGateway(ctx, cluster, g)
}

// Gateways returns sorted owned gateway descriptors, including partial
// startup attempts, while bounding the wait for fixture topology by ctx.
//
//purpose:observation
func Gateways(ctx context.Context, c *ceph.Container) ([]*Gateway, error) {
	if c == nil {
		return nil, errNilCluster
	}
	if err := gwbase.LockCluster(ctx, c); err != nil {
		return nil, err
	}
	defer servicehook.Unlock(c)
	return gateways(c).Sorted(), nil
}

// WithGateways starts named gateways during Run. No arguments starts one
// default gateway. Repeated options replace the list. The configs, their TLS
// material included, are copied when WithGateways is called. All gateways share this
// cluster's backing zone; multisite scope is configured separately by
// multisite.Run.
//
//purpose:construction
func WithGateways(configs ...Config) ceph.Option {
	if len(configs) == 0 {
		configs = []Config{{}}
	}
	// Copy now, the TLS material included, so that later changes to the
	// caller's configs do not reach Run.
	captured := copyGatewayConfigs(configs)
	return servicehook.WithBootstrap(bootstrapKind, false, func() (servicehook.Bootstrap, error) { return newRGWBootstrap(captured), nil })
}

// copyGatewayConfigs copies configs with their TLS configurations and PEM
// bytes.
func copyGatewayConfigs(configs []Config) []Config {
	copied := slices.Clone(configs)
	for i, config := range copied {
		if config.TLS != nil {
			copied[i].TLS = &TLSConfig{CertificatePEM: slices.Clone(config.TLS.CertificatePEM), PrivateKeyPEM: slices.Clone(config.TLS.PrivateKeyPEM)}
		}
	}
	return copied
}

// defaultGateway selects one default gateway when no gateway option was given.
func defaultGateway() ceph.Option {
	return servicehook.WithBootstrap(bootstrapKind, true, func() (servicehook.Bootstrap, error) { return newRGWBootstrap([]Config{{}}), nil })
}

// gatewayRegistry holds the gateways this cluster owns and the users and
// roles that CreateUser and CreateRole created or tried to create through
// them. The cluster mutex guards byName, users, the users' keys and roles; the
// diagnostics and configuration readers use the same state.
type gatewayRegistry struct {
	byName map[string]*Gateway
	users  []*gwbase.User
	roles  []*roleState
}

// gateways returns the cluster's owned gateways, creating their state on first use.
// The caller holds the cluster mutex.
func gateways(c *ceph.Container) *gatewayRegistry {
	return servicehook.Extension(c, bootstrapKind, func() any {
		return &gatewayRegistry{byName: make(map[string]*Gateway)}
	}).(*gatewayRegistry)
}

// Sorted returns gateways in name order, including partial startup attempts.
func (r *gatewayRegistry) Sorted() []*Gateway {
	result := make([]*Gateway, 0, len(r.byName))
	for _, name := range slices.Sorted(maps.Keys(r.byName)) {
		result = append(result, r.byName[name])
	}
	return result
}

// cores returns the foundation cores of the registered gateways in name
// order, the reader each gateway core is constructed with.
func (r *gatewayRegistry) cores() []*gwbase.Core {
	var result []*gwbase.Core
	for _, g := range r.Sorted() {
		if g != nil {
			result = append(result, gwbase.Of(g))
		}
	}
	return result
}

// Secrets lists owned gateway credentials and every S3 key the fixture
// created, tried to create or saw for an owned user, revoked ones included,
// for diagnostic redaction. The cluster reads it with the cluster mutex held.
func (r *gatewayRegistry) Secrets() []string {
	var result []string
	for _, g := range r.byName {
		if g != nil {
			result = append(result, g.AccessKey, g.SecretKey)
		}
	}
	for _, user := range r.users {
		result = append(result, user.Secrets()...)
	}
	return result
}

// ConfigTargets lists owned gateway containers that read ceph.conf.
func (r *gatewayRegistry) ConfigTargets() map[string]testcontainers.Container {
	targets := make(map[string]testcontainers.Container)
	for name, g := range r.byName {
		if g != nil && g.Container != nil {
			targets["rgw."+name] = g.Container
		}
	}
	return targets
}

// AdminTarget resolves an intact gateway while the cluster topology is locked.
func (r *gatewayRegistry) AdminTarget(name string) testcontainers.Container {
	id, ok := strings.CutPrefix(name, "rgw.")
	if !ok {
		return nil
	}
	core := r.byName[id].base()
	if core == nil || core.Name() != id || core.ValidateAdmin() != nil {
		return nil
	}
	return core.Container()
}
