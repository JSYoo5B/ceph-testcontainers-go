package rgw

import (
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/testcontainers/testcontainers-go"
)

// gatewayHandle binds a Gateway to its foundation core (see gwbase.Core). The
// alias keeps the embedded field unexported, so *Gateway satisfies
// gwbase.Owner without promoting anything into the public API.
type gatewayHandle = gwbase.Handle

// userHandle binds a User to its private state (see gwbase.User), in the same
// way.
type userHandle = gwbase.UserHandle

// accountOwner is the sealed interface of the account handles of package
// rgw/account.
type accountOwner = gwbase.AccountOwner

// RootAccount is an owned account that UserConfig.Account names. It is
// sealed: only *account.Account, created by package rgw/account, satisfies
// it.
type RootAccount interface{ accountOwner }

// gatewayParams are the construction arguments of a Gateway: its cluster and
// container, its normalized configuration, its listeners and the addresses its
// endpoints are built from. listener is nil for a gateway without TLS.
type gatewayParams struct {
	cluster                    *ceph.Container
	container                  testcontainers.Container
	config                     Config
	ports                      gwbase.Ports
	listener                   *tlsListener
	publicAddress, networkName string
}

// newGateway returns the descriptor of the gateway container in p, bound to its
// foundation core. The core reads the descriptor's Container field when an
// operation runs and the cluster's registered gateways through the registry.
func newGateway(p gatewayParams) *Gateway {
	config := p.config
	g := &Gateway{Container: p.container, DaemonName: config.Name, GatewayName: config.Name, Region: config.Region, ports: p.ports, tls: p.listener,
		publicAddress: p.publicAddress, networkName: p.networkName, config: config}
	g.gatewayHandle = gwbase.NewHandle(gwbase.NewCore(gwbase.Params{
		Cluster: p.cluster, Name: config.Name, Scope: gwbase.Scope{Realm: config.Realm, Zonegroup: config.Zonegroup, Zone: config.Zone},
		Ports: p.ports, PublicAddress: p.publicAddress, Container: &g.Container,
		Gateways: func() []*gwbase.Core { return gateways(p.cluster).cores() },
	}))
	return g
}

// base returns the foundation core of g; nil for a nil g or a descriptor that
// Start did not construct.
func (g *Gateway) base() *gwbase.Core {
	if g == nil {
		return nil
	}
	return gwbase.Of(g)
}

// newUser returns the handle of u; nil for a nil u.
func newUser(u *gwbase.User) *User {
	if u == nil {
		return nil
	}
	return &User{userHandle: gwbase.NewUserHandle(u)}
}

// base returns the private state of u; nil for a nil u or a handle that
// CreateUser did not return.
func (u *User) base() *gwbase.User {
	if u == nil {
		return nil
	}
	return gwbase.UserOf(u)
}

func userInfo(info gwbase.UserInfo) UserInfo {
	var caps []AdminCapability
	if info.AdminCaps != nil {
		caps = make([]AdminCapability, len(info.AdminCaps))
		for i, capability := range info.AdminCaps {
			caps[i] = AdminCapability(capability)
		}
	}
	return UserInfo{
		ID: info.ID, DisplayName: info.DisplayName, Email: info.Email,
		Tenant: info.Tenant, LocalID: info.LocalID, Namespace: info.Namespace, Type: info.Type, AccountID: info.AccountID,
		Suspended: info.Suspended, Admin: info.Admin, System: info.System, MaxBuckets: info.MaxBuckets, AdminCaps: caps,
		UserQuota: Quota(info.UserQuota), BucketQuota: Quota(info.BucketQuota),
		DefaultPlacement: info.DefaultPlacement, DefaultStorageClass: info.DefaultStorageClass, PlacementTags: info.PlacementTags,
	}
}
