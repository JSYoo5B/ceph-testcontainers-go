package mirror

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/testcontainers/testcontainers-go"
)

// RefreshMonitorConfig refreshes the local bootstrap monitor addresses of this
// link's source/destination setup clients and every owned destination-side
// daemon, including stopped daemons but excluding terminated ones. Only the global mon_host entry changes.
// It preserves their private configuration, credentials, identities and process
// state. It never starts or restarts them.
// Original pool and default/selected namespace policies must still match. A
// changed pool, policy or site is refused before any file is copied, with an
// error that matches ceph.ErrInvalidRequest and IsObservationGuard. The same
// check runs again after the copies, so a change during the refresh returns
// that error although files were updated.
//
// This changes local files only. After refreshing the files, call RebootstrapPeer
// explicitly to refresh the destination peer's remote source mon_host/key
// attributes. Verify replay readiness and application data separately.
// A partial copy failure retains successful updates; retry with a fresh context.
// Complete cluster topology changes before refreshing; topology mutations and
// external policy/config writers must not race the batch. The operation takes
// at most two minutes, bounded by the caller context, including lock waits.
//
//purpose:condition
func (m *Container) RefreshMonitorConfig(ctx context.Context) error {
	return m.refreshRBDMirrorMonitorConfig(ctx, func(ctx context.Context, cluster *ceph.Container, client testcontainers.Container) error {
		return cluster.RefreshClientMonitorConfig(ctx, client)
	})
}

type rbdMonitorConfigTarget struct {
	name    string
	cluster *ceph.Container
	client  testcontainers.Container
}

// The callback is private so unit tests can verify link ownership/orchestration
// without constructing a Ceph cluster. Production always uses the cluster's
// strict original/native/target FSID and stopped-container archive checks.
func (m *Container) refreshRBDMirrorMonitorConfig(ctx context.Context, refresh func(context.Context, *ceph.Container, testcontainers.Container) error) error {
	if m == nil {
		return servicehook.Invalid(errors.New("RBD mirror fixture is unavailable"))
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if err := clusterutil.LockMutex(ctx, &m.mu); err != nil {
		return err
	}
	defer m.mu.Unlock()
	if m.closed || m.pair.config.Source == nil || m.pair.config.Destination == nil || m.pair.sourceClient == nil || m.pair.destinationClient == nil || m.pair.poolIdentities == nil || m.pair.policyIdentities == nil {
		return servicehook.Invalid(errors.New("RBD mirror bootstrap pool and policy identities are not confirmed"))
	}
	targets := []rbdMonitorConfigTarget{
		{"source setup client", m.pair.config.Source, m.pair.sourceClient},
		{"destination setup client", m.pair.config.Destination, m.pair.destinationClient},
	}
	for _, daemon := range m.roster.daemons {
		if daemon == nil {
			return servicehook.Invalid(errors.New("owned RBD mirror daemon is unavailable"))
		}
		if err := clusterutil.LockMutex(ctx, &daemon.mu); err != nil {
			return err
		}
		defer daemon.mu.Unlock()
		if daemon.terminated {
			continue
		}
		if daemon.Container == nil {
			return servicehook.Invalid(errors.New("owned RBD mirror daemon container is unavailable"))
		}
		targets = append(targets, rbdMonitorConfigTarget{"daemon " + daemon.DaemonName, m.pair.config.Destination, daemon.Container})
	}
	// A fresh CLI process in an old setup client may no longer find any monitor
	// after full rolling replacement. Verify policy through the cluster's current
	// toolkit instead of requiring the file being repaired to work beforehand.
	if err := m.pair.checkMonitorRefreshIdentities(ctx); err != nil {
		return err
	}
	var problems []error
	for _, target := range targets {
		if err := ctx.Err(); err != nil {
			problems = append(problems, err)
			break
		}
		if err := refresh(ctx, target.cluster, target.client); err != nil {
			problems = append(problems, fmt.Errorf("refresh RBD mirror %s monitor configuration: %w", target.name, err))
		}
	}
	if err := m.pair.checkMonitorRefreshIdentities(ctx); err != nil {
		problems = append(problems, err)
	}
	if err := ctx.Err(); err != nil {
		problems = append(problems, err)
	}
	return errors.Join(problems...)
}

// Called under m.mu. Toolkit selection may wait for cluster topology; policy
// reads do not depend on a setup client whose bootstrap is being repaired.
// Keep the original pool, base and selected namespace identity guards.
func (p *rbdMirrorPair) checkMonitorRefreshIdentities(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	sites := p.setupSites()
	for i, cluster := range []*ceph.Container{p.config.Source, p.config.Destination} {
		control, err := cluster.ClientContainer(ctx)
		if err != nil {
			return fmt.Errorf("inspect RBD mirror cluster toolkit handle: %w", err)
		}
		if control == nil {
			return servicehook.Invalid(errors.New("RBD mirror cluster toolkit container is unavailable"))
		}
		sites[i].client, sites[i].legacy = control, p.legacyCluster(cluster)
	}
	_, err := rbdRefreshRead.checkSites(ctx, p.config.Pool, sites, "RBD mirror UUID, scope, remote mapping or site identity changed; refusing monitor refresh")
	return err
}
