package ceph

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/testcontainers/testcontainers-go"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/cephconf"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
)

// RefreshClientMonitorConfig updates only the explicit client's global mon_host
// entry in /etc/ceph/ceph.conf. The client's global FSID must match this fixture
// and its live quorum. Docker archive copies also work with stopped containers;
// this method never starts, stops, terminates or adopts the client's lifetime.
// Other settings and keyring files are retained. It does not update mirror peer
// attributes, network attachments, or private-section mon_host overrides.
//
// Successful writes remain on partial failure and may be retried with a fresh
// context. External configuration writers must not race this operation: Docker
// has no file compare-and-swap. Callers own clients and their cleanup.
//
//purpose:condition,handoff
func (c *Container) RefreshClientMonitorConfig(ctx context.Context, client testcontainers.Container) error {
	if c == nil || client == nil || client.GetContainerID() == "" {
		return invalid(errors.New("ceph cluster and explicit client container are required"))
	}
	ctx, cancel := c.monitorClientRefreshContext(ctx)
	defer cancel()
	if err := c.lockTopology(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	addresses, fsid, err := c.currentMonitorBootstrapAddresses(ctx)
	if err != nil {
		return err
	}
	if err := copyMonitorHost(ctx, client, addresses, fsid); err != nil {
		return fmt.Errorf("refresh explicit client monitor configuration: %w", err)
	}
	// The fixture mutex excludes its own topology mutations. Reject native
	// external replacement or membership drift during the archive operation.
	after, afterFSID, err := c.currentMonitorBootstrapAddresses(ctx)
	if err != nil {
		return err
	}
	if afterFSID != fsid || after != addresses {
		return errors.New("ceph quorum changed during client monitor configuration refresh; retry with a fresh context")
	}
	return ctx.Err()
}

func (c *Container) monitorClientRefreshContext(ctx context.Context) (context.Context, context.CancelFunc) {
	limit := time.Minute
	if c.settings.startupTimeout > 0 && c.settings.startupTimeout < limit {
		limit = c.settings.startupTimeout
	}
	return context.WithTimeout(ctx, limit)
}

func readMonitorConfig(ctx context.Context, ctr testcontainers.Container) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	reader, err := ctr.CopyFileFromContainer(ctx, cephconf.Path)
	if err != nil {
		return nil, classifyDocker(ctx, err)
	}
	config, readErr := clusterutil.ReadLimited(reader, cephconf.MaxBytes)
	if err := errors.Join(readErr, reader.Close()); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return config, nil
}

// copyMonitorHost rewrites the global mon_host of ctr's configuration to
// addresses through Docker's archive API, which also works on a stopped
// container. With a non-empty expectedFSID the file must belong to that
// cluster. An unchanged file is not written back.
func copyMonitorHost(ctx context.Context, ctr testcontainers.Container, addresses, expectedFSID string) error {
	config, err := readMonitorConfig(ctx, ctr)
	if err != nil {
		return err
	}
	if expectedFSID != "" {
		fsid, err := cephconf.ClusterFSID(config)
		if err != nil {
			return err
		}
		if fsid != expectedFSID {
			return invalidRequest("client configuration belongs to another Ceph cluster")
		}
	}
	updated, err := cephconf.ReplaceGlobalMonitorHost(config, addresses)
	if err != nil {
		return err
	}
	if bytes.Equal(config, updated) {
		return nil
	}
	return classifyDispatched(ctx, ctr.CopyToContainer(ctx, updated, cephconf.Path, 0o644))
}
