package ceph

import (
	"context"
	"fmt"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
)

func (c *Container) daemonVersion(ctx context.Context, handle daemonHandle) (string, error) {
	output, err := c.adminSocket(ctx, handle, "version")
	if err != nil {
		return "", err
	}
	kind, id := handle.daemonRef()
	version, err := clusterutil.ParseDaemonVersion(output)
	if err != nil {
		return "", fmt.Errorf("version of %s.%s: %w", kind, id, err)
	}
	return version, nil
}

// Version returns the release that this running OSD reports itself, such as
// "20.2.4", read from its own admin socket. It does not use CephVersion, which
// describes the first MON and the CLI, so it is the way to see the release of an
// OSD that OSDOptions.WithImage started from another image. It works under the
// same conditions as AdminSocket, and a stopped daemon, a stale handle or an
// unrecognized reply returns an error.
//
//purpose:observation
func (o *OSDContainer) Version(ctx context.Context) (string, error) {
	c, err := o.cluster("OSDContainer.Version")
	if err != nil {
		return "", err
	}
	return c.daemonVersion(ctx, o)
}

// Version returns the release that this running MON reports itself, such as
// "20.2.4", from its own admin socket. A stopped daemon, a stale handle or
// an unrecognized reply returns an error.
//
//purpose:observation
func (m *MonitorContainer) Version(ctx context.Context) (string, error) {
	c, err := m.cluster("MonitorContainer.Version")
	if err != nil {
		return "", err
	}
	return c.daemonVersion(ctx, m)
}

// Version returns the release that this running MGR reports itself, such as
// "20.2.4", from its own admin socket. A stopped daemon, a stale handle or
// an unrecognized reply returns an error.
//
//purpose:observation
func (m *ManagerContainer) Version(ctx context.Context) (string, error) {
	c, err := m.cluster("ManagerContainer.Version")
	if err != nil {
		return "", err
	}
	return c.daemonVersion(ctx, m)
}
