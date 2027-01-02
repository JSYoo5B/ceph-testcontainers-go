package ceph

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// daemonMaps is the cluster's native MON quorum and MGR map view: the quorum
// status, the removal of one MON from the monmap and the wait for a manager to
// register. It holds no state and takes no lock; the roster stays on Container
// under Container.mu.
type daemonMaps struct {
	conn cephConn
}

// MonitorContainer is an owned quorum member. Stop/Start preserves its store;
// MonitorContainer.Remove explicitly removes membership and deletes the container.
// Use Remove for managed removal. The embedded Terminate deletes only
// the Docker container. It leaves fixture inventory and native membership
// behind, and subsequent Stop or Start can fail on the missing container.
type MonitorContainer struct {
	testcontainers.Container
	DaemonName string
	owner      *Container
	image      string
}

func daemonName(index int) string {
	if index < 26 {
		return string(rune('a' + index))
	}
	return fmt.Sprintf("node-%d", index)
}

// adminCLIOptions is the container recipe of an idle container that runs the
// CLI with the admin identity: the control container, the feature client and
// their replacements. It is ready when it reaches the cluster.
func (c *Container) adminCLIOptions(member string) []testcontainers.ContainerCustomizer {
	return append([]testcontainers.ContainerCustomizer{
		c.adminClient(), c.quorumMember(member), c.startup.ownedLabel(), WithIdleEntrypoint(),
		clusterutil.WaitReady(c.settings.startupTimeout, wait.ForExec([]string{"ceph", "--connect-timeout", "5", "status"})),
	}, c.runDir.mounts()...)
}

// ensureControlPlane is called while topology holds c.mu. Separating CLI from
// MON a keeps topology operations available when that quorum member is stopped.
func (c *Container) ensureControlPlane(ctx context.Context) error {
	return c.controlPlane.ensure(ctx, func() (testcontainers.Container, error) {
		ctr, err := testcontainers.Run(ctx, c.settings.essentialImage, c.adminCLIOptions("control")...)
		if ctr == nil {
			return nil, withStartupContext(ctx, "", err, startupTarget{name: "control"})
		}
		return ctr, withStartupContext(ctx, "", err, startupTarget{"control", ctr})
	})
}

// monitorsLocked lists the owned MONs. The caller holds c.mu.
func (t monitorTopology) monitorsLocked() []*MonitorContainer {
	result := make([]*MonitorContainer, 0, t.roster.monitorCount()+1)
	if t.firstMonitorStands() {
		result = append(result, &MonitorContainer{Container: t.first, DaemonName: "a", owner: t.owner, image: t.settings.essentialImage})
	}
	for _, mon := range t.roster.eachMonitor() {
		result = append(result, mon)
	}
	slices.SortFunc(result, func(a, b *MonitorContainer) int { return strings.Compare(a.DaemonName, b.DaemonName) })
	return result
}

// quorum implements Observer.QuorumStatus.
func (dm daemonMaps) quorum(ctx context.Context) (QuorumStatus, error) {
	control, err := dm.conn.controlContainer(ctx)
	if err != nil {
		return QuorumStatus{}, fmt.Errorf("select monitor quorum control: %w", err)
	}
	return queryMonitorQuorum(ctx, control)
}

// waitForQuorum implements the observer wait and is available to cluster startup.
func (c *Container) waitForQuorum(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	return c.pollCluster(ctx, func() (bool, error) {
		status, err := daemonMaps{c.conn()}.quorum(ctx)
		return status.hasMajority(), err
	})
}
