package ceph

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/cephconf"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/testcontainers/testcontainers-go"
)

// monitorBootstrapView reads the live quorum of the cluster whose original
// FSID is fsid and returns its bootstrap addresses. It refuses a quorum of
// another cluster and one that monitorBootstrapAddresses refuses.
func monitorBootstrapView(ctx context.Context, conn cephConn, fsid string) (string, QuorumStatus, error) {
	status, err := daemonMaps{conn}.quorum(ctx)
	if err != nil {
		return "", QuorumStatus{}, fmt.Errorf("read current monitor bootstrap: %w", err)
	}
	if status.MonMap.FSID != fsid {
		return "", QuorumStatus{}, errors.New("ceph native monmap FSID differs from the original cluster")
	}
	addresses, err := monitorBootstrapAddresses(status)
	if err != nil {
		return "", QuorumStatus{}, err
	}
	return addresses, status, ctx.Err()
}

// currentMonitorBootstrapAddresses returns the live bootstrap addresses and
// the original FSID. The caller holds c.mu.
func (c *Container) currentMonitorBootstrapAddresses(ctx context.Context) (string, string, error) {
	if c.closed {
		return "", "", errClusterTerminated
	}
	_, fsid, err := c.bootstrap.confirmedTemplate()
	if err != nil {
		return "", "", err
	}
	addresses, _, err := monitorBootstrapView(ctx, c.conn(), fsid)
	if err != nil {
		return "", "", err
	}
	return addresses, fsid, nil
}

// refreshMonitorConfigAfterRemoval waits until the live quorum no longer
// names removedName (when it is not empty) and copies its bootstrap
// addresses into the template and every owned container's configuration.
// The caller holds c.mu throughout and supplies the operation deadline. Only
// native reads are polled here; membership is never mutated or daemons
// restarted. Each configuration is read through Docker's archive API, which
// also works when the container is stopped.
func (t monitorTopology) refreshMonitorConfigAfterRemoval(ctx context.Context, removedName string) error {
	template, fsid, err := t.bootstrap.confirmedTemplate()
	if err != nil {
		return err
	}
	addresses, err := t.awaitMonitorBootstrap(ctx, removedName, fsid)
	if err != nil {
		return err
	}
	control, err := t.publishMonitorTemplate(ctx, template, addresses, fsid, t.removedMonitors[removedName] != nil)
	if err != nil {
		return err
	}
	return t.distributeMonitorHost(ctx, control, addresses, removedName)
}

// awaitMonitorBootstrap waits for a quorum that confirms the removal of
// removedName, if one is pending, and returns its bootstrap addresses. The
// caller holds c.mu. When it fails, no configuration has changed; only the
// removal's record of the observed monmap epochs can have advanced.
func (t monitorTopology) awaitMonitorBootstrap(ctx context.Context, removedName, fsid string) (string, error) {
	var addresses string
	removal := t.removedMonitors[removedName]
	last, peers := "unavailable", "unavailable"
	err := clusterutil.Poll(ctx, func() (bool, error) {
		current, status, err := monitorBootstrapView(ctx, t.conn, fsid)
		if err != nil {
			return false, err
		}
		if removal != nil && !removal.observe(status) {
			if view := monitorViewSummary(status); view != last {
				last = view
				peers = t.survivorViews(ctx, removedName, fsid)
			}
			return false, fmt.Errorf("removal of monitor %s unconfirmed", removedName)
		}
		addresses = current
		return true, nil
	})
	if err != nil && removal != nil {
		err = fmt.Errorf("%w (before %s, via %s, CLI %s, refresh %s, survivors %s)", err, removal.before, removal.via, removal.reply, last, peers)
	}
	return addresses, err
}

// publishMonitorTemplate writes addresses into the control container's
// configuration, reads that file back when readBack is set, and then publishes
// the template for future clients. It returns the control container. The
// caller holds c.mu. When it fails, the control container's file can have
// changed, but the template and every other container are unchanged.
func (t monitorTopology) publishMonitorTemplate(ctx context.Context, template []byte, addresses, fsid string, readBack bool) (testcontainers.Container, error) {
	template, err := cephconf.ReplaceGlobalMonitorHost(template, addresses)
	if err != nil {
		return nil, fmt.Errorf("refresh future client configuration: %w", err)
	}
	control := t.conn.cliContainer()
	if control == nil {
		return nil, errControlUnavailable
	}
	if err := copyMonitorHost(ctx, control, addresses, ""); err != nil {
		return nil, fmt.Errorf("refresh control configuration: %w", err)
	}
	if readBack {
		config, err := readMonitorConfig(ctx, control)
		if err != nil {
			return nil, fmt.Errorf("read back control configuration: %w", err)
		}
		actual, err := cephconf.Read(config)
		if err != nil {
			return nil, fmt.Errorf("check control configuration: %w", err)
		}
		if actual.FSIDErr != nil || actual.FSID != fsid || actual.MonitorHost != addresses {
			return nil, errors.New("control configuration does not list the surviving monitor addresses")
		}
	}
	// Publish after the control's current file confirms the new addresses. A
	// later daemon copy failure must not keep new clients on removed monitors.
	t.bootstrap.publishConfig(template)
	return control, nil
}

// distributeMonitorHost copies addresses into the configuration of every
// other owned container. The caller holds c.mu. When it fails, the control
// container and the template already have the new addresses, and any of the
// other containers can have them too; a retry copies only what is missing.
func (t monitorTopology) distributeMonitorHost(ctx context.Context, control testcontainers.Container, addresses, removedName string) error {
	targets, err := t.monitorConfigTargets(ctx, control, removedName)
	if err != nil {
		return err
	}
	var errs []error
	for _, target := range targets {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		if err := copyMonitorHost(ctx, target.container, addresses, ""); err != nil {
			errs = append(errs, fmt.Errorf("refresh %s configuration: %w", target.name, err))
		}
	}
	return errors.Join(errs...)
}

func monitorBootstrapAddresses(status QuorumStatus) (string, error) {
	names := make(map[string]bool)
	var endpoints []string
	for _, mon := range status.MonMap.Mons {
		if mon.Name == "" || names[mon.Name] || len(mon.PublicAddrs.Addrvec) == 0 {
			return "", errors.New("native monmap has empty/duplicate members or missing addresses")
		}
		names[mon.Name] = true
		var addresses []string
		seen := make(map[string]bool)
		for _, addr := range mon.PublicAddrs.Addrvec {
			endpoint, nonce, hasNonce := strings.Cut(addr.Addr, "/")
			host, port, err := net.SplitHostPort(endpoint)
			ip, ipErr := netip.ParseAddr(host)
			number, portErr := strconv.Atoi(port)
			if err != nil || ipErr != nil || ip.IsUnspecified() || portErr != nil || number < 1 || number > 65535 || (addr.Type != "v1" && addr.Type != "v2") {
				return "", errors.New("native monmap contains an invalid bootstrap address")
			}
			if hasNonce {
				if _, err := strconv.ParseUint(nonce, 10, 64); err != nil {
					return "", errors.New("native monmap contains an invalid address nonce")
				}
			}
			// Ceph prints IPv4-mapped addresses in a form it cannot parse.
			address := addr.Type + ":" + net.JoinHostPort(cephAddress(ip), port)
			if seen[address] {
				return "", errors.New("native monmap contains a duplicate member address")
			}
			seen[address] = true
			addresses = append(addresses, address)
		}
		endpoints = append(endpoints, "["+strings.Join(addresses, ",")+"]")
	}
	quorum := make(map[string]bool)
	for _, name := range status.QuorumNames {
		if !names[name] || quorum[name] {
			return "", errors.New("native quorum has unknown or duplicate members")
		}
		quorum[name] = true
	}
	if !monitorMajority(len(quorum), len(names)) {
		return "", errors.New("monitor membership has no majority quorum")
	}
	return strings.Join(endpoints, " "), nil
}

type monitorConfigTarget struct {
	name      string
	container testcontainers.Container
}

// The topology caller holds c.mu. Deduplicate the generic service handles and
// filesystem/gateway descriptors without calling accessors that re-lock c.mu.
func (t monitorTopology) monitorConfigTargets(ctx context.Context, control testcontainers.Container, removedName string) ([]monitorConfigTarget, error) {
	var candidates []monitorConfigTarget
	client, err := t.client(ctx)
	if err != nil {
		return nil, err
	}
	add := func(name string, ctr testcontainers.Container) {
		if ctr != nil {
			candidates = append(candidates, monitorConfigTarget{name: name, container: ctr})
		}
	}
	add("client", client)
	if t.firstMonitorStands() && removedName != "a" && t.removedMonitors["a"] == nil {
		add("mon.a", t.first)
	}
	for name, mon := range t.roster.eachMonitor() {
		if mon != nil && name != removedName && t.removedMonitors[name] == nil {
			add("mon."+name, mon.Container)
		}
	}
	for name, mgr := range t.roster.eachManager() {
		if mgr != nil && !mgr.terminated {
			add("mgr."+name, mgr.Container)
		}
	}
	if initial := t.roster.manager("a"); initial == nil || !initial.terminated {
		add("mgr.a", t.roster.initialManager())
	}
	for id, osd := range t.osds.osdHandles.each() {
		if osd != nil && !osd.purged {
			add(fmt.Sprintf("osd.%d", id), osd.Container)
		}
	}
	for name, ctr := range t.roster.eachService() {
		add(name, ctr)
	}
	for _, targets := range t.serviceTargets() {
		for _, name := range slices.Sorted(maps.Keys(targets)) {
			add(name, targets[name])
		}
	}
	slices.SortFunc(candidates, func(a, b monitorConfigTarget) int { return strings.Compare(a.name, b.name) })
	seen := map[string]bool{control.GetContainerID(): true}
	var targets []monitorConfigTarget
	for _, target := range candidates {
		id := target.container.GetContainerID()
		if id != "" && seen[id] {
			continue
		}
		seen[id] = true
		targets = append(targets, target)
	}
	return targets, nil
}

// refreshMonitorConfig refreshes the control configuration after a monitor
// change. The caller holds c.mu.
func (t monitorTopology) refreshMonitorConfig(ctx context.Context) error {
	return t.refreshMonitorConfigAfterRemoval(ctx, "")
}

// RefreshMonitorConfig copies the live quorum's bootstrap addresses into the
// global mon_host entry of every owned daemon's ceph.conf, including stopped
// daemons, without starting or restarting them. Other entries and comments are
// retained. Caller-owned clients and multicluster daemon configs are not copied.
//
// AddMonitor and MonitorContainer.Remove already refresh these files. Retry this method
// after an AddMonitor that joined native membership but could not copy every
// config; retry MonitorContainer.Remove itself after a partial removal. Successful copies
// and the future-client template are retained on partial failure. Repeating a
// refresh reads each current file and skips copies that are already up to date.
// External config writers must not race this operation: Docker has no file CAS.
//
//purpose:condition,handoff
func (c *Container) RefreshMonitorConfig(ctx context.Context) error {
	if c == nil {
		return invalid(errors.New("ceph cluster is unavailable"))
	}
	if err := c.lockTopologyStep(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	return c.monitorTopology().refreshMonitorConfig(ctx)
}
