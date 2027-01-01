package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// ManagerContainer is an owned active or standby manager.
// Use Remove for managed removal. The embedded Terminate deletes only
// the Docker container. It leaves fixture inventory and native membership
// behind, and subsequent Stop or Start can fail on the missing container.
type ManagerContainer struct {
	testcontainers.Container
	DaemonName  string
	owner       *Container
	authOwned   bool
	authPending bool
	terminated  bool
	image       string
}

// AddManager creates a named active/standby candidate and waits for its mgrmap
// registration. Existing daemon identities are rejected; it does not force
// active ownership away from an existing MGR.
// A name starts with a letter or digit, contains only letters, digits, '_',
// '.' and '-', and is at most 79 bytes long, the longest name whose admin
// socket path Ceph can bind. Another name is refused with ErrInvalidRequest
// before anything is created.
// With AddressDualStack it then checks the active MGR's advertised addresses
// and fails with ErrUnsupported when one family has no concrete address.
// The MGR starts from the cluster's MGR image, ClusterFacts.Images.MGR
// (ImageSet.MGR, the essential image by default); DaemonOptions.WithImage starts
// this one MGR from another image instead. A MGR started from a cluster MGR
// image other than the essential image must report ClusterFacts.CephVersion
// from ceph-mgr --version in a short-lived probe container of that image;
// otherwise AddManager fails before any identity, key or MGR container is
// created and returns no handle. Options
// are validated before the topology lock is taken or any identity is created.
//
// If identity creation loses its reply, AddManager returns a partial handle.
// A later call with the same name resumes that owned attempt after checking
// the native identity; a foreign identity found before the first attempt is
// still refused. Terminate also owns the partial attempt.
//
// Success does not mean every MGR module is ready; use
// Observer.WaitMGRModuleReady or Observer.WaitForClean.
//
//purpose:construction,condition
func (c *Container) AddManager(ctx context.Context, name string, opts ...DaemonOptions) (*ManagerContainer, error) {
	if err := validateDaemonName("manager", name); err != nil {
		return nil, err
	}
	daemon, err := resolveDaemonOptions(opts)
	if err != nil {
		return nil, err
	}
	if err := clockOnlyForMonitors(daemon, "AddManager"); err != nil {
		return nil, err
	}
	if err := c.lockTopology(ctx); err != nil {
		return nil, err
	}
	defer c.mu.Unlock()
	if c.closed {
		return nil, errClusterTerminated
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	mgr, err := c.monitorTopology().startManager(ctx, name, c.managerLaunch(daemon))
	if err != nil {
		return mgr, err
	}
	if err := (daemonMaps{c.conn()}).waitManagerRegistered(ctx, name); err != nil {
		return mgr, withStartupContext(ctx, "readiness", err, startupTarget{"mgr." + name, mgr.Container})
	}
	if err := c.checkDualStackAddresses(ctx); err != nil {
		return mgr, err
	}
	return mgr, nil
}

// startManager creates the identity of a new MGR and starts its container from
// launch.image, but does not wait for the MGR to register. With a
// launch.release it first requires the image's ceph-mgr to report that
// release, before any identity, key or MGR container exists, so that a
// mismatched image never runs the daemon, and then creates the MGR container
// from the image ID that passed that check rather than from launch.image, so
// that a reference moved in between cannot run another image with the MGR key.
// The handle keeps launch.image. The caller holds c.mu. The returned MGR is nil
// when the error came before it was owned.
func (t monitorTopology) startManager(ctx context.Context, name string, launch managerLaunch) (*ManagerContainer, error) {
	image, daemonImage := launch.image, launch.image
	mgr := t.roster.manager(name)
	if mgr != nil && (!mgr.authPending || mgr.Container != nil) {
		return nil, invalidRequest("manager %s is already owned", name)
	}
	if mgr != nil && mgr.image != image {
		return mgr, invalid(fmt.Errorf("manager %s retry must keep its original image", name))
	}
	data, err := authStore{t.conn}.clientCommand(ctx, "check manager identity", "auth", "ls", "--format", "json")
	if err != nil {
		return mgr, err
	}
	var identities struct {
		AuthDump []struct {
			Entity string `json:"entity"`
		} `json:"auth_dump"`
	}
	if err := json.Unmarshal(data, &identities); err != nil || identities.AuthDump == nil {
		return mgr, errors.New("decode manager identity listing")
	}
	identityPresent := false
	for _, identity := range identities.AuthDump {
		if identity.Entity == "mgr."+name {
			identityPresent = true
			if mgr == nil {
				return nil, invalid(fmt.Errorf("manager identity mgr.%s already exists", name))
			}
		}
	}
	status, err := readManagerStatus(ctx, t.conn.ceph)
	if err != nil {
		return mgr, err
	}
	if _, registered := managerMapGID(status, name); registered {
		return mgr, invalidRequest("manager %s is already registered", name)
	}
	if launch.release != "" {
		if daemonImage, err = t.probeManagerRelease(ctx, launch); err != nil {
			return mgr, err
		}
	}
	if mgr == nil {
		mgr = &ManagerContainer{DaemonName: name, owner: t.owner, authOwned: true, authPending: true, image: image}
		t.roster.addManager(name, mgr)
	}
	var key []byte
	if identityPresent {
		key, err = authStore{t.conn}.clientCommand(ctx, "read manager identity", "auth", "get", "mgr."+name)
	} else {
		key, err = authStore{t.conn}.clientCommand(ctx, "create manager identity", "auth", "get-or-create", "mgr."+name, "mon", "allow profile mgr", "osd", "allow *", "mds", "allow *")
	}
	if err != nil {
		return mgr, err
	}
	mgr.authPending = false
	if err := t.osds.clearSocket(ctx, "mgr."+name); err != nil {
		return mgr, err
	}
	mgr.Container, err = t.runDaemon(ctx, daemonImage, t.managerOptions(name, key)...)
	if name == "a" {
		t.roster.recordInitialManager(mgr.Container)
	}
	return mgr, withStartupContext(ctx, "", err, startupTarget{"mgr." + name, mgr.Container})
}

// managerOptions is the container recipe of MGR name with keyring key.
func (t monitorTopology) managerOptions(name string, key []byte) []testcontainers.ContainerCustomizer {
	return append([]testcontainers.ContainerCustomizer{t.adminClient(), t.quorumMember("mgr." + name), t.osds.startup.ownedLabel(),
		testcontainers.WithEntrypoint("/bin/sh", "/tc/mgr.sh"), testcontainers.WithCmd(t.settings.managerPoolArgs(name)...),
		testcontainers.WithEnv(map[string]string{"CEPH_MGR_ID": name}),
		testcontainers.WithFiles(scriptFile("mgr"), textFile("/etc/ceph/mgr.keyring", key, 0o600)),
		clusterutil.WaitReady(t.settings.startupTimeout, wait.ForExec([]string{"test", "-S", adminSocketPath("mgr." + name)})),
		testcontainers.WithExposedPorts(t.settings.managerExposedPorts()...)},
		t.osds.runDir.mounts()...)
}

// Leave the native precedence of any caller setting intact.
func (o options) managerPoolArgs(name string) []string {
	if !disableManagerPool {
		return nil
	}
	for _, section := range o.userConfig {
		if (section.name == "global" || section.name == "mgr" || section.name == "mgr."+name) && userConfigSets([]userConfigSection{section}, "mgr_pool") {
			return nil
		}
	}
	return []string{"--mgr-pool=false"}
}

// managerProbeRemovalTimeout bounds the removal of a MGR image release probe.
// The removal does not end with the caller's context, so that a cancelled
// start still removes the probe, but it must not hold the topology lock
// without bound when the Docker engine stalls; Terminate removes a probe that
// is left behind by the cluster's owner label.
var managerProbeRemovalTimeout = 30 * time.Second

// probeManagerRelease requires the ceph-mgr of launch.image to report
// launch.release and returns the ID of the image that reported it. It runs
// ceph-mgr --version in a short-lived idle container of the image that gets no
// keyring, cluster configuration or run directory, and removes it within
// managerProbeRemovalTimeout; the cluster's owner label lets Terminate remove
// it when that removal fails.
func (t monitorTopology) probeManagerRelease(ctx context.Context, launch managerLaunch) (imageID string, err error) {
	probe, err := t.runDaemon(ctx, launch.image, t.osds.startup.ownedLabel(), WithIdleEntrypoint())
	if probe != nil {
		defer func() {
			removeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), managerProbeRemovalTimeout)
			defer cancel()
			if terminateErr := probe.Terminate(removeCtx); terminateErr != nil {
				err = errors.Join(err, fmt.Errorf("remove MGR image release probe: %w", terminateErr))
			}
		}()
	}
	if err != nil {
		return "", fmt.Errorf("start MGR image release probe: %w", err)
	}
	if err := checkManagerRelease(ctx, probe, launch.release); err != nil {
		return "", err
	}
	inspect, err := probe.Inspect(ctx)
	if err != nil {
		return "", fmt.Errorf("read MGR image release probe image ID: %w", classifyDocker(ctx, err))
	}
	if inspect == nil || inspect.Image == "" {
		return "", errors.New("read MGR image release probe image ID: Docker reported none")
	}
	return inspect.Image, nil
}

// checkManagerRelease requires the ceph-mgr of a container to report release.
// A module added to a MGR image does not make another Ceph release acceptable.
func checkManagerRelease(ctx context.Context, ctr testcontainers.Container, release string) error {
	output, err := command(ctx, ctr, "ceph-mgr", "--version")
	if err != nil {
		return fmt.Errorf("read MGR image release: %w", err)
	}
	version, err := parseCephVersion(string(output))
	if err != nil {
		return fmt.Errorf("read MGR image release: %w", err)
	}
	if version != release {
		return fmt.Errorf("MGR image Ceph release %s differs from core %s", version, release)
	}
	return nil
}

// waitManagerRegistered waits until the MGR is the available active MGR or a
// standby.
func (dm daemonMaps) waitManagerRegistered(ctx context.Context, name string) error {
	if err := clusterutil.Poll(ctx, func() (bool, error) {
		status, err := readManagerStatus(ctx, dm.conn.ceph)
		if status.ActiveName == name && status.Available {
			return true, err
		}
		for _, standby := range status.Standbys {
			if standby.Name == name {
				return true, err
			}
		}
		return false, err
	}); err != nil {
		return fmt.Errorf("register manager %s: %w", name, err)
	}
	return nil
}

// removeManager implements ManagerContainer.Remove, which documents the behavior. The caller
// checks the handle under the topology lock.
func (c *Container) removeManager(ctx context.Context, handle *ManagerContainer) error {
	name := handle.DaemonName
	if err := validateDaemonName("manager", name); err != nil {
		return err
	}
	if err := c.lockTopology(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if c.closed {
		return errClusterTerminated
	}
	return c.monitorTopology().retireManager(ctx, handle)
}

// retireManager removes the owned MGR of handle once another running,
// registered owned manager can take over: it terminates the container,
// fails the daemon out of the manager map, waits for the replacement,
// deletes the identity and drops it from the roster. The caller holds c.mu
// and has admitted the call.
func (t monitorTopology) retireManager(ctx context.Context, handle *ManagerContainer) error {
	name := handle.DaemonName
	mgr, err := t.roster.currentManager(handle)
	if err != nil {
		return err
	}
	if !mgr.authOwned {
		return invalid(fmt.Errorf("manager %s is not owned", name))
	}
	if t.roster.managerCount() <= 1 {
		return invalid(errors.New("cannot remove the last manager candidate; add a replacement first"))
	}
	ctx, cancel := context.WithTimeout(ctx, t.settings.startupTimeout)
	defer cancel()
	status, err := readManagerStatus(ctx, t.conn.ceph)
	if err != nil {
		return err
	}
	gid, registered := managerMapGID(status, name)
	if registered && gid == 0 {
		return fmt.Errorf("manager %s has no daemon ID in the manager map", name)
	}
	candidates := make(map[string]bool)
	for otherName, other := range t.roster.eachManager() {
		if otherName == name || other.Container == nil || other.terminated || !other.authOwned {
			continue
		}
		if otherGID, present := managerMapGID(status, otherName); !present || otherGID == 0 {
			continue
		}
		state, err := other.State(ctx)
		if err != nil {
			return fmt.Errorf("inspect replacement manager %s: %w", otherName, classifyDocker(ctx, err))
		}
		if state != nil && state.Running && !state.Paused && !state.Restarting {
			candidates[otherName] = true
		}
	}
	if len(candidates) == 0 {
		return invalid(errors.New("no other running, registered owned manager; add or restart a replacement first"))
	}
	if t.fenceNative != nil && mgr.Container != nil {
		if err := t.fenceNative(ctx, mgr.GetContainerID()); err != nil {
			return fmt.Errorf("settle manager %s native commands: %w", name, err)
		}
	}
	// A failed manager that is still running can immediately beacon back into
	// the map. Delete its container first, then remove any remaining map entry.
	if mgr.Container != nil && !mgr.terminated {
		if err := mgr.Terminate(ctx); !onlyMissingHostResource(err) {
			return fmt.Errorf("terminate manager %s: %w", name, classifyDispatched(ctx, err))
		}
	}
	mgr.terminated = true
	if registered {
		// Ceph interprets a numeric argument as a daemon GID, even when a
		// daemon's name consists entirely of digits. Use the observed GID.
		if _, err := t.conn.ceph(ctx, "mgr", "fail", strconv.FormatUint(gid, 10)); err != nil {
			return fmt.Errorf("remove manager %s from the manager map: %w", name, err)
		}
	}
	if err := clusterutil.Poll(ctx, func() (bool, error) {
		status, err := readManagerStatus(ctx, t.conn.ceph)
		_, present := managerMapGID(status, name)
		return !present && status.Available && candidates[status.ActiveName], err
	}); err != nil {
		return fmt.Errorf("wait for manager replacement after removing %s: %w", name, err)
	}
	if _, err := (authStore{t.conn}).clientCommand(ctx, "delete manager identity", "auth", "del", "mgr."+name); err != nil {
		return err
	}
	t.roster.dropManager(name)
	// The removal is complete; a replacement that advertises an unreachable
	// address is reported, not undone.
	return t.checkAddresses(ctx)
}

func managerMapGID(status ManagerStatus, name string) (uint64, bool) {
	if status.ActiveName == name {
		return status.ActiveGID, true
	}
	for _, standby := range status.Standbys {
		if standby.Name == name {
			return standby.GID, true
		}
	}
	return 0, false
}

// ManagerStatus reports active ownership and registered standbys. Epoch is
// the native MGRMap epoch of the same read, so two observations can be
// ordered, and the fields of one ManagerStatus always belong to one map.
type ManagerStatus struct {
	Epoch      uint64 `json:"epoch"`
	Available  bool   `json:"available"`
	ActiveName string `json:"active_name"`
	ActiveGID  uint64 `json:"active_gid"`
	Standbys   []struct {
		Name string `json:"name"`
		GID  uint64 `json:"gid"`
	} `json:"standbys"`
}
