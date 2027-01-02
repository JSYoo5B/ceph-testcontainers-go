package cephfs

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/mdsmap"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

func (f mdsFleet) startMDS(ctx context.Context) error {
	return f.startMDSWithService(ctx, f.startService)
}

// mdsStarter starts the named service container from an image.
type mdsStarter = func(context.Context, string, string, ...testcontainers.ContainerCustomizer) (testcontainers.Container, error)

// startService starts an MDS container that the cluster owns.
func (f mdsFleet) startService(ctx context.Context, name, image string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
	return servicehook.StartService(ctx, f.core.Cluster(), name, image, opts...)
}

// The private service seam preserves real daemon/partial publication while
// allowing lifecycle units to avoid Docker. Production always uses startService.
func (f mdsFleet) startMDSWithService(ctx context.Context, start mdsStarter) error {
	_, err := f.startMDSWithAdmission(ctx, start, MDSOptions{}, nil, nil)
	return err
}

// mdsStartAdmission is what the admission phase of startMDSWithAdmission hands
// to the later phases: the reserved daemon name, the customizers read under the
// cluster mutex, whether this start consumed cold permission, and the control
// container selected for the auth command (cold and replacement starts only).
type mdsStartAdmission struct {
	id      string
	opts    []testcontainers.ContainerCustomizer
	cold    bool
	control testcontainers.Container
}

// startMDSWithAdmission starts one MDS with options. The admit hook belongs only
// to explicit replacement, and the published hook to replacement and AddMDS;
// ordinary and cold starts, through startMDSWithService, pass nil hooks.
// Admission and publication run under c.mu; auth and startService run unlocked.
//
// The function runs three phases: admitMDSStart (under c.mu, released before it
// returns), createMDSCredentials (unlocked) and publishStartedMDS (under c.mu).
// The service start between the last two is unlocked. The caller holds setupMu
// for all of it (see filesystemRegistry.setupMu).
func (f mdsFleet) startMDSWithAdmission(ctx context.Context, start mdsStarter, options MDSOptions, admit func(context.Context, string) (testcontainers.Container, error), published func(*MDS)) (*MDS, error) {
	a, err := f.admitMDSStart(ctx, admit)
	if err != nil {
		return nil, err
	}
	id, cold := a.id, a.cold
	keyring, err := f.createMDSCredentials(ctx, a, admit != nil)
	if err != nil {
		return nil, err
	}
	moduleOpts := f.daemonOptions(id, keyring)
	moduleOpts = append(moduleOpts, a.opts...)
	image := options.imageOr(f.clusterImage())
	moduleOpts = append(moduleOpts, options.settleImage(&image))
	ctr, err := start(ctx, "mds."+id, image, moduleOpts...)
	// Publish only a real handle: a starter may return a typed nil with its
	// error when no container was created.
	ctr = servicehook.DiagnosticHandle(ctr)
	daemon := f.publishStartedMDS(ctx, id, image, ctr, err, published)
	if cold && (err != nil || ctr == nil) {
		return nil, clusterutil.OperationError(ctx, "start initial MDS service", err)
	}
	if admit != nil && (err != nil || ctr == nil || ctx.Err() != nil) {
		return daemon, clusterutil.OperationError(ctx, "start replacement MDS service", err)
	}
	return daemon, err
}

// daemonOptions is the container recipe of the MDS id with its keyring.
func (f mdsFleet) daemonOptions(id string, keyring []byte) []testcontainers.ContainerCustomizer {
	return []testcontainers.ContainerCustomizer{
		testcontainers.WithEnv(map[string]string{"CEPH_MDS_ID": id, "CEPH_FILESYSTEM": f.core.Name()}),
		testcontainers.WithEntrypoint("/bin/sh", "/tc/mds.sh"), testcontainers.WithCmd(),
		testcontainers.WithFiles(servicehook.ScriptFile("mds"), clusterutil.TextFile("/etc/ceph/mds.keyring", keyring, 0o600)),
		clusterutil.WaitReady(servicehook.StartupTimeout(f.core.Cluster()), wait.ForExec([]string{"test", "-S", "/var/run/ceph/ceph-mds." + id + ".asok"})),
	}
}

// admitMDSStart is the admission phase: it takes the topology mutex, checks that
// the cluster is open and this handle is the registered filesystem, reads the
// next name and the customizers, runs the cold-start ownership and control
// checks and consumes cold permission, runs the replacement admission hook, and
// reserves the name index. The mutex is released on every return, before any
// auth command.
func (f mdsFleet) admitMDSStart(ctx context.Context, admit func(context.Context, string) (testcontainers.Container, error)) (*mdsStartAdmission, error) {
	c := f.core.Cluster()
	if err := servicehook.LockTopology(ctx, c); err != nil {
		return nil, err
	}
	if !f.core.Registered() {
		servicehook.Unlock(c)
		return nil, servicehook.Invalid(errors.New("cephfs cluster is terminated or filesystem ownership changed"))
	}
	id := f.mds.roster.nextID(f.core.Name())
	opts := f.mds.roster.customizers()
	cold := f.mds.coldMDS != nil && !f.mds.coldMDS.attempted
	var control testcontainers.Container
	if cold {
		if f.core.Native() != f.mds.coldMDS.identity || *f.first != nil || f.mds.roster.count() != 0 || f.mds.roster.issued() != 0 {
			servicehook.Unlock(c)
			return nil, servicehook.Invalid(errors.New("original cold MDS ownership changed before startup"))
		}
		var err error
		control, err = c.ControlContainer(ctx)
		if err != nil || control == nil {
			servicehook.Unlock(c)
			return nil, clusterutil.OperationError(ctx, "select initial MDS auth control", err)
		}
		if err := f.checkColdSelectedControl(ctx, control); err != nil {
			servicehook.Unlock(c)
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			servicehook.Unlock(c)
			return nil, err
		}
		// All owner/control admission has succeeded. The next call attempts
		// owned native auth mutation; uncertainty cannot authorize another first.
		f.mds.coldMDS.attempted = true
	}
	if admit != nil {
		var err error
		control, err = admit(ctx, id)
		if err != nil || control == nil {
			servicehook.Unlock(c)
			return nil, clusterutil.OperationError(ctx, "admit replacement MDS startup", err)
		}
	}
	f.mds.roster.reserveIndex()
	servicehook.Unlock(c)
	return &mdsStartAdmission{id: id, opts: opts, cold: cold, control: control}, nil
}

// createMDSCredentials runs the auth command for the reserved daemon, without
// any lock. A cold or replacement start sends it through the control container
// selected during admission; an ordinary start uses the cluster CLI.
// The key is recorded before the command that creates it, so removal deletes
// it even when the reply is lost. A key that existed before belongs to the
// caller: the daemon uses it, but it is not recorded and never deleted. Cold
// and replacement starts refused such a key during admission.
func (f mdsFleet) createMDSCredentials(ctx context.Context, a *mdsStartAdmission, replacement bool) ([]byte, error) {
	args := []string{"auth", "get-or-create", "mds." + a.id,
		"mon", "allow profile mds", "mgr", "allow profile mds",
		"osd", "allow rw tag cephfs *=*", "mds", "allow"}
	if a.cold || replacement {
		f.recordMDSCredentials(a.id)
		keyring, err := servicehook.Command(ctx, a.control, controlCeph(args...)...)
		if err != nil {
			if replacement {
				return nil, clusterutil.OperationError(ctx, "create replacement MDS credentials", err)
			}
			return nil, clusterutil.OperationError(ctx, "create initial MDS credentials", err)
		}
		return keyring, nil
	}
	data, err := servicehook.AuthCommand(ctx, f.core.Cluster(), "inspect the MDS identities", "auth", "ls", "--format", "json")
	if err != nil {
		return nil, err
	}
	exists, err := mdsmap.IdentityPresent(data, "mds."+a.id)
	if err != nil {
		return nil, fmt.Errorf("inspect mds.%s credentials: %w", a.id, err)
	}
	if !exists {
		f.recordMDSCredentials(a.id)
	}
	keyring, err := f.core.Cluster().Ceph(ctx, args...)
	if err != nil {
		return nil, fmt.Errorf("create mds.%s credentials: %w", a.id, err)
	}
	return keyring, nil
}

// recordMDSCredentials records a key that this fleet is about to create, even
// when the command's reply is lost or the service starter never returns a
// container handle.
func (f mdsFleet) recordMDSCredentials(id string) {
	c := f.core.Cluster()
	servicehook.Lock(c)
	if f.mds.credentials == nil {
		f.mds.credentials = make(map[string]bool)
	}
	f.mds.credentials[id] = true
	servicehook.Unlock(c)
}

// publishStartedMDS is the publication phase: for a real handle (nil means the
// starter created no container) it takes the cluster mutex, records the daemon
// with its creation identity in the roster, sets the embedded Container if it
// was unset, runs the published hook and releases. It returns the published
// daemon, or nil when there was no handle. A start error does not stop
// publication: partial handles stay owned.
func (f mdsFleet) publishStartedMDS(ctx context.Context, id, image string, ctr testcontainers.Container, startErr error, published func(*MDS)) *MDS {
	if ctr == nil {
		return nil
	}
	c := f.core.Cluster()
	servicehook.Lock(c)
	daemon := &MDS{Container: ctr, DaemonName: id, ID: id, FilesystemName: f.core.Name()}
	// A failed or canceled identity capture never loses the cleanup handle or
	// changes the original starter's error.
	daemon.identity = &cephFSMDSIdentity{fleet: f, native: f.core.Native(), descriptor: daemon, container: ctr, name: id, image: image, cid: ctr.GetContainerID()}
	if startErr == nil && daemon.identity.native != nil && cephFSMDSFullCID(daemon.identity.cid) {
		fsid, confirmed, err := servicehook.ClusterIdentity(ctx, c)
		if err == nil && confirmed && ctx.Err() == nil {
			daemon.identity.fsid, daemon.identity.confirmed = fsid, true
		}
	}
	f.mds.roster.publish(daemon)
	if *f.first == nil {
		*f.first = ctr
	}
	if published != nil {
		published(daemon)
	}
	servicehook.Unlock(c)
	return daemon
}

func cephFSMDSID(name string, index int) string {
	if name == "tc-cephfs" && index == 0 {
		return "a"
	}
	return name + "-" + strconv.Itoa(index)
}
