package ceph

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
)

// AdoptAdminKeyring installs the client.admin entry returned by an external
// Ceph auth rotation after a daemon upgrade. Supply an Essential image and,
// for a split toolkit, Client, or use All. Both must understand the new key.
// The fixture replaces its CLI containers, refreshes MON, MGR and OSD files and
// uses the key for future launches. Reacquire ControlContainer and
// ClientContainer afterwards. Startup facts and default daemon images stay
// unchanged. Existing service containers (including RGW and MDS) keep
// their old admin files, as do caller-owned clients. Use RefreshServiceAdminKeyring for each owned MDS or RGW.
// New services need images that can read the adopted key.
//
// Quiesce commands and clients first and keep all core daemons running.
// A failed update can leave partial changes. Retry with the same keyring
// and images before resuming work.
//
//purpose:condition,handoff
func (c *Container) AdoptAdminKeyring(ctx context.Context, keyring []byte, images ImageSet) error {
	if c == nil {
		return invalidRequest("ceph cluster is unavailable")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	adoption, err := c.newAdminAdoption(keyring, images)
	if err != nil {
		return err
	}
	if err := c.lockTopologyStep(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	mons := c.monitorTopology().monitorsLocked()
	if err := adoption.verifyKey(ctx, mons); err != nil {
		return err
	}
	if err := c.toolkit.lock(ctx); err != nil {
		return err
	}
	defer c.toolkit.unlock()
	if err := c.authLedger().stopEarlierAuthCommands(ctx, "client.admin"); err != nil {
		return err
	}
	// A failure from here on leaves a partial change, which a retry with the
	// same keyring and images completes.
	generation := adoption.publishKey()
	if err := adoption.replaceAdminCLIs(ctx); err != nil {
		return err
	}
	if err := adoption.refreshCoreDaemons(ctx, mons); err != nil {
		return err
	}
	generation.ready = true
	return nil
}

// adminAdoption is one admitted AdoptAdminKeyring call. Its methods are the
// steps of the call, in order.
type adminAdoption struct {
	c      *Container
	images ImageSet
	// split means that the cluster has a client container of its own image.
	split bool
	// key is the adopted key, entry its keyring, and previous the key that
	// publishKey replaced.
	key, previous string
	entry         []byte
}

// newAdminAdoption checks the arguments of AdoptAdminKeyring. It reads only
// facts that never change after the start, so it needs no lock.
func (c *Container) newAdminAdoption(keyring []byte, images ImageSet) (*adminAdoption, error) {
	images, err := images.normalized()
	if err != nil {
		return nil, invalid(err)
	}
	original := c.staticFacts().Images
	split := original.Client != "" && original.Client != original.Essential
	if split && images.Client == "" {
		return nil, invalidRequest("a replacement client image is required")
	}
	keys := clusterutil.KeyringKeys(keyring, "client.admin")
	if len(keys) != 1 || keys[0].Value == "" {
		return nil, invalidRequest("expected one client.admin key")
	}
	key := keys[0].Value
	if _, err := base64.StdEncoding.DecodeString(key); err != nil {
		return nil, invalidRequest("invalid client.admin key")
	}
	return &adminAdoption{c: c, images: images, split: split, key: key, entry: keyringEntry("client.admin", key)}, nil
}

// verifyKey authenticates with the key on the first of mons, which must run.
// The caller holds c.mu.
func (a *adminAdoption) verifyKey(ctx context.Context, mons []*MonitorContainer) error {
	if len(mons) == 0 || mons[0].Container == nil {
		return invalidRequest("need a running monitor to verify client.admin")
	}
	// Docker accepts a staged copy even when the monitor is stopped.
	// Check admission separately from failures after dispatch.
	mon := mons[0].Container
	state, err := mon.State(ctx)
	if err := serviceAdminError(ctx, err); err != nil {
		return fmt.Errorf("inspect monitor before verifying client.admin: %w", err)
	}
	if state == nil || !state.Running || state.Paused {
		return invalidRequest("need a running monitor to verify client.admin")
	}
	if err := verifyAdminKey(ctx, mon, a.entry); err != nil {
		return safeDispatchedAdminError(ctx, err, a.key)
	}
	return nil
}

// publishKey makes the key the cluster's admin key for redaction, for service
// files and for later launches. The returned generation stays not ready until
// the caller has replaced every working copy. The caller holds c.mu.
func (a *adminAdoption) publishKey() *adminGeneration {
	_, old := a.c.bootstrap.clones()
	a.previous = clientKey(old, "client.admin")
	ledger := a.c.authLedger()
	ledger.authRecords.addSecret(a.previous)
	ledger.authRecords.addSecret(a.key)
	generation := a.c.serviceAdminGeneration()
	generation.begin(old, a.entry)
	a.c.bootstrap.publishKeyring(a.entry)
	return generation
}

// replaceAdminCLIs replaces the toolkit and control containers, which hold the
// previous key, with new ones of the adopted images. The caller holds c.mu and
// then the toolkit's startup lock.
func (a *adminAdoption) replaceAdminCLIs(ctx context.Context) error {
	c := a.c
	if client := c.toolkit.current(); client != nil {
		if err := client.Terminate(ctx); !onlyMissingHostResource(err) {
			return fmt.Errorf("remove previous toolkit: %w", safeAdminError(ctx, classifyDocker(ctx, err), a.key, a.previous))
		}
		c.toolkit.clear()
	}
	if err := c.controlPlane.terminate(ctx, testcontainers.StopTimeout(terminationStopTimeout)); err != nil {
		return fmt.Errorf("remove previous control: %w", safeAdminError(ctx, classifyDocker(ctx, err), a.key, a.previous))
	}
	if err := c.controlPlane.ensure(ctx, func() (testcontainers.Container, error) { return c.startAdminCLI(ctx, a.images.Essential, "control") }); err != nil {
		return safeAdminError(ctx, err, a.key, a.previous)
	}
	if !a.split {
		return nil
	}
	client, err := c.startAdminCLI(ctx, a.images.Client, "client")
	c.toolkit.publish(client)
	c.toolkit.markReady(err == nil)
	if err != nil {
		return safeAdminError(ctx, err, a.key, a.previous)
	}
	return nil
}

// refreshCoreDaemons replaces the admin keyring file of every MON in mons and
// of every MGR and OSD. The caller holds c.mu.
func (a *adminAdoption) refreshCoreDaemons(ctx context.Context, mons []*MonitorContainer) error {
	for _, mon := range mons {
		if err := a.refreshCoreDaemon(ctx, mon.Container, "mon."+mon.DaemonName); err != nil {
			return err
		}
	}
	for name, mgr := range a.c.monitorTopology().roster.eachManager() {
		if mgr != nil && !mgr.terminated {
			if err := a.refreshCoreDaemon(ctx, mgr.Container, "mgr."+name); err != nil {
				return err
			}
		}
	}
	for _, osd := range a.c.fleet.osdHandles.sorted() {
		if err := a.refreshCoreDaemon(ctx, osd.Container, fmt.Sprintf("osd.%d", osd.ID)); err != nil {
			return err
		}
	}
	return nil
}

// refreshCoreDaemon replaces the admin keyring file in ctr, the container of
// the daemon name. The caller holds c.mu.
func (a *adminAdoption) refreshCoreDaemon(ctx context.Context, ctr testcontainers.Container, name string) error {
	if ctr == nil {
		return fmt.Errorf("missing container for %s", name)
	}
	if err := a.c.authLedger().placeDaemonKeyring(ctx, ctr, "client.admin", a.key, "/etc/ceph/ceph.client.admin.keyring"); err != nil {
		return fmt.Errorf("refresh %s: %w", name, safeDispatchedAdminError(ctx, err, a.key, a.previous))
	}
	return nil
}

func (c *Container) startAdminCLI(ctx context.Context, image, name string) (testcontainers.Container, error) {
	ctr, err := runContainer(ctx, image, c.adminCLIOptions(name)...)
	if err == nil && ctr == nil {
		err = errors.New("no container returned")
	}
	return ctr, adminCLIStartError(ctx, ctr, image, name, err)
}

func adminCLIStartError(ctx context.Context, ctr testcontainers.Container, image, name string, err error) error {
	if err == nil {
		return nil
	}
	if !classified(err) || ctx.Err() != nil {
		err = classifyDocker(ctx, err)
	}
	return fmt.Errorf("start replacement %s CLI from %s: %w", name, image, withStartupContext(ctx, "", err, startupTarget{name, ctr}))
}

// Check the supplied key before replacing any working copies. Neither the
// command line nor a failed authentication diagnostic carries the input.
func verifyAdminKey(ctx context.Context, mon testcontainers.Container, entry []byte) (result error) {
	path := "/tmp/tc-admin-" + uuid.NewString()
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
		defer cancel()
		code, _, err := mon.Exec(cleanup, []string{"rm", "-f", path})
		if err := adminExecError(cleanup, "rm", code, err); err != nil {
			result = errors.Join(result, fmt.Errorf("remove staged client.admin keyring: %w", err))
		}
	}()
	if err := mon.CopyToContainer(ctx, entry, path, 0o600); err != nil {
		return fmt.Errorf("stage client.admin keyring: %w", classifyDispatched(ctx, err))
	}
	code, _, err := mon.Exec(ctx, []string{"ceph", "--connect-timeout", "5", "--keyring", path, "status"})
	if failure := adminExecError(ctx, "ceph", code, err); failure != nil {
		if errors.Is(failure, ErrNativeFailure) {
			return fmt.Errorf("could not authenticate client.admin on the monitor: %w", failure)
		}
		return fmt.Errorf("execute client.admin verification: %w", failure)
	}
	return nil
}

// Keep the exit status without retaining any command output.
func adminExecError(ctx context.Context, program string, code int, err error) error {
	if err != nil {
		return classifyDispatched(ctx, err)
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if code != 0 {
		return nativeFailure(program, code, nil, nil)
	}
	return nil
}

// Drop the entire cause chain if an engine diagnostic echoes a credential.
func safeAdminError(ctx context.Context, err error, keys ...string) error {
	return hideAdminKeys(ctx, err, serviceAdminError, keys...)
}

func safeDispatchedAdminError(ctx context.Context, err error, keys ...string) error {
	return hideAdminKeys(ctx, err, dispatchedAdminError, keys...)
}

func hideAdminKeys(ctx context.Context, err error, redact func(context.Context, error) error, keys ...string) error {
	for _, key := range keys {
		if key != "" && strings.Contains(err.Error(), key) {
			return redact(ctx, err)
		}
	}
	return err
}
