package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
)

// keys runs auth get-or-create-pending and returns the key and pending key.
func (call *authCall) keys(ctx context.Context) (authKeys, error) {
	out, err := call.mutate(ctx, "get-or-create-pending")
	if err != nil {
		return authKeys{}, err
	}
	return parseAuthKeys(out, "get-or-create-pending", call.entity)
}

// keyRotationLabel names the supervised commands of RotateKey in errors.
const keyRotationLabel = "key rotation"

// rotateDaemonKey implements RotateKey, which documents the behavior. It
// admits the call: the cluster is open, the handle is owned and current, and
// the topology names the daemon's container and keyring files. The auth
// ledger runs the rotation itself.
func (c *Container) rotateDaemonKey(ctx context.Context, handle daemonHandle) error {
	kind, id := handle.daemonRef()
	daemon := kind + "." + id
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	if err := c.lockTopologyStep(ctx); err != nil {
		return err
	}
	defer c.mu.Unlock()
	if !handle.ownedBy(c) {
		return invalid(fmt.Errorf("daemon %s is not owned by this cluster, or this handle is stale", daemon))
	}
	ctr, keyrings, err := c.monitorTopology().daemonKeyrings(kind, id)
	if err != nil {
		return err
	}
	ledger := c.authLedger()
	ledger.label = keyRotationLabel
	return ledger.rotateDaemon(ctx, daemon, ctr, keyrings)
}

// rotateDaemon gives the admitted daemon, whose container is ctr and whose
// keyring files are keyrings, a new key: it settles what earlier calls left,
// stages the pending key, hands it to the running daemon and its keyring
// files, and commits it. The caller holds c.mu.
func (l authLedger) rotateDaemon(ctx context.Context, daemon string, ctr testcontainers.Container, keyrings []string) (err error) {
	if err := l.stopEarlierAuthCommands(ctx, daemon); err != nil {
		return err
	}
	state, err := ctr.State(ctx)
	if err != nil {
		return fmt.Errorf("inspect %s: %w", daemon, classifyDocker(ctx, err))
	}
	if !state.Running || state.Paused {
		return invalid(fmt.Errorf("daemon %s must be running to receive a new key", daemon))
	}
	if err := l.checkRotationSupport(ctx, daemon); err != nil {
		return err
	}
	if err := l.settleEarlierRotation(ctx, daemon, daemonIdentity(ctr, state)); err != nil {
		return err
	}

	call := &authCall{l: l, entity: daemon}
	defer func() {
		// Whatever the outcome, no MON mutation of this call may apply later
		// unless the daemon's fence records it.
		settleCtx, settleCancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
		defer settleCancel()
		if settleErr := call.settle(settleCtx); settleErr != nil && err != nil {
			err = errors.Join(err, settleErr)
		}
	}()
	r := daemonRotation{l: l, call: call, daemon: daemon, ctr: ctr, keyrings: keyrings}

	before, err := authStore{l.conn}.keys(ctx, "get", daemon)
	if err != nil {
		return err
	}
	if done, err := r.finishEarlierHandoff(ctx, before); done || err != nil {
		return err
	}
	current, next, err := r.pendingKey(ctx, before)
	if err != nil {
		return err
	}
	if err := l.writeDaemonKeyrings(ctx, ctr, daemon, next, keyrings); err != nil {
		return r.abandon(ctx, next, err)
	}
	control, keyPath, err := r.stageKeyFile(ctx, next)
	if err != nil {
		return r.abandon(ctx, next, err)
	}
	removeErr, err := r.handOff(ctx, control, keyPath, next)
	if err != nil {
		return err
	}
	return r.commit(ctx, current, next, removeErr)
}

// lacksKeyRotation reports a release without the commands of a key rotation:
// auth get-or-create-pending and auth commit-pending of the MONs
// (src/mon/MonCommands.h) and rotate-key of the daemons
// (src/mon/MonClient.cc) are all new in 17.2.6. An unknown release is not one.
func lacksKeyRotation(version string) bool {
	return isQuincy(version) && version < "17.2.6"
}

// checkRotationSupport refuses a rotation with ErrUnsupported when a MON or
// the daemon runs a release that lacks its commands. It reads the releases
// that the MONs recorded, so a daemon that does not answer does not block it.
// Every MON counts, because any of them can become the leader that commits the
// key. A release that the MONs do not know is left to the native commands.
func (l authLedger) checkRotationSupport(ctx context.Context, daemon string) error {
	unsupported := func(target, version, capability string) error {
		return &OperationError{Kind: ErrUnsupported, Op: "RotateKey", Target: target, Version: version, Capability: capability}
	}
	out, err := l.conn.supervisedCommand(ctx, l.label, "ceph", "--connect-timeout", "5", "versions", "--format", "json")
	if err != nil {
		return fmt.Errorf("read the releases of the MONs: %w", err)
	}
	var releases struct {
		MONs map[string]int `json:"mon"`
	}
	if err := json.Unmarshal(out, &releases); err != nil {
		return errors.New("decode the releases of the MONs")
	}
	for text := range releases.MONs {
		if version, err := parseCephVersion(text); err == nil && lacksKeyRotation(version) {
			return unsupported("mon", version, "auth get-or-create-pending")
		}
	}
	kind, id, _ := strings.Cut(daemon, ".")
	out, err = l.conn.supervisedCommand(ctx, l.label, "ceph", "--connect-timeout", "5", kind, "metadata", id, "--format", "json")
	var failure *NativeFailure
	if errors.As(err, &failure) && failure.Errno == "ENOENT" {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read the release of %s: %w", daemon, err)
	}
	var metadata struct {
		Version string `json:"ceph_version"`
	}
	if err := json.Unmarshal(out, &metadata); err != nil {
		return fmt.Errorf("decode the metadata of %s", daemon)
	}
	if version, err := parseCephVersion(metadata.Version); err == nil && lacksKeyRotation(version) {
		return unsupported(daemon, version, "rotate-key")
	}
	return nil
}

// daemonRotation is one RotateKey call on an owned daemon after its admission:
// the daemon, its container and keyring files, and the authCall that collects
// the call's MON mutations. Its methods are the phases of rotateDaemon and
// run inside its critical section. The caller holds c.mu.
type daemonRotation struct {
	l        authLedger
	call     *authCall
	daemon   string
	ctr      testcontainers.Container
	keyrings []string
}

// finishEarlierHandoff settles a key that an earlier call handed to the
// daemon, before reads the auth entry now. It reports done when the MONs
// committed the handed key, which then only needs to reach the keyring files.
// It refuses a rotation while an earlier handoff may still reach the running
// daemon with another key. A pending key from an earlier call may already be
// in the daemon or its keyring files, so a resumed rotation keeps it.
func (r daemonRotation) finishEarlierHandoff(ctx context.Context, before authKeys) (done bool, err error) {
	fence := r.l.authRecords.fence(r.daemon)
	if fence == nil || fence.handedKey == "" || before.PendingKey == fence.handedKey {
		return false, nil
	}
	if before.PendingKey == "" && before.Key == fence.handedKey && !fence.handedDone {
		// The daemon authenticated with the handed key, and the MONs
		// committed it: the rotation has finished with it.
		if err := r.l.writeDaemonKeyrings(ctx, r.ctr, r.daemon, before.Key, r.keyrings); err != nil {
			return true, err
		}
		fence.handedDone = true
		return true, nil
	}
	return true, fmt.Errorf("an earlier handoff of a key to %s may still reach the running daemon, so RotateKey gives it no other key until its container restarts", r.daemon)
}

// pendingKey makes the MONs hold a pending key next beside the current key
// and returns both. A rotation that resumes an earlier pending key keeps it.
func (r daemonRotation) pendingKey(ctx context.Context, before authKeys) (current, next string, err error) {
	resumed := before.PendingKey != ""
	keys, err := r.call.keys(ctx)
	if err != nil {
		return "", "", err
	}
	if keys.PendingKey == "" || keys.Key != before.Key || (resumed && keys.PendingKey != before.PendingKey) {
		return "", "", fmt.Errorf("the keys of %s changed during the rotation; inspect ceph auth get %s", r.daemon, r.daemon)
	}
	return keys.Key, keys.PendingKey, nil
}

// abandon reports a failure before the handoff of next. It keeps the pending
// key and whatever the keyring files hold. Undoing it would race with a
// restart: a daemon that restarts from a file with the new key authenticates
// with it, and the MONs then commit the pending key on their own, which
// finishes the rotation.
func (r daemonRotation) abandon(ctx context.Context, next string, cause error) error {
	readCtx, readCancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer readCancel()
	if keys, err := (authStore{r.l.conn}).keys(readCtx, "get", r.daemon); err == nil && keys.Key == next && keys.PendingKey == "" {
		if err := r.l.writeDaemonKeyrings(readCtx, r.ctr, r.daemon, next, r.keyrings); err != nil {
			return errors.Join(cause, fmt.Errorf("%s restarted with the new key, which the MONs committed, but not all of its keyring files could get it: %w", r.daemon, err))
		}
		return nil
	}
	return fmt.Errorf("%w; the MONs keep accepting both keys of %s, and its keyring files may hold the new key, which the MONs commit on their own once the daemon authenticates with it. Call RotateKey again to finish the rotation", cause, r.daemon)
}

// stageKeyFile copies next into a new file in the control container, from
// which handOff gives it to the daemon. A copy that Docker completes after an
// error only creates this file, which later calls remove.
func (r daemonRotation) stageKeyFile(ctx context.Context, next string) (control testcontainers.Container, keyPath string, err error) {
	control = r.l.conn.cliContainer()
	keyPath = "/tmp/tc-rotate-" + uuid.NewString() + ".key"
	if err := control.CopyToContainer(ctx, []byte(next), keyPath, 0o600); err != nil {
		r.l.authRecords.addStray(control, keyPath, true)
		return nil, "", fmt.Errorf("copy the new key of %s: %w", r.daemon, classifyDispatched(ctx, err))
	}
	return control, keyPath, nil
}

// handOff gives next to the running daemon through ceph tell rotate-key from
// keyPath in control, and removes that file. removeErr is the failure to
// remove it, which later calls remove. A failed handoff records in the
// daemon's fence that next may still reach the daemon.
func (r daemonRotation) handOff(ctx context.Context, control testcontainers.Container, keyPath, next string) (removeErr, err error) {
	l, daemon := r.l, r.daemon
	_, tellErr := supervisedCommandIn(ctx, control, l.label, "ceph", "--connect-timeout", "5", "tell", daemon, "rotate-key", "-i", keyPath)
	cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cleanupCancel()
	_, removeErr = supervisedCommandIn(cleanupCtx, control, l.label, "rm", "-f", keyPath)
	if removeErr != nil {
		l.authRecords.addStray(control, keyPath, false)
	}
	if tellErr == nil {
		return removeErr, nil
	}
	fence := l.authRecords.fenceFor(daemon)
	// While the CLI may run, it may deliver the key to any later process
	// too, so handedTo stays unknown until a later call stops it.
	fence.handedKey, fence.handedTo, fence.handedDone = next, "", false
	if !fence.recordUnstopped(control, tellErr) {
		// The handoff has ended, so it can reach only the process that
		// runs now, or none.
		if after, err := r.ctr.State(cleanupCtx); err == nil && after != nil {
			fence.handedTo = daemonIdentity(r.ctr, after)
		}
	}
	return removeErr, errors.Join(fmt.Errorf("hand the new key to %s: %w; it is unknown whether the daemon holds it, so the MONs keep accepting both keys and its keyring files hold the new key. Call RotateKey again to finish with the same key; a different key needs a restart of %s first", daemon, tellErr, daemon), removeErr)
}

// commit commits next, which the daemon and its files hold, and reads the
// outcome back. The MONs accept next whether or not the commit applies. They
// also commit a pending key on their own once the daemon authenticates with
// it, and answer a commit that meets such a change without applying it, so
// the outcome is read back in any case, after settling when the commit
// failed. removeErr, the handoff's key-file removal failure, is part of every
// result.
func (r daemonRotation) commit(ctx context.Context, current, next string, removeErr error) error {
	daemon := r.daemon
	_, commitErr := r.call.mutate(ctx, "commit-pending")
	cleanupCtx, cleanupCancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cleanupCancel()
	if commitErr != nil {
		if settleErr := r.call.settle(cleanupCtx); settleErr != nil {
			return errors.Join(fmt.Errorf("commit the new key of %s, which the daemon holds: %w; the commit may still apply, and the MONs accept the new key either way", daemon, commitErr), settleErr, removeErr)
		}
	}
	after, readErr := authStore{r.l.conn}.keys(cleanupCtx, "get", daemon)
	if readErr != nil {
		return errors.Join(fmt.Errorf("read back the commit of the new key of %s: %w; the outcome is unknown, inspect ceph auth get %s", daemon, readErr, daemon), commitErr, removeErr)
	}
	if after.Key == next && after.PendingKey == "" {
		if fence := r.l.authRecords.fence(daemon); fence != nil && fence.handedKey == next {
			fence.handedDone = true
		}
		return removeErr
	}
	if commitErr == nil {
		commitErr = errors.New("the MONs answered without applying it")
	}
	if after.Key == current && after.PendingKey == next {
		return errors.Join(fmt.Errorf("commit the new key of %s, which the daemon holds: %w; the commit did not apply and no longer can, and the MONs accept both keys. Call RotateKey again or run ceph auth commit-pending %s", daemon, commitErr, daemon), removeErr)
	}
	return errors.Join(fmt.Errorf("commit the new key of %s: %w; the keys changed in an unexpected way, inspect ceph auth get %s", daemon, commitErr, daemon), removeErr)
}

// settleEarlierRotation updates the handoff fence of daemon, whose process is
// now identity, and settles the MONs when an earlier rotation left them
// unsettled.
func (l authLedger) settleEarlierRotation(ctx context.Context, daemon, identity string) error {
	fence := l.authRecords.fence(daemon)
	if fence == nil {
		return nil
	}
	switch {
	case fence.handedKey == "":
	case fence.handedTo == "":
		// The process that may hold the handoff is unknown; the one that runs
		// now is the only candidate left, so wait for it to restart.
		fence.handedTo = identity
	case identity != "" && identity != fence.handedTo:
		fence.handedKey, fence.handedTo, fence.handedDone = "", "", false
	}
	if err := l.settleFenceClients(ctx, daemon, fence); err != nil {
		return err
	}
	if fence.handedKey == "" && len(fence.clients) == 0 && len(fence.running) == 0 {
		l.authRecords.dropFence(daemon)
	}
	return nil
}

// keys runs ceph auth <verb> daemon, which must not change anything, and
// returns its key and pending key.
func (as authStore) keys(ctx context.Context, verb, daemon string) (authKeys, error) {
	out, err := as.conn.supervisedCommand(ctx, keyRotationLabel, "ceph", "--connect-timeout", "5", "auth", verb, daemon, "--format", "json")
	if err != nil {
		return authKeys{}, fmt.Errorf("auth %s %s: %w", verb, daemon, err)
	}
	return parseAuthKeys(out, verb, daemon)
}

// authKeys is the current and the pending key of an auth entry.
type authKeys struct{ Key, PendingKey string }

func parseAuthKeys(out []byte, verb, daemon string) (authKeys, error) {
	var result authKeys
	var entries []struct {
		Key        string `json:"key"`
		PendingKey string `json:"pending_key"`
	}
	if err := json.Unmarshal(out, &entries); err != nil || len(entries) != 1 || entries[0].Key == "" {
		return result, fmt.Errorf("auth %s %s returned an unexpected form", verb, daemon)
	}
	result.Key, result.PendingKey = entries[0].Key, entries[0].PendingKey
	return result, nil
}

func (l authLedger) writeDaemonKeyrings(ctx context.Context, ctr testcontainers.Container, daemon, key string, paths []string) error {
	for _, path := range paths {
		if err := l.placeDaemonKeyring(ctx, ctr, daemon, key, path); err != nil {
			return err
		}
	}
	return nil
}
