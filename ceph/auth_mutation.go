package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/containerd/errdefs"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
)

// authFence records what earlier calls that change the auth entry of one
// entity, a daemon's key rotations or a client's key replacement, left
// uncertain. The caller holds c.mu.
type authFence struct {
	// handedKey is a key whose handoff may still reach the daemon process that
	// handedTo identifies by its container's ID and start time, or "" while
	// that is unknown. No other key may replace handedKey while that process
	// runs. handedDone means that the rotation to handedKey has finished.
	handedKey, handedTo string
	handedDone          bool
	// clients holds the clients of MON commands that may still apply; the next
	// call settles the MONs for them first.
	clients []mutationClient
	// running holds the commands that were not confirmed to have ended.
	running []unstoppedCommand
	// transition is a change of a client's auth entry whose outcome is not
	// known yet.
	transition *clientTransition
}

// containerFile is a file in the container that it was written in. The cluster
// may select another control container later, in which the file is missing.
type containerFile struct {
	ctr  testcontainers.Container
	path string
}

// mutationClient is a MON client that sent an auth change, or may have.
type mutationClient struct {
	// containerFile is where the client stores its messenger nonce.
	containerFile
	// nonces holds the messenger nonces of the sessions that may be the
	// client's, by which every MON lists them. It is nil while unknown, and
	// empty for a client that never connected.
	nonces map[uint64]bool
	// lost means that the container was removed before the nonce was read.
	lost bool
}

// containerRemoved reports whether Docker confirms that ctr no longer exists,
// which also means that no process of it runs any more.
func containerRemoved(ctx context.Context, ctr testcontainers.Container) (bool, error) {
	_, err := ctr.State(ctx)
	if errdefs.IsNotFound(err) {
		return true, nil
	}
	return false, err
}

// monitorMutationScript sends one MON command through librados. Before it
// sends the command, it stores in argv[1] the nonce of its messenger, by which
// every MON lists the client's sessions, so that settling can wait until no
// MON still holds a connection that could deliver the command. argv[2] is the
// command in JSON, and the file argv[3], when given, its input; its output
// goes to stdout and a failure exits 1. It shuts its client down before
// exiting, because a librados client left to the interpreter's shutdown
// sometimes aborts there, after the command applied (std::bad_variant_access
// or SIGSEGV, about 2.5% of runs on Squid 19.2.5 and Tentacle 20.2.4).
const monitorMutationScript = `import os,rados,re,sys
c=rados.Rados(conffile='/etc/ceph/ceph.conf')
try:
 c.connect(timeout=5)
 nonce=re.search(r'/(\d+)',c.get_addrs()).group(1)
 with open(sys.argv[1]+'.tmp','w') as f:
  f.write(nonce)
 os.rename(sys.argv[1]+'.tmp',sys.argv[1])
 inbuf=b''
 if len(sys.argv)>3:
  with open(sys.argv[3],'rb') as f:
   inbuf=f.read()
 ret,out,err=c.mon_command(sys.argv[2],inbuf)
finally:
 c.shutdown()
sys.stdout.buffer.write(out)
sys.stderr.write(err)
sys.exit(0 if ret==0 else 1)
`

// authCall collects the MON mutations of one call that changes the auth
// entry of entity, such as one RotateKey or ClientConfig.ReplaceKey call, until
// they are settled. The caller holds c.mu.
type authCall struct {
	l      authLedger
	entity string
	// clients holds the MON clients of the call's mutations.
	clients []mutationClient
	// unstopped means that the supervisor could not confirm that a mutation
	// stopped; the next call stops it before settling.
	unstopped bool
}

// mutate runs auth <verb> on the call's entity through
// monitorMutationScript and returns its output.
func (call *authCall) mutate(ctx context.Context, verb string) ([]byte, error) {
	return call.send(ctx, map[string]any{"prefix": "auth " + verb, "entity": call.entity, "format": "json"}, nil)
}

// send runs command through monitorMutationScript, with input, when it is
// not nil, as the command's input, and returns its output. The input goes
// to a file in the control container that send removes again.
func (call *authCall) send(ctx context.Context, command map[string]any, input []byte) ([]byte, error) {
	call.l.removeStrayAuthInputs(ctx)
	prefix, _ := command["prefix"].(string)
	path := "/tmp/tc-auth-" + uuid.NewString()
	encoded, err := json.Marshal(command)
	if err != nil {
		return nil, err
	}
	argv := []string{"python3", "-c", monitorMutationScript, path + ".client", string(encoded)}
	control := call.l.conn.cliContainer()
	if input != nil {
		if err := control.CopyToContainer(ctx, input, path+".in", 0o600); err != nil {
			// Docker may complete the copy after its request failed, also
			// after the removal below, so later calls remove it again.
			call.l.authRecords.addStray(control, path+".in", true)
			call.removeInput(ctx, control, path+".in")
			return nil, fmt.Errorf("%s %s: copy the input: %w", prefix, call.entity, err)
		}
		argv = append(argv, path+".in")
		// A script that still runs fails to read a removed input and sends
		// nothing.
		defer call.removeInput(ctx, control, path+".in")
	}
	call.clients = append(call.clients, mutationClient{containerFile: containerFile{control, path + ".client"}})
	out, err := supervisedCommandIn(ctx, control, call.l.label, argv...)
	if err != nil {
		if _, unconfirmed := supervised.Unconfirmed(err); unconfirmed {
			call.l.authRecords.fenceFor(call.entity).recordUnstopped(control, err)
			call.unstopped = true
		}
		return out, fmt.Errorf("%s %s: %w", prefix, call.entity, err)
	}
	return out, nil
}

// removeInput removes an input file in control, which may hold a key, or
// leaves it to later calls when it cannot.
func (call *authCall) removeInput(ctx context.Context, control testcontainers.Container, path string) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	if _, err := supervisedCommandIn(cleanupCtx, control, call.l.label, "rm", "-f", path); err != nil {
		call.l.authRecords.addStray(control, path, false)
	}
}

// removeStrayAuthInputs removes the files with keys that earlier calls could
// not remove for sure. A file whose copy failed is removed again by every
// later call, since nothing tells when Docker gave up on it. The files of a
// container that no longer exists are gone with it. The caller holds c.mu.
func (l authLedger) removeStrayAuthInputs(ctx context.Context) {
	containers := l.authRecords.strayContainers()
	if len(containers) == 0 {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	for _, ctr := range containers {
		paths := l.authRecords.strayPaths(ctr)
		if _, err := supervisedCommandIn(cleanupCtx, ctr, l.label, append([]string{"rm", "-f"}, paths...)...); err == nil {
			l.authRecords.forgetRemovedStrays(ctr)
		} else if removed, _ := containerRemoved(cleanupCtx, ctr); removed {
			l.authRecords.dropStrays(ctr)
		}
	}
}

// settle returns once no mutation of the call can apply any more, or records
// them in the daemon's fence, for the next call to settle first, and says so.
func (call *authCall) settle(ctx context.Context) error {
	if len(call.clients) == 0 {
		return nil
	}
	clients := call.clients
	call.clients = nil
	var err error
	if call.unstopped {
		call.l.monitorSettling().keepNonces(ctx, clients)
		err = errors.New("a MON command of this call may still run; the next call stops it and settles the MONs first")
	} else if err = call.l.settleClients(ctx, clients); err == nil {
		return nil
	} else {
		err = fmt.Errorf("a MON command of this call may still apply, so the next call settles the MONs first: %w", err)
	}
	fence := call.l.authRecords.fenceFor(call.entity)
	fence.clients = append(fence.clients, clients...)
	return err
}

// unstoppedCommand is a command that may still run: a supervised invocation in
// the control container or a Docker exec in a daemon container.
type unstoppedCommand struct {
	ctr testcontainers.Container
	// marker names a supervised invocation, and execID a Docker exec.
	marker, execID string
}

// recordUnstopped records the supervised invocation of err in the fence when
// its end is unconfirmed: its cancellation failed, or a signal killed its
// supervisor before its cleanup. It reports whether it did.
func (fence *authFence) recordUnstopped(ctr testcontainers.Container, err error) bool {
	marker, unconfirmed := supervised.Unconfirmed(err)
	if unconfirmed {
		fence.running = append(fence.running, unstoppedCommand{ctr: ctr, marker: marker})
	}
	return unconfirmed
}

// stopEarlierAuthCommands makes sure that no command of an earlier call on
// the auth entity, a daemon or a client, still runs.
func (l authLedger) stopEarlierAuthCommands(ctx context.Context, entity string) error {
	fence := l.authRecords.fence(entity)
	for fence != nil && len(fence.running) > 0 {
		run := fence.running[0]
		if err := l.stopCommand(ctx, run); err != nil {
			return fmt.Errorf("a command of an earlier call on %s may still run and cannot be stopped yet: %w", entity, err)
		}
		fence.running = fence.running[1:]
	}
	return nil
}

// settleClients settles the MONs for the MON commands of clients, then removes
// their nonce files. On an error, clients keeps the nonces found so far.
func (l authLedger) settleClients(ctx context.Context, clients []mutationClient) error {
	if err := l.monitorSettling().settle(ctx, clients); err != nil {
		return err
	}
	for _, file := range clients {
		_, _ = supervisedCommandIn(ctx, file.ctr, l.label, "rm", "-f", file.path)
	}
	return nil
}

// settleFenceClients settles what earlier calls on entity left in fence's
// clients and clears them; an error keeps them for the next call.
func (l authLedger) settleFenceClients(ctx context.Context, entity string, fence *authFence) error {
	if len(fence.clients) == 0 {
		return nil
	}
	if err := l.settleClients(ctx, fence.clients); err != nil {
		return fmt.Errorf("an earlier call on %s left a MON command that may still apply, and the MONs cannot be settled yet: %w", entity, err)
	}
	fence.clients = nil
	return nil
}

// stopCommand returns once run can no longer run.
func (l authLedger) stopCommand(ctx context.Context, run unstoppedCommand) error {
	if run.execID != "" {
		return classifyDispatched(ctx, l.daemonExecs.finish(ctx, run.execID))
	}
	// The canceler also confirms a command that ended with an earlier
	// instance of a restarted container. A stopped container confirms
	// nothing, because Docker may still start an exec that it accepted.
	err := supervised.Cancel(ctx, run.ctr, l.label, run.marker)
	if err == nil {
		return nil
	}
	removed, stateErr := containerRemoved(ctx, run.ctr)
	if removed {
		return nil
	}
	return errors.Join(err, classifyDispatched(ctx, stateErr))
}

// keyringEntry is the keyring of entity with key, the one form every keyring
// the fixture writes has.
func keyringEntry(entity, key string) []byte {
	return []byte("[" + entity + "]\n\tkey = " + strings.TrimSpace(key) + "\n")
}

// placeDaemonKeyring replaces the keyring file path in the daemon container.
// Docker may complete an archive copy after its request failed, so the
// content goes to a new file first, which only a Docker exec of mv, whose end
// the ledger can confirm, renames into place. An exec that may still run
// is recorded in the daemon's fence.
func (l authLedger) placeDaemonKeyring(ctx context.Context, ctr testcontainers.Container, daemon, key, path string) (result error) {
	staged := path + ".tc-" + uuid.NewString()
	// An interrupted admin adoption may be retried on these same containers.
	// Remove only this attempt's staging path, even after a lost copy reply.
	if daemon == "client.admin" {
		defer func() {
			if result == nil {
				return
			}
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
			defer cancel()
			if err := serviceAdminExec(cleanup, ctr, "rm", "-f", staged); err != nil {
				result = errors.Join(result, fmt.Errorf("remove staged admin keyring: %w", err))
			}
		}()
	}
	if err := ctr.CopyToContainer(ctx, keyringEntry(daemon, key), staged, 0o600); err != nil {
		return fmt.Errorf("write %s keyring %s: %w", daemon, path, classifyDispatched(ctx, err))
	}
	code, err := l.daemonExec(ctx, ctr, daemon, "mv", "-f", staged, path)
	if err != nil {
		return fmt.Errorf("write %s keyring %s: %w", daemon, path, err)
	}
	if code != 0 {
		return fmt.Errorf("write %s keyring %s: %w", daemon, path, nativeFailure("mv", code, nil, nil))
	}
	return nil
}

// daemonExec runs argv in ctr through Docker and returns its exit code once it
// ended. When the end cannot be confirmed, the exec goes into the fence of
// daemon and the error says so.
func (l authLedger) daemonExec(ctx context.Context, ctr testcontainers.Container, daemon string, argv ...string) (int, error) {
	code, unended, err := l.daemonExecs.run(ctx, ctr, argv...)
	if unended != "" {
		fence := l.authRecords.fenceFor(daemon)
		fence.running = append(fence.running, unstoppedCommand{ctr: ctr, execID: unended})
	}
	return code, err
}
