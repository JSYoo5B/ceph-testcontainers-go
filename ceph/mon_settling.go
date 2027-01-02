package ceph

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/monsession"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
)

// monitorSettling is the MON side of settling an auth change: settle proves
// that no command that stopped MON clients sent can apply any more. It runs
// every native command through command and commandResult, which select the
// control container, and reads the files of the clients through commandIn,
// which runs in the container of the file. It holds no state and no lock of its
// own, so it adds nothing to its caller's lock contract: an auth change settles
// with Container.mu held.
type monitorSettling struct {
	command       func(ctx context.Context, argv ...string) ([]byte, error)
	commandResult func(ctx context.Context, stdoutLimit, stderrLimit int, argv ...string) (supervised.Result, error)
	commandIn     func(ctx context.Context, ctr testcontainers.Container, argv ...string) ([]byte, error)
}

// mutationEntity is the identity of monitorMutationScript's client, the
// default of librados.
const mutationEntity = "client.admin"

// monitorSettling runs the settling protocol through supervised commands
// with the ledger's label.
func (l authLedger) monitorSettling() monitorSettling {
	return monitorSettling{
		command: func(ctx context.Context, argv ...string) ([]byte, error) {
			return l.conn.supervisedCommand(ctx, l.label, argv...)
		},
		commandResult: func(ctx context.Context, stdoutLimit, stderrLimit int, argv ...string) (supervised.Result, error) {
			return l.conn.supervisedResult(ctx, l.label, stdoutLimit, stderrLimit, argv...)
		},
		commandIn: func(ctx context.Context, ctr testcontainers.Container, argv ...string) ([]byte, error) {
			return supervisedCommandIn(ctx, ctr, l.label, argv...)
		},
	}
}

// monitorView is the quorum and monmap that settling relies on.
type monitorView struct {
	election, epoch uint64
	mons            []monitorRoute
}

// monitorRoute is one MON: the address vector that the mon_host_override
// option takes, and the forms in which a MON client logs its addresses.
type monitorRoute struct {
	name, override string
	logged         []string
}

func (m monitorSettling) view(ctx context.Context) (monitorView, error) {
	out, err := m.command(ctx, "ceph", "--connect-timeout", "5", "quorum_status", "--format", "json")
	if err != nil {
		return monitorView{}, fmt.Errorf("read the MON quorum: %w", err)
	}
	report, err := decodeMonitorQuorumReport(ctx, out)
	if err != nil {
		return monitorView{}, fmt.Errorf("read the MON quorum: %w", err)
	}
	status := report.sample.status
	if len(status.MonMap.Mons) == 0 {
		return monitorView{}, errors.New("read the MON quorum: the monmap has no member")
	}
	addrs := make(map[string][]EntityAddress, len(report.sample.monmap))
	for _, member := range report.sample.monmap {
		addrs[member.Name] = member.Addrs
	}
	result := monitorView{election: status.ElectionEpoch, epoch: status.MonMapEpoch}
	for _, member := range status.MonMap.Mons {
		single := status
		single.QuorumNames = []string{member.Name}
		single.MonMap.Mons = append(single.MonMap.Mons[:0:0], member)
		override, err := monitorBootstrapAddresses(single)
		if err != nil {
			return monitorView{}, fmt.Errorf("read the MON quorum: %w", err)
		}
		route := monitorRoute{name: member.Name, override: override}
		for _, addr := range addrs[member.Name] {
			route.logged = append(route.logged, addr.Type+":"+addr.Addr+"/"+strconv.FormatUint(uint64(addr.Nonce), 10))
		}
		result.mons = append(result.mons, route)
	}
	return result, nil
}

// settle returns once no command that the clients whose nonce files
// are listed sent to a MON can apply any more. The caller has made sure that
// those clients stopped. First every MON must have closed their sessions: TCP
// delivers a connection's data before its end, and a MON drops a command whose
// connection has closed before it handles it (PaxosService::dispatch), so
// each command has then been handled or dropped. A MON forwards the commands
// it handles to the leader in order, and the leader commits auth changes in
// order, so a harmless auth change committed through every MON, each reached
// alone, comes after every handled command. The quorum must stay the same
// meanwhile, because an election can send a forwarded command on through
// another MON.
//
// The nonce of a client whose container was removed before anyone read it is
// lost. Its process ended with the container, so it opens no further session,
// and every session of its identity that a MON lists after the removal may be
// its own. Those sessions are kept in clients and must all close.
func (m monitorSettling) settle(ctx context.Context, clients []mutationClient) error {
	if err := m.readNonces(ctx, clients); err != nil {
		return err
	}
	if !slices.ContainsFunc(clients, func(client mutationClient) bool { return client.lost || len(client.nonces) > 0 }) {
		// A client that stored no nonce has not sent its command.
		return nil
	}
	before, err := m.view(ctx)
	if err != nil {
		return fmt.Errorf("settle the MONs: %w", err)
	}
	if err := m.findLostSessions(ctx, before.mons, clients); err != nil {
		return fmt.Errorf("settle the MONs: %w", err)
	}
	nonces := map[uint64]bool{}
	for _, client := range clients {
		maps.Copy(nonces, client.nonces)
	}
	for _, mon := range before.mons {
		if err := m.waitSessionsClosed(ctx, mon, nonces); err != nil {
			return fmt.Errorf("settle the MONs: %w", err)
		}
	}
	for _, mon := range before.mons {
		if err := m.barrier(ctx, mon, before.mons); err != nil {
			return fmt.Errorf("settle the MONs through mon.%s: %w", mon.name, err)
		}
	}
	after, err := m.view(ctx)
	if err != nil {
		return fmt.Errorf("settle the MONs: %w", err)
	}
	if after.election != before.election || after.epoch != before.epoch {
		return errors.New("settle the MONs: the quorum changed while settling")
	}
	return nil
}

// readNonces reads the nonce files that monitorMutationScript writes into
// clients, which have stopped; a missing file means that its client never
// connected. A nonce that was read once stays known, whatever happens to its
// container. A file that went with its container marks its client as lost.
func (m monitorSettling) readNonces(ctx context.Context, clients []mutationClient) error {
	var failure error
	for i := range clients {
		client := &clients[i]
		if client.nonces != nil || client.lost {
			continue
		}
		nonces, err := m.readNonce(ctx, client.containerFile)
		if err == nil {
			client.nonces = nonces
			continue
		}
		removed, stateErr := containerRemoved(ctx, client.ctr)
		if client.lost = removed; !removed {
			failure = errors.Join(failure, fmt.Errorf("read the nonce of a MON client: %w", errors.Join(err, stateErr)))
		}
	}
	return failure
}

// keepNonces reads the nonces that clients, which may still run, have stored so
// far, so that they outlive their containers. A client without a nonce may
// still connect, so it stays unknown, as does one whose file cannot be read.
func (m monitorSettling) keepNonces(ctx context.Context, clients []mutationClient) {
	for i := range clients {
		if clients[i].nonces != nil {
			continue
		}
		if nonces, err := m.readNonce(ctx, clients[i].containerFile); err == nil && len(nonces) > 0 {
			clients[i].nonces = nonces
		}
	}
}

// readNonce returns the nonce in file, or an empty set when file is missing.
func (m monitorSettling) readNonce(ctx context.Context, file containerFile) (map[uint64]bool, error) {
	out, err := m.commandIn(ctx, file.ctr, "sh", "-c", `test ! -e "$1" || cat "$1"`, "sh", file.path)
	if err != nil {
		return nil, err
	}
	nonces := map[uint64]bool{}
	if text := strings.TrimSpace(string(out)); text != "" {
		nonce, err := strconv.ParseUint(text, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid nonce %q", text)
		}
		nonces[nonce] = true
	}
	return nonces, nil
}

// findLostSessions gives each lost client without nonces those of every open
// session of the mutation identity. All MONs must answer, or none are kept.
func (m monitorSettling) findLostSessions(ctx context.Context, mons []monitorRoute, clients []mutationClient) error {
	unknown := func(client mutationClient) bool { return client.lost && client.nonces == nil }
	if !slices.ContainsFunc(clients, unknown) {
		return nil
	}
	open := map[uint64]bool{}
	for _, mon := range mons {
		out, err := m.sessions(ctx, mon)
		if err != nil {
			return fmt.Errorf("list the sessions of mon.%s for a client of a removed container: %w", mon.name, err)
		}
		nonces, err := monsession.EntityNonces(out, mutationEntity)
		if err != nil {
			return fmt.Errorf("list the sessions of mon.%s for a client of a removed container: %w", mon.name, err)
		}
		for _, nonce := range nonces {
			open[nonce] = true
		}
	}
	for i := range clients {
		if unknown(clients[i]) {
			clients[i].nonces = open
		}
	}
	return nil
}

// sessions lists the sessions of mon.
func (m monitorSettling) sessions(ctx context.Context, mon monitorRoute) ([]byte, error) {
	return m.command(ctx, "ceph", "--connect-timeout", "5", "tell", "mon."+mon.name, "sessions", "--format", "json")
}

// waitSessionsClosed returns once mon lists no session of a client
// with one of nonces. When ctx ends the wait, the error names the open session
// that the last complete listing showed and the failure of a later listing. A
// listing that the approaching end of ctx cut short, or that its supervisor
// stopped shortly before, therefore does not hide what the wait was for.
func (m monitorSettling) waitSessionsClosed(ctx context.Context, mon monitorRoute, nonces map[uint64]bool) error {
	// open is set once a complete listing showed a session, and failed is the
	// failure of the last listing after it. refused is the failure before
	// failed when only a time limit ended the listings since.
	var open, refused, failed error
	for {
		out, err := m.sessions(ctx, mon)
		var sessions []uint64
		if err == nil {
			sessions, err = monsession.Nonces(out)
		}
		switch {
		case err == nil:
			if !slices.ContainsFunc(sessions, func(nonce uint64) bool { return nonces[nonce] }) {
				return nil
			}
			open, refused, failed = errors.New("a stopped client still has a session"), nil, nil
		case waitEnded(ctx) || errors.Is(err, context.DeadlineExceeded):
			if refused == nil || !errors.Is(failed, context.DeadlineExceeded) {
				refused = failed
			}
			failed = err
		default:
			refused, failed = nil, err
		}
		select {
		case <-ctx.Done():
			if refused != nil {
				// Only the text of the earlier failure is kept: it can be a
				// timeout of its own, which must not make a canceled wait
				// match context.DeadlineExceeded.
				failed = fmt.Errorf("%v; then %w", refused, failed)
			}
			if open != nil && failed != nil {
				failed = fmt.Errorf("a later session listing failed: %w", failed)
			}
			return fmt.Errorf("wait for mon.%s to close the sessions of stopped clients: %w", mon.name, errors.Join(ctx.Err(), open, failed))
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// barrier adds and removes an identity without capabilities through
// mon. mon_host_override makes the CLI contact only mon, and its MON client
// log shows that it never reached another MON.
func (m monitorSettling) barrier(ctx context.Context, mon monitorRoute, mons []monitorRoute) error {
	entity := "client.tc-key-rotation-" + uuid.NewString()
	result, err := m.commandResult(ctx, 64<<10, 1<<20, "ceph", "--mon_host_override", mon.override, "--connect-timeout", "5",
		"--debug_monc", "10/10", "--log_to_stderr", "true", "--err_to_stderr", "true", "auth", "add", entity)
	if err != nil {
		return err
	}
	if result.ExitCode != 0 {
		return fmt.Errorf("auth add: %w", nativeFailure("ceph", result.ExitCode, nil, nil))
	}
	if _, err := m.command(ctx, "ceph", "--connect-timeout", "5", "auth", "rm", entity); err != nil {
		return fmt.Errorf("remove MON barrier identity %s: %w", entity, err)
	}
	picked := 0
	for _, line := range strings.Split(string(result.Stderr), "\n") {
		if !strings.Contains(line, "picked mon.") {
			continue
		}
		picked++
		for _, other := range mons {
			reached := false
			for _, addr := range other.logged {
				reached = reached || strings.Contains(line, addr)
			}
			if reached != (other.name == mon.name) {
				return fmt.Errorf("the CLI did not reach mon.%s alone: %s", mon.name, strings.TrimSpace(line))
			}
		}
	}
	if picked == 0 {
		return errors.New("the CLI logged no MON it contacted")
	}
	return nil
}
