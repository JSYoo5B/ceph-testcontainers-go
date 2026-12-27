package ceph

import (
	"context"
	"errors"
	"fmt"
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

// removedClientDrain is how long settling gives a running MON to handle what
// it already received from a client whose container was removed together with
// the client's nonce. Tests shorten it.
var removedClientDrain = 5 * time.Second

// monitorSettling runs the settling protocol through the rotation commands.
func (l authLedger) monitorSettling() monitorSettling {
	return monitorSettling{command: l.conn.rotationCommand, commandResult: l.conn.rotationResult, commandIn: rotationCommandIn}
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
	status, report, err := decodeMonitorQuorumSample(ctx, out)
	if err != nil {
		return monitorView{}, fmt.Errorf("read the MON quorum: %w", err)
	}
	if len(status.MonMap.Mons) == 0 {
		return monitorView{}, errors.New("read the MON quorum: the monmap has no member")
	}
	addrs := make(map[string][]EntityAddress, len(report.sample.monmap))
	for _, member := range report.sample.monmap {
		addrs[member.Name] = member.Addrs
	}
	result := monitorView{election: report.sample.electionEpoch, epoch: report.sample.monMapEpoch}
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
// The nonce of a client whose container was removed is lost, so its sessions
// cannot be told from others. Its process ended with the container, so it
// sends no further command. Once every MON has answered, and so runs, settle
// waits removedClientDrain for the rest of its data to arrive and be handled,
// before the same barriers.
func (m monitorSettling) settle(ctx context.Context, clients []containerFile) error {
	nonces, lost, err := m.clientNonces(ctx, clients)
	if err != nil || (len(nonces) == 0 && !lost) {
		// A client that stored no nonce has not sent its command.
		return err
	}
	before, err := m.view(ctx)
	if err != nil {
		return fmt.Errorf("settle the MONs: %w", err)
	}
	for _, mon := range before.mons {
		if err := m.waitSessionsClosed(ctx, mon, nonces); err != nil {
			return fmt.Errorf("settle the MONs: %w", err)
		}
	}
	if lost {
		select {
		case <-ctx.Done():
			return fmt.Errorf("settle the MONs for a client of a removed container: %w", ctx.Err())
		case <-time.After(removedClientDrain):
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

// clientNonces reads the nonce files that monitorMutationScript writes; a
// missing file means that its client never connected. lost reports a file that
// went with its container, which says nothing about its client.
func (m monitorSettling) clientNonces(ctx context.Context, clients []containerFile) (nonces map[uint64]bool, lost bool, err error) {
	nonces = map[uint64]bool{}
	for _, file := range clients {
		out, err := m.commandIn(ctx, file.ctr, "sh", "-c", `test ! -e "$1" || cat "$1"`, "sh", file.path)
		if err != nil {
			removed, stateErr := containerRemoved(ctx, file.ctr)
			if removed {
				lost = true
				continue
			}
			return nil, false, fmt.Errorf("read the nonce of a MON client: %w", errors.Join(err, stateErr))
		}
		if text := strings.TrimSpace(string(out)); text != "" {
			nonce, err := strconv.ParseUint(text, 10, 64)
			if err != nil {
				return nil, false, fmt.Errorf("read the nonce of a MON client: %q", text)
			}
			nonces[nonce] = true
		}
	}
	return nonces, lost, nil
}

// waitSessionsClosed returns once mon lists no session of a client
// with one of nonces.
func (m monitorSettling) waitSessionsClosed(ctx context.Context, mon monitorRoute, nonces map[uint64]bool) error {
	for {
		out, err := m.command(ctx, "ceph", "--connect-timeout", "5", "tell", "mon."+mon.name, "sessions", "--format", "json")
		var sessions []uint64
		if err == nil {
			if sessions, err = monsession.Nonces(out); err == nil {
				open := false
				for _, nonce := range sessions {
					open = open || nonces[nonce]
				}
				if !open {
					return nil
				}
				err = errors.New("a stopped client still has a session")
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("wait for mon.%s to close the sessions of stopped clients: %w", mon.name, errors.Join(ctx.Err(), err))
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
