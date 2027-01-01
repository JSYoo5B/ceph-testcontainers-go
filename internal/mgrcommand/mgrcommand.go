// Package mgrcommand tells the service packages which commands the active
// MGR of a cluster offers, so that a feature whose MGR command is missing is
// refused before any change instead of being decided by the release number.
package mgrcommand

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// DescriptionsCommand is the MGR command that Script sends: its reply lists
// the commands of the MGR and of all its modules, enabled or not. The ceph
// CLI cannot send it, and "ceph tell mgr" answers only the daemon's own
// commands, so Script sends it through librados.
const DescriptionsCommand = "get_command_descriptions"

// Script sends the MGR command whose prefix is argv[1] through librados and
// writes its reply to standard output; a failure exits 1. It shuts its client
// down before exiting.
const Script = `import json,rados,sys
c=rados.Rados(conffile='/etc/ceph/ceph.conf')
try:
 c.connect(timeout=10)
 ret,out,err=c.mgr_command(json.dumps({"prefix":sys.argv[1]}),b'')
finally:
 c.shutdown()
sys.stdout.buffer.write(out)
sys.stderr.write(err)
sys.exit(0 if ret==0 else 1)
`

// extensionKind is the per-cluster state that caches the command list.
const extensionKind = "mgrcommand"

// cache holds the command list of one active MGR once a read succeeded. mu
// serializes the first read, so concurrent callers read it once.
type cache struct {
	mu       sync.Mutex
	active   activeMGR
	commands clusterutil.Commands
	hidden   map[string]int
}

// activeMGR identifies the active MGR of one MGR map. The global ID changes
// with every start of the daemon.
type activeMGR struct {
	GID       uint64 `json:"active_gid"`
	Name      string `json:"active_name"`
	Available bool   `json:"available"`
}

// Listed reports whether the active MGR of cluster lists the command whose
// literal words are words. Each call reads the MGR map, because the active MGR
// can run another release than an earlier one. The command list is read once
// for each active MGR and reused. A failed read, or one without an available
// MGR, is not kept, and the next call reads again.
func Listed(ctx context.Context, cluster *ceph.Container, words ...string) (bool, error) {
	state := servicehook.Extension(cluster, extensionKind, func() any { return &cache{} }).(*cache)
	if err := clusterutil.LockMutex(ctx, &state.mu); err != nil {
		return false, err
	}
	defer state.mu.Unlock()
	active, err := readActive(ctx, cluster)
	if err != nil {
		return false, err
	}
	// The map is read before the list, so a failover in between keeps the new
	// list under the old MGR and the next call reads again.
	if state.commands == nil || !active.Available || active != state.active {
		commands, err := read(ctx, cluster)
		if err != nil {
			return false, err
		}
		state.active, state.commands = active, commands
	}
	return state.hidden[strings.Join(words, " ")] == 0 && state.commands.Listed(words...), nil
}

func readActive(ctx context.Context, cluster *ceph.Container) (activeMGR, error) {
	data, err := cluster.Ceph(ctx, "mgr", "dump", "--format", "json")
	if err != nil {
		return activeMGR{}, fmt.Errorf("read the active MGR: %w", err)
	}
	var active activeMGR
	if err := json.Unmarshal(data, &active); err != nil {
		return activeMGR{}, fmt.Errorf("decode the active MGR: %w", err)
	}
	if active.Available && (active.GID == 0 || active.Name == "") {
		return activeMGR{}, errors.New("decode the active MGR: an available MGR has no name or global ID")
	}
	return active, nil
}

// ActiveRelease returns the release that the active MGR of cluster reports
// itself, such as "20.2.4".
func ActiveRelease(ctx context.Context, cluster *ceph.Container) (string, error) {
	data, err := cluster.Ceph(ctx, "tell", "mgr", "version")
	if err != nil {
		return "", fmt.Errorf("read the release of the active MGR: %w", err)
	}
	release, err := clusterutil.ParseDaemonVersion(data)
	if err != nil {
		return "", fmt.Errorf("read the release of the active MGR: %w", err)
	}
	return release, nil
}

// Unsupported is the ceph.ErrUnsupported refusal of op by an active MGR that
// does not list command. It names the release of that MGR when it can be read.
func Unsupported(ctx context.Context, cluster *ceph.Container, op, command string) error {
	release, _ := ActiveRelease(ctx, cluster)
	return &ceph.OperationError{Kind: ceph.ErrUnsupported, Op: op, Target: "active MGR", Version: release,
		Capability: command, Err: errors.New("active MGR does not list " + command)}
}

func read(ctx context.Context, cluster *ceph.Container) (clusterutil.Commands, error) {
	control, err := cluster.ControlContainer(ctx)
	if err != nil {
		return nil, fmt.Errorf("read the MGR commands: %w", err)
	}
	data, err := servicehook.Command(ctx, control, "python3", "-c", Script, DescriptionsCommand)
	if err != nil {
		return nil, fmt.Errorf("read the MGR commands: %w", err)
	}
	return clusterutil.ParseCommands(data)
}

// Hide makes Listed report one command as absent on cluster until restored.
//
//testdouble:test-mutator
func Hide(cluster *ceph.Container, words ...string) func() {
	state := servicehook.Extension(cluster, extensionKind, func() any { return &cache{} }).(*cache)
	key := strings.Join(words, " ")
	state.mu.Lock()
	if state.hidden == nil {
		state.hidden = make(map[string]int)
	}
	state.hidden[key]++
	state.mu.Unlock()
	return sync.OnceFunc(func() { state.mu.Lock(); defer state.mu.Unlock(); state.hidden[key]-- })
}
