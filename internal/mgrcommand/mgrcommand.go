// Package mgrcommand tells the service packages which commands the active
// MGR of a cluster offers, so that a feature whose MGR command is missing is
// refused before any change instead of being decided by the release number.
package mgrcommand

import (
	"context"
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

// cache holds a cluster's MGR command list once a read succeeded. mu
// serializes the first read, so concurrent callers read it once.
type cache struct {
	mu       sync.Mutex
	commands clusterutil.Commands
	hidden   map[string]int
}

// Listed reports whether the active MGR of cluster lists the command whose
// literal words are words. The fixture runs one release on every daemon, so
// the command list is read once per cluster and reused; a failed read is not
// kept, and the next call reads again.
func Listed(ctx context.Context, cluster *ceph.Container, words ...string) (bool, error) {
	state := servicehook.Extension(cluster, extensionKind, func() any { return &cache{} }).(*cache)
	if err := clusterutil.LockMutex(ctx, &state.mu); err != nil {
		return false, err
	}
	defer state.mu.Unlock()
	if state.commands == nil {
		commands, err := read(ctx, cluster)
		if err != nil {
			return false, err
		}
		state.commands = commands
	}
	return state.hidden[strings.Join(words, " ")] == 0 && state.commands.Listed(words...), nil
}

// ListedNow is Listed with a new read of the command list, for a cluster whose
// active MGR can run another release than at an earlier call.
func ListedNow(ctx context.Context, cluster *ceph.Container, words ...string) (bool, error) {
	commands, err := read(ctx, cluster)
	return err == nil && commands.Listed(words...), err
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
