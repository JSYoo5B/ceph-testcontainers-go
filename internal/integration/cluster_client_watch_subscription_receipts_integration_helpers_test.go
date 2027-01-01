package integration_test

import (
	"context"
	_ "embed"
	"encoding/json"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
)

// watchSubscriptionScript is the native oracle of watch/notify and of a
// client's MON subscriptions, built from python-rados and the rados and ceph
// CLIs of the official image. Each phase asserts what it can itself, prints
// one JSON receipt and shuts every client down.
//
// Phases, each given the pool:
//   - watch: two acknowledging watchers (one with a payload naming the notify
//     id, one with an empty payload) and a notifier, each its own client.
//     Notify acks, cookies, notifier and notify ids as both sides report
//     them; rados listwatchers lists the same clients and cookies. A third,
//     silent watcher never acknowledges: python-rados reports only ETIMEDOUT,
//     and a rados notify process lists the two acks and the silent watcher's
//     timeout. Blocklisting one watcher fires its error callback with its own
//     cookie and drops its watch; removing the object fires the error
//     callback of the remaining watchers.
//   - subscriptions: one client with an admin socket and a messenger log
//     holds a watch (so its Objecter keeps asking for the next OSD map) and
//     subscribes to the cluster log. Its sent mon_subscribe messages and the
//     maps, config and log entries the MON delivers are read from its log;
//     an OSD map epoch bump reaches it, as its Objecter counters and the MON's
//     own session dump both report; a client config change and a cluster log
//     entry arrive while it runs. Then ceph mon set_location bumps the
//     MonMap epoch, and its MonClient decodes that epoch with the new
//     location; one ceph mgr fail replaces the active MGR, and its MgrClient
//     takes the first MgrMap after the command and the one with the
//     replacement and opens a session with it. Both arrive as map messages
//     from the MON that holds its session. The phase needs a standby MGR: the
//     MON promotes it together with the failure, while an only MGR can
//     register again under its failed GID before Quincy 17.2.7.
//
// Capabilities are detected, not inferred from the release: the
// python-rados calls, the rados CLI commands and the MON commands must exist
// (the CLI's usage text and the MONs' command list are read, read-only
// checks), or the phase fails before it changes anything. Nothing is retried
// after a failed command.
//
//go:embed scripts/watch_subscription.py
var watchSubscriptionBody string

// mgrReplacementScript tells an MGR replacement from a later MgrMap epoch.
//
//go:embed scripts/mgr_replacement.py
var mgrReplacementScript string

var watchSubscriptionScript = mgrReplacementScript + watchSubscriptionBody

// watchSubscriptionPhase runs one phase of watchSubscriptionScript and
// decodes its receipt into out.
func watchSubscriptionPhase(t *testing.T, ctx context.Context, cluster *ceph.Container, client testcontainers.Container, out any, phase, pool string) json.RawMessage {
	t.Helper()
	result, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
		Argv: []string{"python3", "-c", watchSubscriptionScript, phase, pool}, Timeout: 8 * time.Minute,
		MaxStdout: 1 << 20, MaxStderr: 1 << 20, Label: "watch subscription " + phase,
	})
	if err != nil {
		t.Fatalf("%s phase: %v", phase, err)
	}
	if !result.Complete() || result.ExitCode != 0 || json.Unmarshal(result.Stdout, out) != nil {
		t.Fatalf("%s phase: exit %d, complete %t\nstdout: %s\nstderr: %s", phase, result.ExitCode, result.Complete(), result.Stdout, result.Stderr)
	}
	return result.Stdout
}
