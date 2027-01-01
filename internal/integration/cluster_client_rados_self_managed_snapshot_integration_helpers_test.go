package integration_test

import (
	"context"
	_ "embed"
	"encoding/json"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
)

// radosSelfManagedSnapshotScript is the native oracle of self-managed
// snapshot write contexts. A writer client mutates objects under explicit
// snapshot write contexts; a second, independent client reads every snapshot
// and HEAD and reports the version that each of its own reads returned, with
// the size and modification time at each. It prints one JSON receipt and
// shuts both clients down.
//
// Phases, each given the pool and namespace:
//   - write: create snapshots s1 and s2 around nonaligned writes, an append,
//     a shrinking and a zero-extending truncate, and read HEAD after each of
//     them. A failure removes what the phase created.
//   - verify RECEIPT: read the snapshots and HEAD of a write receipt again
//     with fresh clients, for example after an OSD restart.
//   - contexts RECEIPT: verify, then the contexts that name an older
//     sequence (with and without ORDERSNAP), a removed snapshot or an id that
//     the MONs never allocated, the removal of s1 until its clone is trimmed,
//     and a HEAD delete that keeps s2 readable. It removes every snapshot
//     that it and the write phase created, even when it fails.
//
//go:embed scripts/rados_self_managed_snapshot.py
var radosSelfManagedSnapshotScript string

// selfManagedSnapshotPhase runs one phase of radosSelfManagedSnapshotScript
// and returns its receipt.
func selfManagedSnapshotPhase(t *testing.T, ctx context.Context, cluster *ceph.Container, client testcontainers.Container, pool, namespace, phase string, receipt json.RawMessage) json.RawMessage {
	t.Helper()
	argv := []string{"python3", "-c", radosSelfManagedSnapshotScript, phase, pool, namespace}
	if receipt != nil {
		argv = append(argv, string(receipt))
	}
	result, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
		Argv: argv, Timeout: 2 * time.Minute, MaxStdout: 1 << 20, MaxStderr: 1 << 20,
		Label: "self-managed snapshot " + phase,
	})
	if err != nil {
		t.Fatalf("%s phase: %v", phase, err)
	}
	if !result.Complete() || result.ExitCode != 0 || !json.Valid(result.Stdout) {
		t.Fatalf("%s phase: exit %d, complete %t\nstdout: %s\nstderr: %s", phase, result.ExitCode, result.Complete(), result.Stdout, result.Stderr)
	}
	t.Logf("%s receipt: %s", phase, result.Stdout)
	return result.Stdout
}
