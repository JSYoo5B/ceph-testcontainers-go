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

// radosErasureCodedScript is the native oracle of writes to erasure-coded
// pools. A writer client mutates; an independent reader client decides every
// outcome by reading bytes and the versions of its own reads. It prints one
// JSON receipt, and both clients shut down before it exits.
//
// Phases, each given the pool:
//   - opcodes OVERWRITES: each write operation on an object of unaligned
//     size, with the errno that the OSD returned and the reader's view right
//     after it. Without overwrites, also appends and writes at the end of
//     the object, aligned and not. A self-managed snapshot preserves the
//     object before a write.
//   - shard-write: an object and a self-managed snapshot of it.
//   - shard-degraded RECEIPT: read both while a shard is missing, then write
//     under the snapshot's context.
//   - shard-verify RECEIPT: read both again, then remove the snapshot.
var radosErasureCodedScript = radosWriteOpScript + radosErasureCodedScriptBody

//go:embed scripts/rados_erasure_coded.py
var radosErasureCodedScriptBody string

// erasureCodedPhase runs one phase of radosErasureCodedScript and returns its
// receipt.
func erasureCodedPhase(t *testing.T, ctx context.Context, cluster *ceph.Container, client testcontainers.Container, args ...string) json.RawMessage {
	t.Helper()
	result, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
		Argv: append([]string{"python3", "-c", radosErasureCodedScript}, args...), Timeout: 2 * time.Minute,
		MaxStdout: 1 << 20, MaxStderr: 1 << 20, Label: "erasure-coded " + args[0],
	})
	if err != nil {
		t.Fatalf("%s phase: %v", args[0], err)
	}
	if !result.Complete() || result.ExitCode != 0 || !json.Valid(result.Stdout) {
		t.Fatalf("%s phase: exit %d, complete %t\nstdout: %s\nstderr: %s", args[0], result.ExitCode, result.Complete(), result.Stdout, result.Stderr)
	}
	t.Logf("%s %s receipt: %s", args[0], args[1], result.Stdout)
	return result.Stdout
}
