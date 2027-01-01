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

// radosObjectReceiptScript is the native oracle of the RADOS object
// operations that python-rados and the rados CLI of the official image
// reach. A writer client changes objects; a second, independent client (or a
// rados CLI process) reads every result back. It asserts what it can itself,
// prints one JSON receipt and shuts both clients down.
//
// Phases, each given the pool and namespace:
//   - xattr: binary values listed by getxattrs; rmxattr alone and inside a
//     compound write; the errno of a missing name and of a missing object.
//   - omap: keys-only and value pages with max_return and start_after until a
//     page comes back empty, a prefix filter, values by keys, a binary
//     header, single-key and key-range removal, clear, and the OSD's own
//     per-request cap (osd_max_omap_entries_per_request) over a request that
//     asks for more.
//   - rollback: an object rolled back to a self-managed snapshot regains the
//     snapshot's bytes, xattrs and omap at a new version; a later write
//     changes HEAD only; an object born after the snapshot is deleted.
//   - hints: allocation hints set by the rados CLI, read back from the object
//     info when the image can decode it; fadvise flags on a write, a read and
//     the CLI's copy-from.
//   - stats POOLSIZE: pool statistics and cluster statfs against objects of
//     known sizes, after the writes and after removing some of them.
var radosObjectReceiptScript = radosObjectReceiptPrelude + radosHeaderWriterScript + radosObjectReceiptBody

//go:embed scripts/rados_object_receipt_prelude.py
var radosObjectReceiptPrelude string

//go:embed scripts/rados_object_receipt.py
var radosObjectReceiptBody string

// radosObjectReceiptPhase runs one phase of radosObjectReceiptScript and
// decodes its receipt into out.
func radosObjectReceiptPhase(t *testing.T, ctx context.Context, cluster *ceph.Container, client testcontainers.Container, out any, phase string, args ...string) json.RawMessage {
	t.Helper()
	result, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
		Argv: append([]string{"python3", "-c", radosObjectReceiptScript, phase}, args...), Timeout: 5 * time.Minute,
		MaxStdout: 1 << 20, MaxStderr: 1 << 20, Label: "rados object " + phase,
	})
	if err != nil {
		t.Fatalf("%s phase: %v", phase, err)
	}
	if !result.Complete() || result.ExitCode != 0 || json.Unmarshal(result.Stdout, out) != nil {
		t.Fatalf("%s phase: exit %d, complete %t\nstdout: %s\nstderr: %s", phase, result.ExitCode, result.Complete(), result.Stdout, result.Stderr)
	}
	return result.Stdout
}
