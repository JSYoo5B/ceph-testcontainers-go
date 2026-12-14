# CephFS

`cephfs.Run` starts a cluster with a filesystem and its MDS daemons;
`cephfs.Filesystems(cluster.Container)` returns the filesystems for the test.
The feature packages act on those filesystems: `cephfs/subvolume` prepares the
subvolumes, snapshots, clones and restricted principals the SUT mounts,
`cephfs/quiesce` pauses subvolumes for a consistent checkpoint,
`cephfs/snapschedule` adds snapshot schedules, and `cephfs/session` observes
client sessions and changes their limits. MDS failover, a read-only MDS and
client eviction are condition steps, and `cephfs/expect` evaluates an MDS
observation.

Snippets run inside a test function with `ctx := t.Context()`. Fragments
that do not show their own `Run` use the fixture named in the scenario
(`cluster`, `fs`, `client`).

Set `cephImage` to the [official image for the release under test](../guides/releases-and-images.md#choosing-an-image).
Use a package-level constant when a helper also starts containers.

## Choose a scenario

- [Mounts, quotas and restricted principals](cephfs-access.md)
- [Snapshot clones, consistency and schedules](cephfs-snapshots.md)
- [MDS failover, read-only operation and file size limits](cephfs-mds.md)
- [Eviction, dropped messages and session refusal](cephfs-sessions.md)

## Helpers

The examples share a small helper that runs a command and fails the test on a
non-zero exit, and a helper that attaches a client container:

```go
import (
	"context"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/quiesce"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/session"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/snapschedule"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func mustExec(t *testing.T, ctr testcontainers.Container, args ...string) string {
	t.Helper()
	code, reader, err := ctr.Exec(t.Context(), args, tcexec.Multiplexed())
	if err != nil {
		t.Fatal(err)
	}
	output, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	if code != 0 {
		t.Fatalf("%v exited %d: %s", args, code, output)
	}
	return strings.TrimSpace(string(output))
}

func startClient(t *testing.T, cluster *cephfs.Container) testcontainers.Container {
	t.Helper()
	client, err := testcontainers.Run(t.Context(), cephImage,
		cluster.WithClient(), ceph.WithIdleEntrypoint())
	testcontainers.CleanupContainer(t, client)
	if err != nil {
		t.Fatal(err)
	}
	return client
}
```
