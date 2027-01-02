# RBD

`rbd.Run` starts a cluster whose RBD pools are created and initialized at
startup (`rbd.WithPools` selects them), `rbd.CreateNamespace` adds namespaces,
and Cephx identities from `CreateClient` give the SUT exactly the capabilities
it needs. Observation helpers such as `rbd.ImageClients` report watchers and
lock owners for the verification step, and the optional
[`rbd/expect`](../guides/rbd-expect.md)
package evaluates such an observation against a stated expectation.

Snippets run inside a test function whose `ctx` has a deadline. A state that never
arrives then fails the test, and its cleanup still runs. The test binary needs a
longer [`-timeout`](README.md#give-the-test-binary-enough-time) for that:

```go
// Run with go test -timeout=30m. The default, 10 minutes for the whole package,
// ends the process first, without the error of the wait and without cleanup.
ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
defer cancel()
```

Fragments that do not show their own `Run` use the fixture named in the scenario
(`cluster`, `source`, `destination`).

`rbd.Run` returns an `*rbd.Container`, which embeds `*ceph.Container`: call
cluster methods such as `CreateClient` or `WithClient` on it directly, and pass
its `Container` field to functions that take a `*ceph.Container`, such as
`rbd.CreateNamespace`, `rbd.ImageClients`, `ceph.Observe` and the `fault` and
`override` primitives.

Set `cephImage` to the [official image for the release under test](../guides/releases-and-images.md#choosing-an-image).
Use a package-level constant when a helper also starts containers.

## Helpers

The examples share these helpers. `run` executes a command in any container and
returns its exit code and combined output. `poll` repeats a check every two
seconds until it holds or the context ends, and then names the condition it
waited for. `restoreOnCleanup` registers the undo step of a condition for the end
of the test. [RBD Mirror](rbd-mirror.md) uses `poll` too; see also the guide to
[`rbd/mirror`](../guides/rbd-mirror.md).

```go
import (
	"bytes"
	"context"
	"io"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/expect"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func run(ctx context.Context, ctr testcontainers.Container, cmd ...string) (int, string, error) {
	code, reader, err := ctr.Exec(ctx, cmd, tcexec.Multiplexed())
	if err != nil {
		return 0, "", err
	}
	out, err := io.ReadAll(reader)
	return code, string(out), err
}

func poll(t *testing.T, ctx context.Context, what string, done func() bool) {
	t.Helper()
	for !done() {
		select {
		case <-ctx.Done():
			t.Fatalf("%s: %v", what, ctx.Err())
		case <-time.After(2 * time.Second):
		}
	}
}

// restoreOnCleanup calls restore when the test ends. The test's own context has
// ended by then, so the call gets a fresh one with its own limit.
func restoreOnCleanup(t *testing.T, what string, restore func(context.Context) error) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if err := restore(ctx); err != nil {
			t.Errorf("restore %s: %v", what, err)
		}
	})
}
```

The examples write test data with `rbd bench --io-type write`, which goes
through librbd like any application writer. Use your own client in a real test.

`rbd.Run` returns once the pools exist and their RBD metadata is initialized,
while PG peering may still be finishing. Each scenario therefore waits with
`ceph.Observe(cluster.Container)` and `WaitForClean` before the first client
I/O.

## Test a librbd client in a namespace with read-write and read-only identities

Give the application its own namespace and two least-privilege identities: one
that can create and write images in the namespace, and one that can only read.

```go
func TestTenantNamespace(t *testing.T) {
	// Run with go test -timeout=30m. The default, 10 minutes for the whole package,
	// ends the process first, without the error of the wait and without cleanup.
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster, err := rbd.Run(ctx, cephImage,
		rbd.WithPools(ceph.PoolConfig{Name: "volumes"}),
	)
	testcontainers.CleanupContainer(t, cluster)
	if err != nil {
		t.Fatal(err)
	}
	tenant, err := rbd.CreateNamespace(ctx, cluster.Container, "volumes", "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	observer, err := ceph.Observe(cluster.Container)
	if err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}

	scope := " pool=" + tenant.PoolName() + " namespace=" + tenant.Name()
	writer, err := cluster.CreateClient(ctx, "tenant-a-rw", ceph.ClientCaps{
		Mon: "profile rbd",
		MGR: "profile rbd" + scope,
		OSD: "profile rbd" + scope,
	})
	if err != nil {
		t.Fatal(err)
	}
	reader, err := cluster.CreateClient(ctx, "tenant-a-ro", ceph.ClientCaps{
		Mon: "profile rbd",
		MGR: "profile rbd-read-only" + scope,
		OSD: "profile rbd-read-only" + scope,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Each container gets the cluster network, /etc/ceph/ceph.conf and only
	// its identity's keyring at KeyringPath(). Use your application image.
	start := func(id *ceph.ClientConfig) testcontainers.Container {
		ctr, err := testcontainers.Run(ctx, cephImage,
			id.WithIdentity(),
			ceph.WithIdleEntrypoint(),
		)
		testcontainers.CleanupContainer(t, ctr)
		if err != nil {
			t.Fatal(err)
		}
		return ctr
	}
	rw, ro := start(writer), start(reader)

	// An image in the default namespace, created with admin credentials in
	// the cluster's client toolkit (the control container may lack rbd).
	client, err := cluster.ClientContainer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if code, out, err := run(ctx, client,
		"rbd", "create", "--size", "16M", "volumes/shared"); err != nil || code != 0 {
		t.Fatalf("create volumes/shared: %d %s %v", code, out, err)
	}

	rbdAs := func(ctr testcontainers.Container, id *ceph.ClientConfig, args ...string) int {
		cmd := append([]string{"rbd", "--id", id.User(), "--keyring", id.KeyringPath()}, args...)
		code, _, err := run(ctx, ctr, cmd...)
		if err != nil {
			t.Fatal(err)
		}
		return code
	}
	if rbdAs(rw, writer, "create", "--size", "16M", "volumes/tenant-a/disk") != 0 {
		t.Fatal("writer could not create an image in its namespace")
	}
	if rbdAs(ro, reader, "info", "volumes/tenant-a/disk") != 0 {
		t.Fatal("reader could not read image metadata")
	}
	if rbdAs(ro, reader, "create", "--size", "16M", "volumes/tenant-a/other") == 0 {
		t.Fatal("read-only identity created an image")
	}
	if rbdAs(rw, writer, "info", "volumes/shared") == 0 {
		t.Fatal("namespace-scoped identity read an image in the default namespace")
	}
}
```

On Quincy before 17.2.7, `profile rbd-read-only` with a namespace cannot open
any image: librbd lists the pool's RBD metadata, which is in the default
namespace, and the profile does not allow it. The open fails with `EPERM`. Add
that one operation to the reader's OSD capability on these releases:

```go
OSD: "profile rbd-read-only" + scope +
	", allow class rbd metadata_list pool=" + tenant.PoolName() +
	` namespace="" object_prefix rbd_info`,
```

In the application, select the namespace on the I/O context and open images
read-only with the read-only identity. A normal (writable) open registers a
header watch, which needs write permission, so it fails with that identity.
With go-ceph inside the reader container (illustration; go-ceph needs cgo and
the Ceph libraries, so this snippet belongs in a client module):

```go
import (
	"github.com/ceph/go-ceph/rados"
	librbd "github.com/ceph/go-ceph/rbd"
)

conn, _ := rados.NewConnWithUser("tenant-a-ro")
_ = conn.ReadDefaultConfigFile()                                                 // /etc/ceph/ceph.conf written by ClientConfig.WithIdentity
_ = conn.SetConfigOption("keyring", "/etc/ceph/ceph.client.tenant-a-ro.keyring") // reader.KeyringPath()
_ = conn.Connect()
ioctx, _ := conn.OpenIOContext("volumes")
ioctx.SetNamespace("tenant-a")
img, err := librbd.OpenImageReadOnly(ioctx, "disk", librbd.NoSnapshot)
```

A failed write through a read-only open handle (`EROFS`) is a client-side
refusal. To prove the server-side permission, test operations the server must
deny: image creation, a direct RADOS write, or access to another namespace,
which fail with `EPERM`/`EACCES`.

Cephx changes apply to new connections; an existing session can keep tickets
with the old capabilities. Change capabilities with `ClientConfig.UpdateCaps` and
revoke identities with `ClientConfig.Remove`
(see [Cephx key changes](../guides/ceph-operations.md#cephx-key-changes)).

`rbd.ListNamespaces(ctx, cluster.Container, "volumes")` lists the pool's
namespaces. To remove the namespace before the cluster ends, delete its images
(and empty its trash) through the client, then call
`tenant.Remove(ctx)`. Ceph refuses a
nonempty namespace, and the function never purges images. Namespaces have no
generation identity, so do not delete and re-create a namespace that a
descriptor still refers to.

## Prepare the server for librbd client features

The client feature under test decides what the fixture must provide:

| Client feature | Server-side preparation |
| --- | --- |
| Clone, flatten | Format 2 images with `layering`. Clone v1 needs a protected parent snapshot. |
| Trash move, restore, purge | Initialized pool. Use a dedicated namespace so purges do not touch other tests' trash. The Python binding converts trash deferment times with local time, so run its process with `TZ=UTC`. |
| Live migration (prepare, execute, commit, abort) | Replicated initialized pool, `layering` on source and target, source writers closed. |
| Group snapshots | Format 2 images; flush and close writers before the snapshot. It is a checkpoint of those images, not an application transaction. |
| Exclusive lock | `exclusive-lock` feature and two independent RADOS sessions. `rbd.ImageClients` shows the owner, `fault.Pause` and `override.AddBlocklist` freeze and fence it. See the lock handover example. |
| Encryption format/load (LUKS1, LUKS2) | librbd built with libcryptsetup (included in the client role and `all` images). No `journaling` on the image. |
| Passphrase change | librbd has no rekey API. Run the external `cryptsetup luksChangeKey` on the exported LUKS header (the client role and the `all` image ship `cryptsetup`) and write the changed header back. |
| Encrypted clone, flatten | A protected parent snapshot. A clone formatted with its own secret opens only with `encryption_load2` and every formatted ancestor's secret, so flatten it while the chain is loaded; a raw flatten leaves parent data the child secret cannot read. Pass the passphrases to Python `encryption_load2` as `bytes`: the binding frees each converted `str` buffer before the load, so a later secret of the same length can overwrite an earlier one and the load fails with `EPERM` on Squid, Tentacle and Umbrella. |
| Erasure-coded data | Create the EC pool with `ceph.ClusterConfig.WithPools` and `ErasureCode: &ceph.ErasureCodeConfig{..., AllowOverwrites: true}`, keep the image metadata in a replicated `rbd.WithPools` pool, and pass the EC pool as the image's data pool. |
| Parent cache for clones | `rbd.StartImmutableObjectCache` in the client's own container. See the parent cache example. |
| Backup to another cluster | `rbd.ExportBackup` / `ExportIncremental` on one cluster, `RestoreBackup` / `RestoreIncremental` on the other. See the backup example. |

The images, the Python bindings and the native libraries live in Linux
containers; build and run go-ceph applications on Linux. The fixture's
containers run unprivileged with no host block devices, so `rbd-nbd` and
`/dev/mapper` are not available in them. A kernel RBD mapping is the opt-in
[`rbd/krbd`](../guides/rbd-krbd.md).

## Hand over an exclusive lock from an unresponsive client

A client that freezes while it holds an image's exclusive lock keeps its
header watch until `osd_client_watch_timeout` (30 seconds by default) expires.
A second writer blocks until then, breaks the lock and blocklists the old
owner. Fencing the frozen owner with a blocklist entry hands the lock over
without waiting.

The verification states the handover as an `expect.ImageClients` expectation:
the managed lock is held, its holder watches the image, and the former owner's
address no longer does.

```go
// startWriter runs a librbd writer on volumes/disk in its own client
// container. Replace it with your application container, attached with
// cluster.WithClient().
func startWriter(t *testing.T, ctx context.Context, cluster *rbd.Container) testcontainers.Container {
	t.Helper()
	ctr, err := testcontainers.Run(ctx, cephImage,
		cluster.WithClient(),
		ceph.WithIdleEntrypoint(),
	)
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatal(err)
	}
	if code, out, err := run(ctx, ctr, "sh", "-c",
		"rbd bench --io-type write --io-size 4K --io-total 1G --io-pattern rand volumes/disk >/tmp/writer.log 2>&1 &",
	); err != nil || code != 0 {
		t.Fatalf("start writer: %d %s %v", code, out, err)
	}
	return ctr
}

func TestLockHandover(t *testing.T) {
	// Run with go test -timeout=30m. The default, 10 minutes for the whole package,
	// ends the process first, without the error of the wait and without cleanup.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	cluster, err := rbd.Run(ctx, cephImage,
		rbd.WithPools(ceph.PoolConfig{Name: "volumes"}),
	)
	testcontainers.CleanupContainer(t, cluster)
	if err != nil {
		t.Fatal(err)
	}
	observer, err := ceph.Observe(cluster.Container)
	if err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	client, err := cluster.ClientContainer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if code, out, err := run(ctx, client, "rbd", "create", "--size", "16M",
		"--image-feature", "layering,exclusive-lock", "volumes/disk"); err != nil || code != 0 {
		t.Fatalf("create image: %d %s %v", code, out, err)
	}

	// waitOwner polls until the managed lock is held by a client that also
	// watches the image, and the departed addresses no longer watch it.
	waitOwner := func(departed ...string) *rbd.ImageLock {
		want := expect.ImageClients{
			Lock: expect.ExclusiveLockHeld, OwnerWatches: true, Departed: departed,
		}
		var owner *rbd.ImageLock
		var last expect.ImageClientsEvaluation
		poll(t, ctx, "exclusive lock owner", func() bool {
			status, err := rbd.ImageClients(ctx, cluster.Container, "volumes", "", "disk")
			if err != nil {
				t.Fatal(err) // a failed query is never a mismatch
			}
			last, err = want.Evaluate(*status)
			if err != nil {
				t.Fatal(err) // an invalid expectation or a malformed observation
			}
			if !last.Matched {
				t.Log(last) // names the lock, owner-watch or departed mismatch
				return false
			}
			owner = status.ExclusiveOwner()
			return true
		})
		return owner
	}

	first := startWriter(t, ctx, cluster)
	owner := waitOwner()

	pause, err := fault.Pause(ctx, cluster.Container, first)
	if pause != nil {
		// Registered after the container's cleanup, so it runs first.
		restoreOnCleanup(t, "paused lock owner", pause.Resume)
	}
	if err != nil {
		t.Fatal(err)
	}

	// Fence the frozen owner instead of waiting for its watch to expire.
	fence, err := override.AddBlocklist(ctx, cluster.Container, owner.Address, 10*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	startWriter(t, ctx, cluster) // the second writer
	waitOwner(owner.Address)     // takes over within seconds

	if err := pause.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	// Check in your application that the old owner's next write fails with
	// ESHUTDOWN (errno 108). Only then lift the fence.
	if err := fence.Restore(ctx); err != nil {
		t.Fatal(err)
	}
}
```

Behavior to rely on:

- Without the fence, the second writer's first write blocks for roughly the watch timeout, then succeeds. Afterwards the new client owns the lock, the old owner no longer watches the image, and librbd has blocklisted the old owner's address.
- With the fence, the frozen owner's watch disappears at once and the handover takes about a second.
- After `Resume`, keep the fence until the old owner's write reports `ESHUTDOWN` (errno 108).
  With automatic locking, lifting the fence too early can let the old owner request the lock back and resume writing.
  With manual locking, the write can fail with `EROFS` from losing the lock alone, which does not prove the client observed the blocklist.
- The blocklist entry that librbd adds when it breaks a lock is not owned by the fixture. It stays until Ceph expires it (one hour by default).
- The cluster resumes paused containers during `Terminate`, but resume a caller-owned container explicitly before it is removed.

About the expectation:

- `rbd.ImageClients` reads the watchers and the locks with two separate native reads, so during a handoff one observation can name the new owner before its watch appears. An `owner-watch` mismatch is then a possible observed state, and the test decides whether to read again, as `waitOwner` does.
- Clients the expectation does not name are not compared. Set `Owner` to an entity name such as `client.4235` when the test knows which client must hold the lock; `Unwatched` requires no watcher at all, for example after every client closed the image. Advisory locks added with `rbd lock add` are not read.
- `Evaluate` reads only its arguments. An invalid expectation is `ceph.ErrInvalidRequest` and a malformed observation is an error of its own, never a mismatch. A match does not prove that the owner can write.

Fault injection primitives (`fault.Pause`, `override.AddBlocklist`, network
interruptions, messenger delays) are described in
[the fault injection guide](../guides/fault-injection.md).

## Read clones through the immutable object cache

A client that reads many clones of one parent image can use the RBD immutable
object cache: a `ceph-immutable-object-cache` daemon in the client's container
keeps whole parent objects on local disk. `rbd.StartImmutableObjectCache`
starts that daemon in a container the test owns, and the lease's
`ClientOptions` are the Ceph options a librbd client in the same container sets
to use it. Other clients keep reading the parents from RADOS.

```go
func TestCloneParentCache(t *testing.T) {
	// Run with go test -timeout=30m. The default, 10 minutes for the whole package,
	// ends the process first, without the error of the wait and without cleanup.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	cluster, err := rbd.Run(ctx, cephImage,
		rbd.WithPools(ceph.PoolConfig{Name: "volumes"}),
	)
	testcontainers.CleanupContainer(t, cluster)
	if err != nil {
		t.Fatal(err)
	}
	observer, err := ceph.Observe(cluster.Container)
	if err != nil {
		t.Fatal(err)
	}
	if err := observer.WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	identity, err := cluster.CreateClient(ctx, "app", ceph.ClientCaps{
		Mon: "profile rbd",
		OSD: "profile rbd pool=volumes",
	})
	if err != nil {
		t.Fatal(err)
	}
	// The cache daemon and the librbd client share this container. Use your
	// application image; it needs the cache daemon and the parent_cache plugin.
	app, err := testcontainers.Run(ctx, cephImage,
		identity.WithIdentity(),
		ceph.WithIdleEntrypoint(),
	)
	testcontainers.CleanupContainer(t, app)
	if err != nil {
		t.Fatal(err)
	}
	rbdAs := func(options map[string]string, args ...string) {
		t.Helper()
		cmd := []string{"rbd", "--id", identity.User()}
		for name, value := range options {
			cmd = append(cmd, "--"+name+"="+value)
		}
		if code, out, err := run(ctx, app, append(cmd, args...)...); err != nil || code != 0 {
			t.Fatalf("rbd %v: %d %s %v", args, code, out, err)
		}
	}

	// A 64 MiB parent in 4 MiB objects (16 objects) and its clone.
	rbdAs(nil, "create", "--size", "64M", "--image-feature", "layering", "volumes/parent")
	rbdAs(nil, "bench", "--io-type", "write", "--io-size", "4M", "--io-total", "64M",
		"--io-pattern", "seq", "volumes/parent")
	rbdAs(nil, "snap", "create", "volumes/parent@base")
	rbdAs(nil, "snap", "protect", "volumes/parent@base")
	rbdAs(nil, "clone", "volumes/parent@base", "volumes/child")

	lease, err := rbd.StartImmutableObjectCache(ctx, app, rbd.ImmutableObjectCache{ID: identity.User()})
	if lease != nil {
		// Registered after the container's cleanup, so it runs first.
		restoreOnCleanup(t, "object cache", lease.Restore)
	}
	if err != nil {
		t.Fatal(err)
	}

	// The SUT reads the clone with the cache options in its configuration.
	readChild := func() {
		rbdAs(lease.ClientOptions(), "bench", "--io-type", "read", "--io-size", "4M",
			"--io-total", "64M", "--io-pattern", "seq", "volumes/child")
	}
	readChild()
	// The daemon writes each object into its cache after the client's read
	// returned, so the last files can appear a moment later.
	var first rbd.ImmutableObjectCacheStatus
	poll(t, ctx, "parent objects cached", func() bool {
		first, err = lease.Status(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return first.CachedObjects == 16
	})

	// A second read is served from the cache without new RADOS reads.
	readChild()
	again, err := lease.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !again.Running || again.RADOSReads != first.RADOSReads {
		t.Fatalf("second read: %+v, first read: %+v", again, first)
	}
}
```

What the status reports:

- `CachedObjects` and `CachedBytes` count the daemon's object files. `RADOSReads` is the daemon's own read count from RADOS while it runs: the parent objects it read to cache them. The daemon has no cache hit counter, so an unchanged `RADOSReads` across a read is the evidence that the cache served it.
- `Stop` stops the daemon and keeps the cache directory and socket file. Clients that open an image afterwards fail to register with the cache and read the parents from RADOS, which reproduces a cache daemon that went away.
- `Restore` stops the daemon if it still runs, removes its socket, PID file and cached objects, and removes the cache directory only when the lease created it. Restore the lease before the container it runs in is removed.
- The container needs util-linux `flock`, `ceph-immutable-object-cache`, the librbd `parent_cache` plugin and `python3`; a missing prerequisite is `ceph.ErrImageCapability`. A filesystem that cannot rename atomically without replacing is `ceph.ErrEnvironmentUnavailable`, and an existing socket or a non-empty cache directory is `ceph.ErrInvalidRequest`.

## Seed an image and read it back on another cluster

`source` and `destination` are two clusters from `rbd.Run`. The source has
the image `volumes/disk`; the destination has an initialized pool `volumes`.
The client containers of both clusters carry the `rbd` CLI and admin
credentials.

```go
src, err := source.ClientContainer(ctx)
if err != nil {
	t.Fatal(err)
}
dst, err := destination.ClientContainer(ctx)
if err != nil {
	t.Fatal(err)
}

// Full backup with a baseline snapshot.
if code, out, err := run(ctx, src, "rbd", "snap", "create", "volumes/disk@baseline"); err != nil || code != 0 {
	t.Fatalf("snapshot baseline: %d %s %v", code, out, err)
}
var full bytes.Buffer
if err := rbd.ExportBackup(ctx, src, "volumes/disk", &full); err != nil {
	t.Fatal(err)
}

// Incremental backup of the changes since baseline, ending at snapshot "next".
// ... write more data on the source ...
if code, out, err := run(ctx, src, "rbd", "snap", "create", "volumes/disk@next"); err != nil || code != 0 {
	t.Fatalf("snapshot next: %d %s %v", code, out, err)
}
var delta bytes.Buffer
if err := rbd.ExportIncremental(ctx, src, "volumes/disk@next", "baseline", &delta); err != nil {
	t.Fatal(err)
}

// Restore on the other cluster: full first (it carries "baseline"), then the diff.
if err := rbd.RestoreBackup(ctx, dst, "volumes/disk", bytes.NewReader(full.Bytes())); err != nil {
	t.Fatal(err)
}
if err := rbd.RestoreIncremental(ctx, dst, "volumes/disk", bytes.NewReader(delta.Bytes())); err != nil {
	t.Fatal(err)
}
// volumes/disk now has the head, @baseline and @next of the source image.
```

The archive is a CLI-generated format-2 export with the image metadata and
snapshots; no mirror daemon is involved. The restored image is independent of
the source: it stays readable and writable when the source cluster is stopped,
and later writes do not change its restored snapshots. Applying the diff to an
image without the `baseline` snapshot fails. Ceph checks the baseline by
snapshot name only, so nothing proves that it has the same content. For large
images, write the archives to files (for example under `t.TempDir()`) instead
of memory.

The export loads no encryption: an encrypted image travels as its raw LUKS
header and ciphertext and opens on the other cluster with its own secret.
Flatten a clone formatted with its own secret, with its whole chain loaded,
before exporting it.
