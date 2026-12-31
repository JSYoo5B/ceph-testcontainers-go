package rbd_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/expect"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// rbdLockClient takes the image's exclusive lock by writing, reports how long
// that took, then waits for a go file and reports whether it can still write.
const rbdLockClient = `
import json, os, rados, rbd, sys, time
pool, name, workdir, payload = sys.argv[1:5]
cluster = rados.Rados(conffile="/etc/ceph/ceph.conf")
cluster.connect()
ioctx = cluster.open_ioctx(pool)
image = rbd.Image(ioctx, name)
start = time.monotonic()
image.write(payload.encode(), 0)
image.flush()
elapsed = time.monotonic() - start
# Switch the lock already won by the write to manual mode. Otherwise a
# stale write can wait forever for a blocklisted watch to register again
# during automatic lock reacquisition on Quincy 17.2.4.
assert image.is_exclusive_lock_owner()
image.lock_acquire(rbd.RBD_LOCK_MODE_EXCLUSIVE)
ready = {"id": cluster.get_instance_id(), "seconds": elapsed, "pid": os.getpid()}
with open(workdir + "/ready.tmp", "w") as out:
    json.dump(ready, out)
os.rename(workdir + "/ready.tmp", workdir + "/ready")
while not os.path.exists(workdir + "/go"):
    time.sleep(0.2)
print("go seen")
operation = "write"
try:
    print("enter write")
    image.write(payload.encode(), 0)
    print("write returned")
    operation = "flush"
    print("enter flush")
    image.flush()
    print("flush returned")
except rbd.Error as error:
    result = {"operation": operation, "errno": error.errno}
    print("exception", result)
else:
    result = {"operation": operation, "errno": 0}
with open(workdir + "/result.tmp", "w") as out:
    json.dump(result, out)
print("result written")
os.rename(workdir + "/result.tmp", workdir + "/result")
print("result renamed")
`

type rbdLockHolder struct {
	ID      uint64  `json:"id"`
	Seconds float64 `json:"seconds"`
	PID     int     `json:"pid"`
}

// An exit after publication is normal. Check for exit first so that a
// concurrent rename cannot be mistaken for a missing result.
func waitLockResult(t *testing.T, ctx context.Context, ctr testcontainers.Container, dir string, pid int) int {
	t.Helper()
	defer func() {
		if !t.Failed() {
			return
		}
		diag, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		code, out, err := harness.SessionExec(diag, ctr, "sh", "-c", `
cd "$1" || exit 1
if kill -0 "$2" 2>/dev/null; then echo alive; else echo gone; fi
for file in go result.tmp result exit; do
    if test -e "$file"; then echo "$file present"; else echo "$file missing"; fi
done
if test -f exit; then echo "child exit=$(cat exit)"; fi
tail -c 1024 stages
tail -c 4096 log`, "sh", dir, strconv.Itoa(pid))
		t.Logf("RBD_LOCK %s pid=%d diagnostics exit=%d err=%v: %s", dir, pid, code, err, out)
	}()
	harness.ExecOutput(t, ctx, ctr, "touch", dir+"/go")
	seen, err := harness.Observe(ctx, 2*time.Minute, 15*time.Second, time.Second, func(probe context.Context) (string, bool, error) {
		code, out, err := harness.SessionExec(probe, ctr, "sh", "-c", `
cd "$1" || exit 1
if test -f exit || test -f result; then cat result; else echo pending; fi`, "sh", dir)
		if err != nil {
			return "", false, err
		}
		if code != 0 {
			return "", false, fmt.Errorf("read result: exit %d: %s", code, out)
		}
		return out, out != "pending\n", nil
	})
	if err != nil {
		t.Fatalf("waiting for %s/result: %v", dir, err)
	}
	var result struct {
		Errno *int `json:"errno"`
	}
	if err := json.Unmarshal([]byte(seen.Value), &result); err != nil || result.Errno == nil {
		t.Fatalf("invalid %s/result %q: expected explicit errno, decode error=%v", dir, seen.Value, err)
	}
	t.Logf("RBD_LOCK %s pid=%d result=%s", dir, pid, seen.Value)
	return *result.Errno
}

// A frozen RBD client keeps the image's exclusive lock until its header watch
// expires. Another client then breaks the lock and blocklists the old owner.
// Fencing the frozen owner with a blocklist entry hands the lock over without
// waiting for the watch timeout. Either way the old owner cannot write again
// once it has seen the blocklist.
func TestRBDPausedLockOwner(t *testing.T) {
	testgate.Docker(t)
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		host, name := mode.Host, mode.Name
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
			defer cancel()
			image, opts := harness.IntegrationImages(t)
			opts = append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(2)))
			if host {
				opts = append(opts, ceph.WithHostNetwork())
			}
			cluster, first := harness.NewServiceClusterWithOptions(t, image, opts...)
			second, err := testcontainers.Run(ctx, harness.NativeClientImage(t, image), cluster.WithClient(), ceph.WithIdleEntrypoint(),
				testcontainers.WithWaitStrategy(wait.ForExec([]string{"ceph", "--connect-timeout", "5", "status"})))
			if second != nil {
				testcontainers.CleanupContainer(t, second)
			}
			if err != nil {
				t.Fatal(err)
			}
			const pool, imageName = "tc-lock", "disk"
			if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: pool, Application: "rbd", Replicas: 2, MinSize: 1}); err != nil {
				t.Fatal(err)
			}
			if err := rbd.InitPool(ctx, cluster, pool); err != nil {
				t.Fatal(err)
			}
			if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
				t.Fatal(err)
			}
			for _, advisory := range []struct{ name, features, id string }{
				{"backup", "layering", "auto backup"},
				{"numeric", "layering,exclusive-lock", "auto 42"},
			} {
				spec := pool + "/" + advisory.name
				harness.ExecOutput(t, ctx, first, "rbd", "create", spec, "--size", "1M", "--image-feature", advisory.features)
				harness.ExecOutput(t, ctx, first, "rbd", "lock", "add", spec, advisory.id)
				status, err := rbd.ImageClients(ctx, cluster, pool, "", advisory.name)
				if err != nil {
					t.Fatal(err)
				}
				if len(status.Locks) != 1 || status.Locks[0].ID != advisory.id || status.Locks[0].Managed || status.ExclusiveOwner() != nil {
					t.Fatalf("advisory %q: locks %+v, owner %+v", advisory.id, status.Locks, status.ExclusiveOwner())
				}
				for _, lock := range []expect.ExclusiveLock{expect.ExclusiveLockFree, expect.ExclusiveLockHeld} {
					got, err := (expect.ImageClients{Lock: lock}).Evaluate(*status)
					if err != nil || got.Matched != (lock == expect.ExclusiveLockFree) {
						t.Fatalf("advisory %q against %s: %+v, %v", advisory.id, lock, got, err)
					}
				}
			}
			harness.ExecOutput(t, ctx, first, "rbd", "create", pool+"/"+imageName, "--size", "16M")
			w, err := rbd.WatchImageClients(ctx, cluster, ceph.WatchConfig{}, pool, "", imageName)
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := w.Stop(); err != nil {
					t.Errorf("watch image clients: %v", err)
				}
			}()
			clients := func(want expect.ImageClients) *rbd.ImageClientStatus {
				t.Helper()
				// Keep the immediate assertion independent of buffered samples.
				current, err := rbd.ImageClients(ctx, cluster, pool, "", imageName)
				if err != nil {
					t.Fatal(err)
				}
				if result, err := want.Evaluate(*current); err != nil || !result.Matched {
					t.Fatalf("current clients: %+v, %v", result, err)
				}
				wait, cancel := context.WithTimeout(ctx, time.Minute)
				defer cancel()
				for {
					select {
					case <-wait.Done():
						t.Fatalf("waiting for image clients %+v: %v", want, wait.Err())
					case e, ok := <-w.Events():
						if !ok {
							t.Fatalf("image clients watch ended: %v", w.Stop())
						}
						if e.Err != nil {
							t.Logf("image clients gap: %v", e.Err)
							continue
						}
						result, err := want.Evaluate(*e.Payload)
						if err != nil {
							t.Fatal(err)
						}
						t.Logf("RBD_LOCK event %d %s %+v matched=%t", e.Sequence, e.Kind, e.Payload, result.Matched)
						if result.Matched {
							if e.Payload.ImageID != current.ImageID {
								t.Fatal("watch and immediate read disagree on image ID")
							}
							return current
						}
					}
				}
			}
			clients(expect.ImageClients{Lock: expect.ExclusiveLockFree, Unwatched: true})
			start := func(ctr testcontainers.Container, workdir, payload string) {
				t.Helper()
				harness.ExecOutput(t, ctx, ctr, "sh", "-c", `
set -e
mkdir "$3"
cd "$3"
printf '%s' "$1" > client.py
nohup sh -c '
    python3 -u client.py "$@" > stages
    echo "$?" > exit
' sh "$2" disk "$3" "$4" </dev/null > log 2>&1 &`,
					"sh", rbdLockClient, pool, workdir, payload)
			}
			ready := func(ctr testcontainers.Container, workdir string) rbdLockHolder {
				t.Helper()
				var holder rbdLockHolder
				if err := json.Unmarshal([]byte(harness.WaitClientFile(t, ctx, ctr, workdir+"/ready", workdir+"/log")), &holder); err != nil {
					t.Fatal(err)
				}
				return holder
			}
			// owner requires client.<id> to hold the lock through the watch that
			// the lock names, and the departed addresses to watch it no longer.
			owner := func(id uint64, departed ...string) *rbd.ImageLock {
				t.Helper()
				return clients(expect.ImageClients{
					Lock: expect.ExclusiveLockHeld, Owner: "client." + strconv.FormatUint(id, 10), OwnerWatchInstance: true, Departed: departed,
				}).ExclusiveOwner()
			}
			pause := func(ctr testcontainers.Container) *fault.PauseLease {
				t.Helper()
				paused, err := fault.Pause(ctx, cluster, ctr)
				if paused != nil {
					t.Cleanup(func() {
						cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
						defer cancel()
						if err := paused.Resume(cleanupCtx); err != nil {
							t.Errorf("resume client: %v", err)
						}
					})
				}
				if err != nil {
					t.Fatal(err)
				}
				return paused
			}
			blocklisted := func(address string) bool {
				t.Helper()
				entries, err := harness.ObserveCluster(cluster).BlocklistEntries(ctx)
				if err != nil {
					t.Fatal(err)
				}
				return slices.ContainsFunc(entries, func(entry ceph.BlocklistEntry) bool { return entry.Address == address })
			}

			// The first owner freezes; the second client waits for its
			// watch to expire before it can take the lock.
			start(first, "/tmp/a", "owner-a")
			a := ready(first, "/tmp/a")
			aLock := owner(a.ID)
			pausedA := pause(first)
			start(second, "/tmp/b", "owner-b")
			b := ready(second, "/tmp/b")
			t.Logf("RBD_LOCK watch timeout handoff after %.1fs", b.Seconds)
			if b.Seconds < 10 {
				t.Fatalf("lock moved in %.1fs, before the frozen owner's watch could expire", b.Seconds)
			}
			bLock := owner(b.ID, aLock.Address) // the expired owner no longer watches
			if !blocklisted(aLock.Address) {
				t.Fatalf("broken lock owner %s is not blocklisted", aLock.Address)
			}
			if err := pausedA.Resume(ctx); err != nil {
				t.Fatal(err)
			}
			if errno := waitLockResult(t, ctx, first, "/tmp/a", a.PID); errno != 108 {
				t.Fatalf("resumed former owner write errno = %d, want 108", errno)
			}

			// Fencing the frozen second owner removes its watch at once.
			pausedB := pause(second)
			fence, err := override.AddBlocklist(ctx, cluster, bLock.Address, 10*time.Minute)
			if err != nil {
				t.Fatal("fence frozen owner:", err)
			}
			start(first, "/tmp/c", "owner-c")
			c := ready(first, "/tmp/c")
			t.Logf("RBD_LOCK fenced handoff after %.1fs", c.Seconds)
			if c.Seconds >= b.Seconds {
				t.Fatalf("fenced handoff took %.1fs, no faster than the %.1fs watch timeout", c.Seconds, b.Seconds)
			}
			owner(c.ID)
			// Keep B fenced until its write reports ESHUTDOWN (108).
			// With manual locking, loss of the lock alone can yield EROFS.
			if err := pausedB.Resume(ctx); err != nil {
				t.Fatal(err)
			}
			if errno := waitLockResult(t, ctx, second, "/tmp/b", b.PID); errno != 108 {
				t.Fatalf("resumed fenced owner write errno = %d, want 108", errno)
			}
			if err := fence.Restore(ctx); err != nil {
				t.Fatal("lift fence:", err)
			}
			if errno := waitLockResult(t, ctx, first, "/tmp/c", c.PID); errno != 0 {
				t.Fatalf("current owner write errno = %d", errno)
			}
		})
	}
}

// TestRBDOwnerWatchAddressScope qualifies address and watch instance matching
// with two native image handles on one librados connection and a cooperative
// lock handoff.
func TestRBDOwnerWatchAddressScope(t *testing.T) {
	testgate.Docker(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	cluster, client := harness.NewServiceCluster(t, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(2)))
	const pool, name = "tc-watch-scope", "disk"
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: pool, Application: "rbd", Replicas: 2, MinSize: 1}); err != nil {
		t.Fatal(err)
	}
	if err := rbd.InitPool(ctx, cluster, pool); err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	harness.ExecOutput(t, ctx, client, "rbd", "create", pool+"/"+name, "--size", "1M", "--image-feature", "layering,exclusive-lock")
	const script = `
import os, rados, rbd, time
cluster = rados.Rados(conffile="/etc/ceph/ceph.conf")
cluster.connect()
ioctx = cluster.open_ioctx("tc-watch-scope")
a = rbd.Image(ioctx, "disk")
b = rbd.Image(ioctx, "disk")
a.write(b"first", 0)
a.flush()
open("/tmp/watch-scope/first", "w").close()
while not os.path.exists("/tmp/watch-scope/handoff"):
    time.sleep(0.05)
a.close()
b.write(b"second", 0)
b.flush()
open("/tmp/watch-scope/second", "w").close()
while not os.path.exists("/tmp/watch-scope/finish"):
    time.sleep(0.05)
b.close()
ioctx.close()
cluster.shutdown()
open("/tmp/watch-scope/done", "w").close()
`
	harness.ExecOutput(t, ctx, client, "sh", "-c", `mkdir /tmp/watch-scope && printf '%s' "$1" > /tmp/watch-scope/client.py && nohup python3 /tmp/watch-scope/client.py > /tmp/watch-scope/log 2>&1 &`, "sh", script)
	read := func(stage string) *rbd.ImageClientStatus {
		t.Helper()
		harness.WaitClientFile(t, ctx, client, "/tmp/watch-scope/"+stage, "/tmp/watch-scope/log")
		status, err := rbd.ImageClients(ctx, cluster, pool, "", name)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("%s: watchers=%+v locks=%+v", stage, status.Watchers, status.Locks)
		return status
	}
	first := read("first")
	owner := first.ExclusiveOwner()
	if owner == nil || len(first.Watchers) != 2 {
		t.Fatalf("two open handles: %+v", first)
	}
	if first.Watchers[0].Address != first.Watchers[1].Address || first.Watchers[0].Cookie == first.Watchers[1].Cookie {
		t.Fatalf("expected distinct watches at one address: %+v", first.Watchers)
	}
	var oldWatch rbd.ImageWatcher
	for _, w := range first.Watchers {
		if owner.ID == "auto "+strconv.FormatUint(w.Cookie, 10) {
			oldWatch = w
		}
	}
	if oldWatch.Address != owner.Address {
		t.Fatalf("first owner cookie has no watch: %+v", first)
	}
	harness.ExecOutput(t, ctx, client, "touch", "/tmp/watch-scope/handoff")
	second := read("second")
	successor := second.ExclusiveOwner()
	if successor == nil || successor.Address != owner.Address || successor.ID == owner.ID || len(second.Watchers) != 1 || successor.ID != "auto "+strconv.FormatUint(second.Watchers[0].Cookie, 10) {
		t.Fatalf("same-address handoff: before=%+v after=%+v", first, second)
	}
	address := expect.ImageClients{Lock: expect.ExclusiveLockHeld, OwnerWatches: true}
	instance := expect.ImageClients{Lock: expect.ExclusiveLockHeld, OwnerWatchInstance: true}
	// Combine actual native records from opposite sides of the handoff. This
	// deliberately models separate reads; it does not claim an atomic snapshot.
	mixed := rbd.ImageClientStatus{Watchers: []rbd.ImageWatcher{oldWatch}, Locks: second.Locks}
	for _, sample := range []struct {
		name     string
		observed rbd.ImageClientStatus
		instance bool
	}{{"first", *first, true}, {"second", *second, true}, {"constructed mixture", mixed, false}} {
		result, err := address.Evaluate(sample.observed)
		if err != nil || !result.Matched {
			t.Fatalf("%s, address expectation: %+v %v", sample.name, result, err)
		}
		result, err = instance.Evaluate(sample.observed)
		if err != nil || result.Matched != sample.instance {
			t.Fatalf("%s, watch instance expectation: %+v %v", sample.name, result, err)
		}
		if !sample.instance && (len(result.Mismatches) != 1 || result.Mismatches[0].Reason != expect.ImageClientsMismatchOwnerWatchInstance) {
			t.Fatalf("%s: %+v", sample.name, result.Mismatches)
		}
		t.Logf("%s: %v", sample.name, result)
	}
	harness.ExecOutput(t, ctx, client, "touch", "/tmp/watch-scope/finish")
	done := read("done")
	result, err := (expect.ImageClients{Lock: expect.ExclusiveLockFree, Unwatched: true}).Evaluate(*done)
	if err != nil || !result.Matched {
		t.Fatalf("closed handles: %+v %v", result, err)
	}
}
