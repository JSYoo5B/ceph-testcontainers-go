package rbd

import (
	"context"
	"errors"
	"io/fs"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

const (
	clientMap     = `{"fsid":"14356081-6067-4c7d-a583-e835bb86808a","pools":[{"pool_name":"images","pool":17}]}`
	firstWatcher  = "watcher=10.0.0.1:0/2 client.4204 cookie=92\n"
	secondWatcher = "watcher=10.0.0.1:0/2 client.4204 cookie=93\n"
	managedLock   = `{"name":"rbd_lock","type":"exclusive","tag":"internal","lockers":[{"cookie":"auto 92","name":"client.4204","addr":"10.0.0.1:0/2"}]}`
)

func startClientWatch(t *testing.T, ctx context.Context) (*ImageClientsWatch, func(func(*rbdTestControl))) {
	t.Helper()
	c := newRBDTestControl()
	c.mapOverride = clientMap
	c.watchers = firstWatcher + secondWatcher
	c.lockInfo = managedLock
	cluster := rbdTestCluster(c)
	w, err := WatchImageClients(ctx, cluster, ceph.WatchConfig{Buffer: 1}, "images", "", "disk")
	if err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	return w, func(change func(*rbdTestControl)) {
		// Take the same admission as a poll to change replies between samples.
		if err := servicehook.LockTopology(ctx, cluster); err != nil {
			t.Fatal(err)
		}
		defer servicehook.Unlock(cluster)
		change(c)
	}
}

func TestWatchImageClientsPartialReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, change := startClientWatch(t, t.Context())
		defer func() {
			if err := w.Stop(); err != nil {
				t.Error(err)
			}
		}()
		next := func(kind ceph.WatchEventKind) *ImageClientStatus {
			t.Helper()
			select {
			case e := <-w.Events():
				synctest.Wait()
				if e.Kind != kind {
					t.Fatalf("want %s, got %+v", kind, e)
				}
				if kind == ceph.WatchGap {
					if e.Err == nil || e.Payload != nil {
						t.Fatalf("partial status published: %+v", e)
					}
				} else if e.Err != nil || e.Payload == nil {
					t.Fatalf("missing status: %+v", e)
				}
				return e.Payload
			case <-time.After(4 * time.Second):
				t.Fatalf("missing %s", kind)
				return nil
			}
		}
		s := next(ceph.WatchBaseline)
		s.Watchers[0].ClientID = 1
		s.Locks[0].Managed = false
		change(func(c *rbdTestControl) { c.watchers = secondWatcher + firstWatcher })
		time.Sleep(3500 * time.Millisecond)
		synctest.Wait()
		if len(w.Events()) != 0 {
			t.Fatal("reordering or caller mutation changed observation")
		}
		change(func(c *rbdTestControl) {
			c.fail = "rados --pool images --format json lock info rbd_header.abc rbd_lock"
		})
		next(ceph.WatchGap)
		change(func(c *rbdTestControl) { c.fail = "" })
		change(func(c *rbdTestControl) { c.lockInfo = "{}" })
		next(ceph.WatchGap)
		change(func(c *rbdTestControl) { c.lockInfo = managedLock })
		resumed := next(ceph.WatchResumed)
		if resumed.ExclusiveOwner() == nil || resumed.Watchers[0].ClientID != 4204 {
			t.Fatalf("bad recovery: %+v", resumed)
		}
		change(func(c *rbdTestControl) { c.lockInfo = strings.Replace(managedLock, "internal", "", 1) })
		if next(ceph.WatchChanged).ExclusiveOwner() != nil {
			t.Fatal("advisory lock counted as managed")
		}
		change(func(c *rbdTestControl) { c.watchers = strings.Replace(c.watchers, "93", "94", 1) })
		if next(ceph.WatchChanged).Watchers[1].Cookie != 94 {
			t.Fatal("cookie change lost")
		}
	})
}

func TestWatchImageClientsEnds(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*rbdTestControl)
		want   error
	}{
		{"image", func(c *rbdTestControl) { c.imageInfo = `{"format":2,"id":"def"}` }, ceph.ErrInvalidRequest},
		{"format", func(c *rbdTestControl) { c.imageInfo = `{"format":1}` }, ceph.ErrInvalidRequest},
		{"pool", func(c *rbdTestControl) { c.mapOverride = strings.Replace(clientMap, "17}", "18}", 1) }, ceph.ErrInvalidRequest},
		{"cluster", func(c *rbdTestControl) { c.mapOverride = strings.Replace(clientMap, "1435", "2435", 1) }, ceph.ErrInvalidRequest},
		{"missing", func(c *rbdTestControl) { c.missingImage = true }, fs.ErrNotExist},
		{"overflow", func(c *rbdTestControl) { c.watchers = "" }, ceph.ErrWatchOverflow},
		{"cancel", nil, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				w, change := startClientWatch(t, ctx)
				if tc.change == nil {
					cancel()
				} else {
					change(tc.change)
				}
				select {
				case <-w.stream.Done():
				case <-time.After(7 * time.Second):
					_ = w.Stop()
					t.Fatal("watch continued")
				}
				if err := w.Stop(); !errors.Is(err, tc.want) || !errors.Is(w.Stop(), tc.want) {
					t.Fatalf("stop: %v", err)
				}
				if (<-w.Events()).Kind != ceph.WatchBaseline {
					t.Fatal("lost baseline")
				}
				if e, ok := <-w.Events(); ok {
					t.Fatalf("unexpected event %+v", e)
				}
			})
		})
	}
}

func TestWatchImageClientsRequiresStableBaseline(t *testing.T) {
	for _, info := range []string{`{"format":1}`, `{"format":2}`, `{"format":2,"id":" "}`} {
		c := newRBDTestControl()
		c.mapOverride = clientMap
		c.imageInfo = info
		w, err := WatchImageClients(t.Context(), rbdTestCluster(c), ceph.WatchConfig{}, "images", "", "disk")
		if err == nil || w != nil {
			_ = w.Stop()
			t.Fatalf("accepted %s", info)
		}
	}
}
