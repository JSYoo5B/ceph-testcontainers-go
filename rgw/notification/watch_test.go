package notification

import (
	"context"
	"errors"
	"io/fs"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
)

const watchedTopic = "tc-persistent"

func TestWatchQueueStatsOnly(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := persistentReplies("tenant")
		doc := r["get"][0]
		for _, data := range []string{
			statsDocument, // unchanged
			"PRIVATE-bad-stats",
			statsDocument, // resumed even without a change
			`{"Topic Stats":{"Reservations":0,"Size":2048,"Entries":2}}`,
			`{"Topic Stats":{"Reservations":0,"Size":0,"Entries":2}}`,
			`{"Topic Stats":{"Reservations":0,"Size":0,"Entries":0}}`,
		} {
			r["get"] = append(r["get"], doc)
			if !strings.Contains(data, "PRIVATE") {
				r["get"] = append(r["get"], doc)
			}
			r["stats"] = append(r["stats"], reply{data: data})
		}
		g, f := newFixture(r)
		w, err := watchQueue(t.Context(), g.Core, Topic{Tenant: "tenant", Name: watchedTopic}, ceph.WatchConfig{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = w.Stop() }()
		for i, want := range []struct {
			kind  ceph.WatchEventKind
			stats Stats
		}{
			{ceph.WatchBaseline, Stats{1, 2, 2048}},
			{ceph.WatchGap, Stats{}},
			{ceph.WatchResumed, Stats{1, 2, 2048}},
			{ceph.WatchChanged, Stats{0, 2, 2048}},
			{ceph.WatchChanged, Stats{0, 2, 0}},
			{ceph.WatchChanged, Stats{}},
		} {
			e := <-w.Events()
			if e.Sequence != uint64(i+1) || e.Kind != want.kind {
				t.Fatalf("event %d: %+v", i, e)
			}
			assertNoPrivate(t, e, e.Err, e.Payload)
			if e.Kind == ceph.WatchGap {
				if !errors.Is(e.Err, errMalformedStats) || e.Payload != nil {
					t.Fatalf("gap: %+v", e)
				}
				continue
			}
			if e.Err != nil || e.Payload == nil || e.Payload.Stats != want.stats || e.Payload.Topic.Owner != "tenant$tc-notify" {
				t.Fatalf("sample: %+v, %+v", e, e.Payload)
			}
			e.Payload.Topic.Owner = "changed"
			e.Payload.Stats.Entries = 77
		}
		if err := w.Stop(); err != nil {
			t.Fatal(err)
		}
		if _, open := <-w.Events(); open {
			t.Fatal("channel still open")
		}
		want := strings.Fields("get stats get get stats get get stats get stats get get stats get get stats get get stats get")
		if got := subcommands(f.calls); !slices.Equal(got, want) {
			t.Fatalf("subcommands: %v", got)
		}
	})
}

func TestWatchQueueIdentityLoss(t *testing.T) {
	doc := topicDocument("", watchedTopic, watchedTopic, true)
	for name, tc := range map[string]struct {
		get []reply
		is  error
	}{
		"missing":     {[]reply{{code: 2, data: "ERROR: could not get topic PRIVATE: (2) No such file or directory"}}, fs.ErrNotExist},
		"owner":       {[]reply{{data: strings.Replace(doc, "tc-notify", "other", 1)}}, ceph.ErrInvalidRequest},
		"arn":         {[]reply{{data: strings.Replace(doc, ":default:", ":other:", 1)}}, ceph.ErrInvalidRequest},
		"queue":       {[]reply{{data: topicDocument("", watchedTopic, "other", true)}}, ceph.ErrInvalidRequest},
		"during read": {[]reply{{data: doc}, {data: topicDocument("", watchedTopic, "other", true)}}, ceph.ErrInvalidRequest},
		"synchronous": {[]reply{{data: topicDocument("", watchedTopic, "", false)}}, ErrNotPersistent},
		"gateway":     {nil, ceph.ErrInvalidRequest},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := persistentReplies("")
				r["get"] = append(r["get"], tc.get...)
				r["stats"] = append(r["stats"], reply{data: statsDocument})
				g, _ := newFixture(r)
				w, err := watchQueue(t.Context(), g.Core, Topic{Name: watchedTopic}, ceph.WatchConfig{})
				if err != nil {
					t.Fatal(err)
				}
				<-w.Events()
				if tc.get == nil {
					if err := servicehook.LockTopology(t.Context(), g.Cluster); err != nil {
						t.Fatal(err)
					}
					g.Container = nil
					servicehook.Unlock(g.Cluster)
				}
				if e, ok := <-w.Events(); ok {
					_ = w.Stop()
					t.Fatalf("continued on changed identity: %+v", e)
				}
				err = w.Stop()
				assertNoPrivate(t, err)
				if !errors.Is(err, tc.is) {
					t.Fatalf("stop: %v", err)
				}
			})
		})
	}
}

func TestWatchQueueLifecycle(t *testing.T) {
	topic := Topic{Name: watchedTopic}
	if w, err := WatchTopicQueue(t.Context(), nil, ceph.WatchConfig{}, topic); w != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatal(w, err)
	}
	g, f := newFixture(nil)
	if w, err := watchQueue(t.Context(), g.Core, topic, ceph.WatchConfig{Interval: time.Millisecond}); w != nil || !errors.Is(err, ceph.ErrInvalidRequest) || len(f.calls) != 0 {
		t.Fatal(w, err)
	}
	for _, mode := range []string{"cancel", "overflow", "stop"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := persistentReplies("")
				r["get"] = append(r["get"], r["get"]...)
				r["stats"] = append(r["stats"], reply{data: strings.Replace(statsDocument, "2048", "1024", 1)})
				g, _ := newFixture(r)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				w, err := watchQueue(ctx, g.Core, topic, ceph.WatchConfig{Buffer: 1})
				if err != nil {
					t.Fatal(err)
				}
				var want error
				switch mode {
				case "cancel":
					cancel()
					want = context.Canceled
				case "overflow":
					time.Sleep(5 * time.Second)
					want = ceph.ErrWatchOverflow
				}
				synctest.Wait()
				for range 2 {
					if err := w.Stop(); !errors.Is(err, want) {
						t.Fatalf("stop: %v, want %v", err, want)
					}
				}
				if e := <-w.Events(); e.Kind != ceph.WatchBaseline {
					t.Fatalf("lost baseline: %+v", e)
				}
				if _, ok := <-w.Events(); ok {
					t.Fatal("unexpected event")
				}
			})
		})
	}
}

func TestLegacyWatchDoesNotSample(t *testing.T) {
	for version, doc := range map[string]string{"17.2.8": quincyTopic(), "18.2.8": legacyTopic} {
		t.Run(version, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := legacyReplies(doc)
				r["get"] = append(r["get"], reply{data: doc})
				r["zone"] = append(r["zone"], r["zone"][0])
				r["python3"] = append(r["python3"], reply{code: 1, data: "PRIVATE (2) No such file or directory"})
				g, f := newFixture(r)
				testhelper.TestSetCephVersion(g.Cluster, version)
				w, err := watchQueue(t.Context(), g.Core, Topic{Name: watchedTopic}, ceph.WatchConfig{})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = w.Stop() }()
				e := <-w.Events()
				if e.Kind != ceph.WatchBaseline || e.Payload == nil || e.Payload.Stats != (Stats{1, 2, 2048}) || e.Payload.Sampled {
					t.Fatalf("legacy baseline: %+v", e)
				}
				if _, ok := <-w.Events(); ok {
					t.Fatal("missing legacy queue did not end the watch")
				}
				if err := w.Stop(); !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("missing queue: %v", err)
				} else {
					assertNoPrivate(t, err)
				}
				if !slices.Equal(subcommands(f.calls), []string{"get", "zone", "python3", "get", "get", "zone", "python3"}) {
					t.Fatalf("legacy watch reads: %v", subcommands(f.calls))
				}
			})
		})
	}
}
