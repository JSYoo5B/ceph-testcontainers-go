package cephfs

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

const purgeCommand = "tell mds.101 perf dump"
const purgeDump = `{"purge_queue":{"pq_item_in_journal":0,"pq_executing":2,"pq_executing_ops":3,"pq_executed":4,"pq_executing_high_water":0}}`

func TestMDSPurgeQueue(t *testing.T) {
	fs, c := newMDSWatchFixture()
	c.set(purgeCommand, purgeDump)
	q, err := fs.MDSPurgeQueue(t.Context(), 0)
	if err != nil || q.FilesystemID != 41 || q.Daemon.Name != "a" || q.Daemon.GID != 101 ||
		q.ItemsInJournal != 0 || q.Executing != 2 || q.ExecutingOps != 3 || q.Executed != 4 ||
		q.ExecutingHighWater == nil || *q.ExecutingHighWater != 0 || q.ExecutingOpsHighWater != nil || q.ExecutedOps != nil || c.dumpCount() != 2 {
		t.Fatalf("sample %+v, %v, FSMap reads %d", q, err, c.dumpCount())
	}
	for _, rank := range []int{-1, 1} {
		if q, err := fs.MDSPurgeQueue(t.Context(), rank); q != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("rank %d: %+v, %v", rank, q, err)
		}
	}
	for _, bad := range []string{
		`{}`,
		strings.Replace(purgeDump, "pq_item_in_journal", "other", 1),
		strings.Replace(purgeDump, "pq_executing", "other", 1),
		strings.Replace(purgeDump, "pq_executing_ops", "other", 1),
		strings.Replace(purgeDump, "pq_executed", "other", 1),
		strings.Replace(purgeDump, ":4", ":null", 1),
		strings.Replace(purgeDump, ":4", ":-1", 1),
		strings.Replace(purgeDump, `water":0`, `water":1.2`, 1),
	} {
		c.set(purgeCommand, bad)
		if q, err := fs.MDSPurgeQueue(t.Context(), 0); q != nil || err == nil {
			t.Fatalf("accepted %s: %+v, %v", bad, q, err)
		}
	}
}

func TestMDSPurgeQueueRechecksAssignment(t *testing.T) {
	successor := mdsWatchFixtureDump(6, 41, 102)
	replay := strings.Replace(successor, "up:active", "up:replay", 1)
	for _, next := range []string{successor, replay, mdsWatchFixtureDump(6, 42, 101), "cancel"} {
		ctx, cancel := context.WithCancel(t.Context())
		fs, c := newMDSWatchFixture()
		c.set(purgeCommand, purgeDump)
		changed := false
		fs.base().Cluster().Container = &cephFSDependencyControl{Container: c, afterRead: func(args []string) {
			if strings.Join(args[3:], " ") == purgeCommand {
				changed = true
				if next == "cancel" {
					cancel()
				} else {
					c.set(mdsWatchDumpKey, next)
				}
			}
		}}
		q, err := fs.MDSPurgeQueue(ctx, 0)
		cancel()
		if !changed || q != nil || err == nil || next == "cancel" && !errors.Is(err, context.Canceled) {
			t.Fatalf("after %s: %+v, %v", next, q, err)
		}
		if (next == replay || next == successor) && (!errors.Is(err, ceph.ErrCounterChanged) || errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "changed during purge queue read")) {
			t.Errorf("rank changed after admission: %v", err)
		}
	}
}
