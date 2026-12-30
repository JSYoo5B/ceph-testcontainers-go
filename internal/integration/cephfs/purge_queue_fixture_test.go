package cephfs_test

import (
	"maps"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
)

func TestPurgeQueueSample(t *testing.T) {
	daemon := cephfs.MDSDaemonStatus{Name: "a", GID: 101, State: "up:active", Owned: true}
	zero, one, two := uint64(0), uint64(1), uint64(2)
	dump := purgeQueueDump{
		"pq_item_in_journal": &zero, "pq_executing": &zero, "pq_executing_ops": &zero,
		"pq_executed": &one, "pq_executed_ops": &zero,
		"pq_executing_high_water": &one, "pq_executing_ops_high_water": &two,
	}
	sample := cephfs.MDSPurgeQueue{
		Daemon: daemon, Executed: one, ExecutedOps: &zero,
		ExecutingHighWater: &one, ExecutingOpsHighWater: &two,
	}
	const (
		valid   = "valid"
		busy    = "busy"
		invalid = "invalid"
	)
	check := func(t *testing.T, before purgeQueueDump, q *cephfs.MDSPurgeQueue, after purgeQueueDump, quiet bool, want string) {
		t.Helper()
		ready, err := checkPurgeQueueSample(daemon, before, q, after, quiet)
		if ready != (want == valid) || (err != nil) != (want == invalid) {
			t.Fatalf("ready=%t, err=%v, want %s", ready, err, want)
		}
	}
	t.Run("reported zero", func(t *testing.T) {
		check(t, dump, &sample, dump, true, valid)
		if purgeQueueCount(&zero) != "0" || purgeQueueCount(nil) != "unreported" {
			t.Fatal("quiet log must distinguish zero from an unreported counter")
		}
	})
	for name, omit := range map[string]func(*cephfs.MDSPurgeQueue){
		"pq_executed_ops":             func(q *cephfs.MDSPurgeQueue) { q.ExecutedOps = nil },
		"pq_executing_high_water":     func(q *cephfs.MDSPurgeQueue) { q.ExecutingHighWater = nil },
		"pq_executing_ops_high_water": func(q *cephfs.MDSPurgeQueue) { q.ExecutingOpsHighWater = nil },
	} {
		t.Run(name, func(t *testing.T) {
			missing := maps.Clone(dump)
			delete(missing, name)
			q := sample
			omit(&q)
			check(t, dump, &q, dump, false, invalid)
			check(t, missing, &sample, missing, false, invalid)
			check(t, missing, &q, dump, false, invalid)
			check(t, dump, &sample, missing, true, invalid)
			check(t, dump, &q, missing, true, invalid)
			check(t, missing, &sample, dump, false, invalid)
			check(t, missing, &q, missing, false, valid)
			missing[name] = nil
			check(t, missing, &q, missing, true, valid)
		})
	}
	t.Run("identity", func(t *testing.T) {
		q := sample
		q.Daemon.GID++
		check(t, dump, &q, dump, false, invalid)
		check(t, dump, nil, dump, false, invalid)
	})
	t.Run("cumulative bounds and progress", func(t *testing.T) {
		after := maps.Clone(dump)
		after["pq_executed_ops"] = &two
		q := sample
		q.ExecutedOps = &one
		check(t, dump, &q, after, false, valid)
		check(t, dump, &q, after, true, busy)
		check(t, dump, &q, dump, false, invalid)
		check(t, after, &q, after, false, invalid)
		q.ExecutingHighWater = &zero
		check(t, dump, &q, after, true, invalid)
		q.ExecutingHighWater = &one
		q.Executed = 0
		check(t, dump, &q, after, true, invalid)
	})
	t.Run("required fields", func(t *testing.T) {
		for _, name := range []string{"pq_item_in_journal", "pq_executing", "pq_executing_ops", "pq_executed"} {
			missing := maps.Clone(dump)
			delete(missing, name)
			check(t, missing, &sample, dump, false, invalid)
			missing[name] = nil
			check(t, dump, &sample, missing, true, invalid)
		}
	})
	t.Run("nonzero gauges prevent quiescence", func(t *testing.T) {
		active := maps.Clone(dump)
		active["pq_executing"] = &one
		check(t, active, &sample, dump, true, busy)
		check(t, dump, &sample, active, true, busy)
		q := sample
		q.ExecutingOps = one
		check(t, dump, &q, dump, true, busy)
	})
}
