package cephfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// MDSPurgeQueue is a rank-wide purge_queue sample from one active MDS.
// It cannot identify a deleted path, confirm that the queue has drained
// or measure reclaimed bytes. Start a new baseline after a rank handoff,
// daemon restart or counter reset. Even on the same GID an explicit reset
// between reads may be invisible. Optional counters are nil when unreported.
type MDSPurgeQueue struct {
	FilesystemID int64
	Daemon       MDSDaemonStatus
	// ItemsInJournal estimates journal items at completion updates. It
	// can lag enqueue and overlap Executing. Do not sum the two.
	ItemsInJournal        uint64
	Executing             uint64  // Tasks in flight.
	ExecutingOps          uint64  // Estimated operations in flight, not measured device I/O.
	Executed              uint64  // Cumulative completed tasks.
	ExecutedOps           *uint64 // Cumulative estimated operations of completed tasks.
	ExecutingHighWater    *uint64 // Maximum concurrent tasks.
	ExecutingOpsHighWater *uint64 // Maximum concurrent estimated operations.
}

// MDSPurgeQueue samples the active daemon of rank by GID. The FSMap must
// report the same filesystem and active assignment on both sides of the
// read. A rank without an active daemon at admission is an invalid request.
// Losing the active assignment during collection is a change to the sample.
// A change and return between those reads may go undetected.
// A rank handoff during sampling matches ceph.ErrCounterChanged. Unlike
// MDSCounters, this read accepts an active MDS outside fixture ownership
// and uses the caller deadline without adding a 30-second timeout.
// The journal estimate, both executing gauges and the completed task
// counter must be present. Nil optional fields indicate absent or null
// counters. Zero executing tasks can occur even after a burst of work.
//
//purpose:observation
func (fs *Filesystem) MDSPurgeQueue(ctx context.Context, rank int) (*MDSPurgeQueue, error) {
	if rank < 0 {
		return nil, invalidMDSObservation("negative MDS rank %d", rank)
	}
	status, err := fs.MDSStatus(ctx)
	if err != nil {
		return nil, err
	}
	before, ok := activeMDSAtRank(status, rank)
	if !ok {
		return nil, servicehook.Invalid(fmt.Errorf("cephfs %q has no active MDS at rank %d", status.FilesystemName, rank))
	}
	target := "mds." + strconv.FormatUint(before.GID, 10)
	data, err := fs.base().Cluster().Ceph(ctx, "tell", target, "perf", "dump")
	if err != nil {
		return nil, fmt.Errorf("read %s purge queue: %w", target, err)
	}
	current, err := fs.MDSStatus(ctx)
	if err != nil {
		return nil, err
	}
	after, ok := activeMDSAtRank(current, rank)
	if !ok {
		return nil, fmt.Errorf("%w: MDS rank %d changed during purge queue read from %+v to no active daemon", ceph.ErrCounterChanged, rank, before)
	}
	if status.FilesystemID != current.FilesystemID || before != after {
		return nil, fmt.Errorf("%w: MDS rank %d changed during purge queue read from %+v to %+v", ceph.ErrCounterChanged, rank, before, after)
	}
	sample := &MDSPurgeQueue{FilesystemID: status.FilesystemID, Daemon: before}
	if err := sample.decode(data); err != nil {
		return nil, fmt.Errorf("decode %s purge queue: %w", target, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return sample, nil
}

func (q *MDSPurgeQueue) decode(data []byte) error {
	var perf struct {
		Queue struct {
			ItemsInJournal        *uint64 `json:"pq_item_in_journal"`
			Executing             *uint64 `json:"pq_executing"`
			ExecutingOps          *uint64 `json:"pq_executing_ops"`
			Executed              *uint64 `json:"pq_executed"`
			ExecutedOps           *uint64 `json:"pq_executed_ops"`
			ExecutingHighWater    *uint64 `json:"pq_executing_high_water"`
			ExecutingOpsHighWater *uint64 `json:"pq_executing_ops_high_water"`
		} `json:"purge_queue"`
	}
	if err := json.Unmarshal(data, &perf); err != nil {
		return err
	}
	c := perf.Queue
	switch {
	case c.ItemsInJournal == nil:
		return errors.New("missing purge_queue.pq_item_in_journal")
	case c.Executing == nil:
		return errors.New("missing purge_queue.pq_executing")
	case c.ExecutingOps == nil:
		return errors.New("missing purge_queue.pq_executing_ops")
	case c.Executed == nil:
		return errors.New("missing purge_queue.pq_executed")
	}
	q.ItemsInJournal = *c.ItemsInJournal
	q.Executing = *c.Executing
	q.ExecutingOps = *c.ExecutingOps
	q.Executed = *c.Executed
	q.ExecutedOps = c.ExecutedOps
	q.ExecutingHighWater = c.ExecutingHighWater
	q.ExecutingOpsHighWater = c.ExecutingOpsHighWater
	return nil
}
