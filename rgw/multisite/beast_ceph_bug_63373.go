//go:build ceph_bug_63373

package multisite

// Reef's LazyFIFO::lazy_init holds a shard mutex across FIFO::create.
// A yielding RADOS operation there can need the same Beast workers that
// are waiting on the mutex. Keep that I/O on the calling worker.
const synchronousBeast = true
