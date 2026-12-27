// Package mirror mirrors CephFS snapshots of selected directories from a
// filesystem in one Ceph cluster to a filesystem in another, with native
// cephfs-mirror daemons: directory enrollment, peer management, MGR
// reassignment, process quiescence and typed readiness observation.
//
// Run starts the fixture for two existing clusters and returns a *Container,
// which owns the mirror daemons and coordinates the peer and directory
// operations; its embedded container is the initial daemon. Filesystems and
// data are prepared with the cephfs package. RBD mirroring is a separate fixture in the
// rbd/mirror package; the two services share no public interface.
//
// Every owned daemon scans directories at a one-second interval to shorten
// discovery delays. This fixed setting also applies to daemons added later.
//
// IsObservationGuard identifies permanent observation errors in both mirror packages.
//
// # Tracked changes
//
// AddDirectory, RemoveDirectory and RemovePeer only change Ceph's policy,
// which is enough when a test checks the effect on data. BeginDirectoryAddition,
// BeginDirectoryRemoval (then DirectoryRemoval.WaitReleased) and
// BeginPeerRemoval (then PeerRemoval.WaitDrained) return a receipt that keeps
// the original state and proves what happened, even after a lost reply. The
// receipts share these rules:
//   - Begin* returns (nil, err) when it refused during admission, before it
//     recorded a receipt. BeginDirectoryAddition also returns (nil, err) after
//     a native refusal and a successful policy readback. A present path
//     remains caller-owned. An uncertain transport outcome retains the receipt.
//   - BeginDirectoryRemoval returns (nil, err) on a permanent guard such as
//     a changed owner before dispatch when no release is pending. It drops
//     that receipt, including on retry. A retryable error keeps it.
//   - BeginPeerRemoval returns (nil, err) on any error before it sends the
//     removal of a registered peer. A retry checks the daemon cohort again.
//   - When Begin* returns a receipt with an error, call the same Begin* again
//     with the same path or peer UUID and a fresh context. The retry checks
//     Ceph before sending another request. A directory remove that was
//     sent without an acknowledged reply is never sent again, by the receipt,
//     RemoveDirectory or RebalanceDirectories: a policy that still shows the
//     path mapped does not prove that the MGR dropped it. The retry then only
//     reports the native state, and completes once the path has left the
//     policy.
//   - While a receipt is pending, the fixture refuses changes that would
//     disturb it; Daemon.Remove and Terminate are always allowed.
//   - Query errors from Status and the waits are retryable. A changed
//     identity (cluster FSID, filesystem or metadata pool ID, peer UUID,
//     daemon process or session) is a permanent guard error for the receipt.
//   - Each Begin* is bounded to two minutes, each Status to 30 seconds and
//     each wait to two minutes, or the caller's earlier deadline. Receipts own
//     no cluster, container, directory, data or cleanup.
//
// A dispatched removal can finish only while the original daemons keep running. When a
// test stops, restarts or removes them first, the receipt stays pending and
// blocks the fixture until it is acknowledged: set
// Config.OriginalProcessClientFactory, check that every daemon's
// ProcessObserverBindingStatus is bound before Begin*, remove every owned
// daemon with Daemon.Remove (Stop or a restart is not enough), then call the
// receipt's AcknowledgeProcessQuiescence and continue with RebootstrapPeer or
// AddDirectory and AddDaemon. ProcessQuiescence observes the same evidence
// read-only. An acknowledgement does not set Drained or Released and resends
// no removal; a later failed attempt does not undo an earlier acceptance, and a
// receipt that already drained or released refuses one. The observer assumes a
// trusted Docker endpoint.
package mirror
