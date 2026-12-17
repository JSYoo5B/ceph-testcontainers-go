// Package mirror connects two Ceph clusters with native RBD mirroring: setup
// CLI containers, one-way pool or image mirroring in snapshot or journal mode,
// any number of rbd-mirror receiver daemons, and typed readiness observation.
//
// Run starts the fixture for two existing clusters and returns a *Container,
// which owns the receiver daemons and setup clients; its embedded container
// is the initial daemon. The pool and namespaces are prepared with the rbd
// package. CephFS snapshot mirroring is a separate
// fixture in the cephfs/mirror package; the two services share no public interface.
//
// ceph.WithStartupTimeout caps cluster operations including RBD pool preparation.
package mirror
