// Package ceph provisions disposable Ceph clusters using testcontainers-go.
// It controls Ceph through container-local CLIs without linking host librados.
//
// Run starts the MON, MGR and OSD topology with cluster-wide options: daemon
// counts, OSD storage and placement, networks, pools and Messenger mode. Pool
// policies, Cephx identities and topology changes are methods of the returned
// Container and its handles. Health and other observations are methods of the
// Observer that Observe returns; configuration overrides and fault injection
// are functions of the override and fault packages.
//
// Client services live in their own packages, which add their options to the
// same Run and declare their own service types:
//
//   - github.com/JSYoo5B/ceph-testcontainers-go/rbd: RBD pools, namespaces
//     and backup.
//   - github.com/JSYoo5B/ceph-testcontainers-go/cephfs: filesystems, MDS
//     topology and subvolumes.
//   - github.com/JSYoo5B/ceph-testcontainers-go/rgw: gateways, users,
//     placement and storage classes.
//
// Each of these service packages has its own Run that starts a cluster with
// that service's defaults. Options from several of them can be passed to one
// ceph.Run to start a cluster that serves them together.
//
// Fixtures that span two existing clusters take those clusters in their own
// configuration instead; their options are not ceph.Run options:
//
//   - github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror: rbd-mirror
//     replication.
//   - github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror: CephFS
//     snapshot mirroring.
//   - github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite: RGW multisite
//     realms, zones and sync policies.
//
// Fixture configuration can also be kept in a file:
//
//   - github.com/JSYoo5B/ceph-testcontainers-go/config: decodes JSON and YAML
//     fixture files into options for ceph.Run, RGW multisite and mirror
//     fixtures.
//
// Optional features that act on a running cluster have their own packages,
// so a cluster that uses none of them imports none:
//
//   - github.com/JSYoo5B/ceph-testcontainers-go/override: reversible
//     overrides of cluster policy.
//   - github.com/JSYoo5B/ceph-testcontainers-go/fault: fault injection.
//   - github.com/JSYoo5B/ceph-testcontainers-go/fault/blockio: block I/O
//     faults of an OSD on disposable device-mapper storage.
//   - github.com/JSYoo5B/ceph-testcontainers-go/capture: packet capture.
//   - github.com/JSYoo5B/ceph-testcontainers-go/dashboard: the Ceph Dashboard
//     as a collaborator of an application that consumes its REST API.
//   - github.com/JSYoo5B/ceph-testcontainers-go/ceph/expect: evaluation of
//     captured observations against the conditions a test states.
//   - github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight: a check,
//     before a fixture starts, that the Docker engine meets its prerequisites.
//   - github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics: read-only
//     diagnostics reports, crash metadata and redaction.
//   - github.com/JSYoo5B/ceph-testcontainers-go/ceph/finalize: the ordered
//     end of a test's cluster with post-test checks, verification, a failure
//     archive and termination.
//
// These rules hold across the methods of a Container and its handles:
//
//   - Methods are bounded by the caller's context and most also by
//     WithStartupTimeout. Topology changes are serialized, and waiting for a
//     concurrent one honours the context. A call canceled while waiting returns
//     without native changes; one canceled after it sent a native command can
//     leave that command applied.
//   - An operation on one daemon, pool or Cephx identity is a method of its
//     handle (OSDContainer, DetachedOSD, MonitorContainer, ManagerContainer,
//     Pool, ClientConfig) and acts on the instance the handle names. The
//     handle of a removed, detached, replaced or deleted resource, or of a
//     terminated cluster, returns an error. Functions that create handles and
//     cluster-wide operations stay on Container.
//   - A method that creates something can return a non-nil result with an
//     error. The result identifies what was attempted and stays owned by the
//     cluster; inspect it, retry, or terminate the cluster. No method deletes
//     data to roll back a partial failure.
//   - Read methods return the native state at the moment of the call; several
//     reads are not one atomic snapshot, and health, PG statistics and usage
//     are reported asynchronously, so poll with a deadline. Several
//     observations verify the cluster's original FSID and pool IDs.
//   - Ceph has no compare-and-swap for configuration, flags, CRUSH or auth, so
//     do not change the same state with raw commands while a helper applies or
//     restores it.
//   - Temporary changes (package override, package fault and
//     ClientConfig.Revoke) return restoration handles, except the one-shot
//     fault.InjectObjectDataError. Keep a non-nil handle even with an error.
//     Use a fresh bounded context for cleanup.
//
// The module is a fixture for the integration tests of applications that use
// Ceph.
package ceph
