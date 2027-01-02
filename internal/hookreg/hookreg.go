// Package hookreg holds the hooks that package ceph registers for the rbd,
// cephfs and rgw packages, for the fault and override operations, for the
// diagnostics and finalize packages and for ceph/preflight, the hooks that
// package rgw registers for rgw/multisite, the snapshot hook that rbd/krbd
// registers for diagnostics and the values that cross a hook in both
// directions. It imports nothing, so ceph
// can register its hooks without importing internal/servicehook,
// internal/faulthook, internal/overridehook, ceph/internal/evidencehook or
// ceph/preflight, which import ceph and give the hooks their typed form.
// Each slot is written by one init function of the providing package and,
// except Quiet, read only through a package that imports the provider, so the
// registration completes before any reader can run.
package hookreg

// Service is set once, during the initialization of package ceph, to the
// service hooks that internal/servicehook types for the rbd, cephfs and rgw
// packages.
var Service any

// Fault is set once, during the initialization of package ceph, to the
// fault registry hooks that internal/faulthook types.
var Fault any

// Override is set once, during the initialization of package ceph, to the
// override hooks that internal/overridehook types.
var Override any

// Test is set once, during the initialization of package ceph, to the
// unit-test access seam that internal/testhelper types. It is the only link
// between test helper code and the unexported state of a cluster.
//
//testdouble:unit-seam
var Test any

// RGW is set once, during the initialization of package rgw, to the gateway
// port reservation that rgw/internal/rgwhook types for rgw/multisite.
var RGW any

// Evidence is set once, during the initialization of package ceph, to the
// cluster inventory hooks that ceph/internal/evidencehook types for the
// diagnostics and finalize packages.
var Evidence any

// Preflight is set once, during the initialization of package ceph, to the
// checks of Run that ceph/preflight repeats before a cluster exists, which
// ceph/preflight types.
var Preflight any

// Quiet is set once, during the initialization of package ceph, to the
// function that keeps the classification of a native error without its
// output. internal/clusterutil reads it. Package ceph imports clusterutil, so
// unlike the other hooks it is nil when ceph is not linked; the error then has
// no category.
var Quiet func(visible, native error) error

// DebugGeneration is one observed incarnation of an OSD, MGR or MDS, as the
// debug level target of package ceph reports it to internal/overridehook and
// as the override package hands it back for comparison with the incarnation
// that a window is bound to.
type DebugGeneration struct {
	// Owned is false when the cluster no longer owns the same daemon
	// descriptor, or has terminated.
	Owned bool
	// Identity is the container ID and start time, followed for a running
	// MDS or MGR by "/gid=<native GID>" and, for a MGR, its admin socket
	// identity.
	Identity string
	// GID is the native GID that Identity names for a running MDS or MGR. It
	// is 0 for an OSD and for an MDS or MGR that is not running or is paused.
	GID uint64
	// Running and Paused are the container states that Docker reports.
	Running, Paused bool
}

// KRBD is the fixture snapshot function registered by krbd for diagnostics.
var KRBD any
