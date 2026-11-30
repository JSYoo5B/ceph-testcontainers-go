// Package hookreg holds the hooks that package ceph registers for the rbd,
// cephfs and rgw packages, for the fault and override operations, for the
// diagnostics and finalize packages and for ceph/preflight, and the hooks
// that package rgw registers for rgw/multisite. It imports nothing, so ceph
// can register its hooks without importing internal/servicehook,
// internal/faulthook, internal/overridehook, ceph/internal/evidencehook or
// ceph/preflight, which import ceph and give the hooks their typed form.
// Each slot is written by one init function of the providing package and
// read only through a package that imports the provider, so the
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
// port reservation that internal/rgwhook types for rgw/multisite.
var RGW any

// Evidence is set once, during the initialization of package ceph, to the
// cluster inventory hooks that ceph/internal/evidencehook types for the
// diagnostics and finalize packages.
var Evidence any

// Preflight is set once, during the initialization of package ceph, to the
// checks of Run that ceph/preflight repeats before a cluster exists, which
// ceph/preflight types.
var Preflight any
