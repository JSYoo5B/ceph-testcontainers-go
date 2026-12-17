// Package rbd prepares RBD server fixtures in disposable Ceph clusters:
// initialized image pools, namespaces, full or incremental backup transport
// and the immutable object cache daemon in a client container. ImageClients
// observes which clients watch an image and hold its locks. Mirroring
// between two clusters is in the rbd/mirror package.
//
// Run creates one initialized RBD pool named rbd by default. WithPools
// replaces that selection, and an explicitly empty selection starts the
// cluster without provisioning an RBD pool. InitPool prepares an existing
// pool on a cluster created by ceph.Run or another service package's Run.
//
// ceph.WithStartupTimeout caps cluster operations including InitPool, CreateNamespace and ImageClients.
package rbd
