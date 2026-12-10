// Package kernelmount mounts a directory of an existing CephFS filesystem of
// a fixture cluster with the engine kernel's CephFS client and hands the
// mounted tree to a separately started consumer container. It is opt-in: the
// cephfs package never mounts through the kernel. See its README for the
// privileges, the mount namespace, the engine-wide lifetime and the cleanup
// order.
package kernelmount
