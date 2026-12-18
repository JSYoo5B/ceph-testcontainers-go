// Package kernelmount mounts a directory of an existing CephFS filesystem of
// a fixture cluster with the engine kernel's CephFS client and hands the
// mounted tree to a separately started consumer container. It is opt-in: the
// cephfs package never mounts through the kernel. The mount can outlive
// the privileged helper. Remove consumers before terminating the fixture
// and keep the cluster running until the mount is released.
package kernelmount
