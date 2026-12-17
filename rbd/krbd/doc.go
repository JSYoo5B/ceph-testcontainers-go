// Package krbd maps an existing RBD image or snapshot of a fixture cluster
// through the engine kernel's RBD client and hands the block device to a
// separately started consumer container. In its filesystem mode it creates a
// fresh image, or a clone of an existing snapshot, maps it, prepares or
// keeps its ext4, Btrfs or XFS filesystem and hands the mounted tree to the consumer. It
// is opt-in: the rbd package never maps through the kernel. The mapping
// can outlive the privileged helper. Remove consumers before terminating
// the fixture and keep the cluster running until the mapping is released.
package krbd
