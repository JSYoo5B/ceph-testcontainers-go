// Package krbd maps an existing RBD image or snapshot of a fixture cluster
// through the engine kernel's RBD client and hands the block device to a
// separately started consumer container. It is opt-in: the rbd package never
// maps through the kernel. See its README for the privileges, the device's
// engine-wide lifetime and the cleanup order.
package krbd
