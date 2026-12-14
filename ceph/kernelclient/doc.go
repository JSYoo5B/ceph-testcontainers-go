// Package kernelclient keeps the ownership of the kernel RBD mappings of
// rbd/krbd and the CephFS kernel mounts of cephfs/kernelmount on a Docker
// engine. Inspect compares owner records with kernel state. Recover leaves
// live owners, held resources and uncertain matches alone.
package kernelclient
