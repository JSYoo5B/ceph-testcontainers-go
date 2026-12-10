// Package kernelclient keeps the ownership of the kernel RBD mappings of
// rbd/krbd and the CephFS kernel mounts of cephfs/kernelmount on a Docker
// engine, and recovers the ones whose owning process is gone. See its README
// for where the records live, how an owner's death is established and what
// recovery may and may not do.
package kernelclient
