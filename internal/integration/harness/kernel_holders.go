package harness

import (
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/testcontainers/testcontainers-go"
)

// WithoutInheritedCopies returns the holders of a kernel client mount
// without the host processes that inherited it: a holder without a
// container whose only mount point is point, the mount's own point in the
// engine daemon's mount namespace. A mount namespace cloned from the host's
// after the mount, such as that of a systemd service with a private mount
// namespace (fstrim.service, fwupd-refresh.service), starts with a copy of
// the whole mount table, the mount at its own point included. The test did
// not create it. Every other holder stays, among them the other mounts of
// the superblock in the engine daemon's namespace, which are reported
// without a container and without the mount's own point, and a holder that
// lists other points next to it: owner.py reports every point of a
// namespace in one holder, so those points are more than the inherited copy.
func WithoutInheritedCopies(holders []kernelclient.Holder, point string) []kernelclient.Holder {
	out := slices.DeleteFunc(slices.Clone(holders), func(h kernelclient.Holder) bool {
		return h.ContainerID == "" && slices.Equal(h.MountPoints, []string{point})
	})
	if len(out) == 0 {
		return nil
	}
	return out
}

// HolderContainers returns the sorted container IDs of holders, an empty
// ID for a holder without a container, to compare with ContainerIDs.
func HolderContainers(holders []kernelclient.Holder) []string {
	ids := make([]string, 0, len(holders))
	for _, h := range holders {
		ids = append(ids, h.ContainerID)
	}
	slices.Sort(ids)
	return ids
}

// ContainerIDs returns the sorted IDs of containers, to compare with
// HolderContainers.
func ContainerIDs(containers ...testcontainers.Container) []string {
	ids := make([]string, 0, len(containers))
	for _, c := range containers {
		ids = append(ids, c.GetContainerID())
	}
	slices.Sort(ids)
	return ids
}
