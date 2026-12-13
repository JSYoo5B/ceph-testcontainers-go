package harness

import (
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/testcontainers/testcontainers-go"
)

// ContainerHolders returns the sorted container IDs of the holders of a
// kernel client mount. A holder without a container ID is a host process in
// a mount namespace of its own, such as a systemd service with a private
// mount namespace (fstrim.service, fwupd-refresh.service) that copied every
// mount present when it started. The test did not create it, so a test that
// compares the holders with the consumers it started leaves it out.
func ContainerHolders(holders []kernelclient.Holder) []string {
	ids := make([]string, 0, len(holders))
	for _, h := range holders {
		if h.ContainerID != "" {
			ids = append(ids, h.ContainerID)
		}
	}
	slices.Sort(ids)
	return ids
}

// ContainerIDs returns the sorted IDs of containers, to compare with
// ContainerHolders.
func ContainerIDs(containers ...testcontainers.Container) []string {
	ids := make([]string, 0, len(containers))
	for _, c := range containers {
		ids = append(ids, c.GetContainerID())
	}
	slices.Sort(ids)
	return ids
}
