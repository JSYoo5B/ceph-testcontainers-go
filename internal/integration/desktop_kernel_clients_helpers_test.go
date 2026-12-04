//go:build all || integration

package integration_test

import (
	"fmt"
	"slices"
	"strings"
)

// krbdMapping is one kernel RBD device as /sys/bus/rbd/devices reports it.
type krbdMapping struct {
	ID          string `json:"id"`
	ClusterFSID string `json:"cluster_fsid"`
	Pool        string `json:"pool"`
	Namespace   string `json:"pool_ns"`
	Name        string `json:"name"`
	ImageID     string `json:"image_id"`
	Snapshot    string `json:"current_snap"`
	ClientID    string `json:"client_id"`
	Size        string `json:"size"`
	Major       string `json:"major"`
	Minor       string `json:"minor"`
}

type krbdMapResult struct {
	RC     int           `json:"rc"`
	Output string        `json:"output"`
	Error  string        `json:"error"`
	New    []krbdMapping `json:"new"`
}

// payloadResult is a write and its direct read-back, through a block device
// or a file.
type payloadResult struct {
	Written     string `json:"written"`
	Read        string `json:"read"`
	Offset      int64  `json:"offset"`
	Length      int64  `json:"length"`
	DeviceBytes int64  `json:"device_bytes"`
	Inode       uint64 `json:"inode"`
	RC          int    `json:"rc"`
	Error       string `json:"error"`
}

// kernelMount is one mountinfo entry: point, type, source and superblock
// options.
type kernelMount [4]string

// judgeKRBDMapping returns "" when map created exactly one kernel device and
// that device names the fixture's cluster, pool and image at its head.
func judgeKRBDMapping(r krbdMapResult, fsid, pool, image, imageID string) string {
	switch {
	case r.RC != 0:
		return fmt.Sprintf("rbd device map exited %d: %s", r.RC, r.Error)
	case len(r.New) != 1:
		return fmt.Sprintf("rbd device map added %d kernel devices, want 1: %+v", len(r.New), r.New)
	}
	m := r.New[0]
	switch {
	case m.ClusterFSID != fsid:
		return fmt.Sprintf("device %s belongs to cluster %q, want the fixture's %q", m.ID, m.ClusterFSID, fsid)
	case m.Pool != pool || m.Namespace != "" || m.Name != image:
		return fmt.Sprintf("device %s maps %s/%s/%s, want %s/%s", m.ID, m.Pool, m.Namespace, m.Name, pool, image)
	case m.ImageID != imageID:
		return fmt.Sprintf("device %s maps image ID %q, want %q", m.ID, m.ImageID, imageID)
	case m.Snapshot != "-":
		return fmt.Sprintf("device %s maps snapshot %q, want the image head", m.ID, m.Snapshot)
	case !strings.HasPrefix(m.ClientID, "client"):
		return fmt.Sprintf("device %s has no kernel client ID: %q", m.ID, m.ClientID)
	}
	return ""
}

// judgePayload returns "" when the bytes read back equal the bytes written
// and a device has the image's size.
func judgePayload(r payloadResult, deviceBytes int64) string {
	switch {
	case r.RC != 0:
		return fmt.Sprintf("payload command exited %d: %s", r.RC, r.Error)
	case r.Written == "" || r.Read != r.Written:
		return fmt.Sprintf("read back %q, wrote %q", r.Read, r.Written)
	case deviceBytes != 0 && r.DeviceBytes != deviceBytes:
		return fmt.Sprintf("the device has %d bytes, want the image's %d", r.DeviceBytes, deviceBytes)
	}
	return ""
}

// judgeKRBDRelease returns "" when the device of gone is no longer mapped
// and every mapping in kept is still mapped unchanged. A device ID that came
// back for another image does not count as the old mapping.
func judgeKRBDRelease(after []krbdMapping, gone *krbdMapping, kept []krbdMapping) string {
	if gone != nil && slices.Contains(after, *gone) {
		return fmt.Sprintf("device %s still maps %s/%s", gone.ID, gone.Pool, gone.Name)
	}
	for _, m := range kept {
		if !slices.Contains(after, m) {
			return fmt.Sprintf("unrelated device %s (%s/%s of cluster %s) changed or disappeared: %+v", m.ID, m.Pool, m.Name, m.ClusterFSID, after)
		}
	}
	return ""
}

// judgeKernelMount returns "" when the mount at point is a kernel CephFS
// mount of the fixture's filesystem and cluster as user, rooted at root.
func judgeKernelMount(mounts []kernelMount, point, user, filesystem, fsid, root string) string {
	i := slices.IndexFunc(mounts, func(m kernelMount) bool { return m[0] == point })
	if i < 0 {
		return fmt.Sprintf("nothing is mounted at %s: %v", point, mounts)
	}
	m := mounts[i]
	options := strings.Split(m[3], ",")
	switch {
	case m[1] != "ceph":
		return fmt.Sprintf("%s has type %q, want the kernel client's ceph", point, m[1])
	case !strings.HasSuffix(m[2], ":"+root):
		return fmt.Sprintf("%s mounts %q, want root %s", point, m[2], root)
	case !slices.Contains(options, "name="+user):
		return fmt.Sprintf("%s is not mounted as %s: %s", point, user, m[3])
	case !slices.Contains(options, "fsid="+fsid):
		return fmt.Sprintf("%s does not name the fixture's cluster %s: %s", point, fsid, m[3])
	case !slices.Contains(options, "mds_namespace="+filesystem) && !slices.Contains(options, "fs="+filesystem):
		return fmt.Sprintf("%s does not name filesystem %s: %s", point, filesystem, m[3])
	}
	return ""
}

// mdsSession is the part of an MDS session ls entry the kernel mount test
// reads.
type mdsSession struct {
	ID       uint64 `json:"id"`
	State    string `json:"state"`
	Metadata struct {
		EntityID      string `json:"entity_id"`
		Root          string `json:"root"`
		KernelVersion string `json:"kernel_version"`
		CephVersion   string `json:"ceph_version"`
	} `json:"client_metadata"`
}

// kernelSession returns the one open session of user at root that a kernel
// client opened, or a problem. A FUSE or libcephfs client reports its Ceph
// version and no kernel version.
func kernelSession(sessions []mdsSession, user, root, release string) (mdsSession, string) {
	var found []mdsSession
	for _, s := range sessions {
		if s.Metadata.EntityID == user && s.Metadata.Root == root {
			found = append(found, s)
		}
	}
	if len(found) != 1 {
		return mdsSession{}, fmt.Sprintf("%d sessions of %s at %s, want 1: %+v", len(found), user, root, sessions)
	}
	s := found[0]
	switch {
	case s.State != "open":
		return s, fmt.Sprintf("session %d of %s is %q", s.ID, user, s.State)
	case s.Metadata.CephVersion != "":
		return s, fmt.Sprintf("session %d reports Ceph %s: a userspace client", s.ID, s.Metadata.CephVersion)
	case s.Metadata.KernelVersion != release:
		return s, fmt.Sprintf("session %d reports kernel %q, want the engine's %q", s.ID, s.Metadata.KernelVersion, release)
	}
	return s, ""
}
