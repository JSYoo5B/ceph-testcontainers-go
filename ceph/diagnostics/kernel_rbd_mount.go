package diagnostics

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelowner"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
)

func allowRBDMount(m kernelclient.RBDMount) *KernelRBDMount {
	return &KernelRBDMount{MountID: m.MountID, Device: m.Device, Type: m.Type, UUID: m.UUID}
}

func validRBDMount(m kernelclient.RBDMount, mapping *kernelclient.RBDMapping, recordID string) bool {
	device := m.Device
	if m.Type == "btrfs" {
		if !naming.ValidUUID(m.RuntimeFSID, naming.CanonicalUUID) || !naming.ValidUUID(m.UUID, naming.CanonicalUUID) || m.Device == "" {
			return false
		}
		device = m.MemberDevice
	}
	id, err := strconv.ParseUint(m.MountID, 10, 64)
	return m.MountPoint == kernelowner.MountDir+"/"+recordID && err == nil && id > 0 && mapping != nil && mapping.Major > 0 && mapping.Minor >= 0 &&
		device == fmt.Sprintf("%d:%d", mapping.Major, mapping.Minor) && m.Source == mapping.Path && mapping.Device != "" && mapping.Path == "/dev/rbd"+mapping.Device &&
		m.Type != "" && !strings.ContainsAny(m.Type, "/ \t\n") && (m.UUID == "" || naming.ValidUUID(m.UUID, naming.CanonicalUUID))
}

// Inspection may find a candidate for an interrupted mount. Only the
// confirmed record attests to identity. A recovery verdict does not say
// which entry, if any, is visible at the original point.
func inspectedMount(e *KernelClientEvidence, r kernelclient.Resource, live bool) {
	e.RBDMountState = KernelClientUnknown
	switch {
	case r.Outcome == kernelclient.OutcomeInaccessible:
		return
	case r.RBDMountPhase == "intent":
		if !live {
			e.RBDMountState = KernelClientUnconfirmed
		}
	case r.RBDMountPhase == "confirmed" && r.RBDMount != nil && validRBDMount(*r.RBDMount, e.RecordedRBDMapping, e.RecordID):
		e.RecordedRBDMount = allowRBDMount(*r.RBDMount)
	case r.RBDMount == nil && r.RBDMountPhase == "" && !live && r.Phase == "confirmed":
		e.RBDMountState = KernelClientRaw
	}
}

func (run *kernelRun) rbdMount(e *KernelClientEvidence, record *kernelowner.FSRecord, observed *kernelowner.FSObservation) (bool, error) {
	if record == nil {
		if observed != nil || e.RecordedRBDMount != nil {
			return false, errors.New("the mapping record lacks the expected filesystem identity")
		}
		e.RBDMountState = KernelClientRaw
		return false, nil
	}
	if record.Phase == "intent" {
		e.RBDMountState = KernelClientUnconfirmed
		return false, nil
	}
	m := kernelclient.RBDMount(record.Native)
	if record.Phase != "confirmed" || !validRBDMount(m, e.RecordedRBDMapping, e.RecordID) {
		return false, errors.New("incomplete or conflicting RBD filesystem record")
	}
	recorded := allowRBDMount(m)
	if e.RecordedRBDMount != nil && *recorded != *e.RecordedRBDMount {
		return false, errors.New("the RBD filesystem record differs from the fixture")
	}
	e.RecordedRBDMount = recorded
	// When the device has been reused or removed the owner does not read
	// mountinfo. Its mapping verdict cannot establish the mount state.
	if e.State != KernelClientPresent {
		return false, nil
	}
	if observed == nil || !sameMappingIdentity(e.RecordedRBDMapping, e.CurrentRBDMapping) {
		return false, errors.New("missing RBD filesystem observation or inconsistent mapping")
	}
	var current *kernelclient.RBDMount
	if observed.Current != nil {
		m := kernelclient.RBDMount(*observed.Current)
		current = &m
	}
	state := KernelClientState(observed.State)
	switch state {
	case KernelClientPresent, KernelClientCovered, KernelClientDisplaced:
		if current == nil || current.MountID != m.MountID || current.Device != m.Device || current.MemberDevice != m.MemberDevice || current.RuntimeFSID != m.RuntimeFSID || current.Type != m.Type || current.Source != m.Source ||
			current.UUID != "" && current.UUID != m.UUID || current.MountPoint == "" || (current.MountPoint != m.MountPoint) != (state == KernelClientDisplaced) {
			return false, errors.New("inconsistent current RBD filesystem mount")
		}
		e.CurrentRBDMount = allowRBDMount(*current)
		e.CurrentRBDMount.UUID = ""
	case KernelClientAbsent, KernelClientReplaced, KernelClientHeld:
		if current != nil || (len(observed.Holders) > 0) != (state == KernelClientHeld) {
			return false, errors.New("inconsistent RBD filesystem holders or current mount")
		}
	default:
		return false, errors.New("unknown RBD filesystem state")
	}
	e.RBDMountState = state
	return run.addHolders(e, ownerHolders(observed.Holders)), nil
}

// Match the owner's mapping identity. Size may change while mounted.
func sameMappingIdentity(a, b *kernelclient.RBDMapping) bool {
	return a != nil && b != nil && a.Device != "" && a.Device == b.Device && a.ClusterFSID != "" && a.ClusterFSID == b.ClusterFSID &&
		a.Pool != "" && a.Pool == b.Pool && a.Namespace == b.Namespace && a.Image != "" && a.Image == b.Image && a.ImageID != "" && a.ImageID == b.ImageID &&
		a.ClientID != "" && a.ClientID == b.ClientID && a.Snapshot == b.Snapshot && a.Major == b.Major && a.Minor == b.Minor
}
