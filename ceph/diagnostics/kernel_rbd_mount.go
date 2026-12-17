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

type mountRecordData struct {
	Phase  string                `json:"phase"`
	Native kernelclient.RBDMount `json:"native"`
}

type mountObservation struct {
	State   KernelClientState      `json:"state"`
	Current *kernelclient.RBDMount `json:"current"`
	Holders []kernelclient.Holder  `json:"holders"`
}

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
	case r.MountPhase == "intent":
		if !live {
			e.RBDMountState = KernelClientUnconfirmed
		}
	case r.MountPhase == "confirmed" && r.Mount != nil && validRBDMount(*r.Mount, e.RecordedMapping, e.RecordID):
		e.RecordedRBDMount = allowRBDMount(*r.Mount)
	case r.Mount == nil && r.MountPhase == "" && !live && r.Phase == "confirmed":
		e.RBDMountState = KernelClientRaw
	}
}

func (run *kernelRun) rbdMount(e *KernelClientEvidence, record *mountRecordData, observed *mountObservation) (bool, error) {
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
	m := record.Native
	if record.Phase != "confirmed" || !validRBDMount(m, e.RecordedMapping, e.RecordID) {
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
	if observed == nil || !sameMappingIdentity(e.RecordedMapping, e.CurrentMapping) {
		return false, errors.New("missing RBD filesystem observation or inconsistent mapping")
	}
	current := observed.Current
	switch observed.State {
	case KernelClientPresent, KernelClientCovered, KernelClientDisplaced:
		if current == nil || current.MountID != m.MountID || current.Device != m.Device || current.MemberDevice != m.MemberDevice || current.RuntimeFSID != m.RuntimeFSID || current.Type != m.Type || current.Source != m.Source ||
			current.UUID != "" && current.UUID != m.UUID || current.MountPoint == "" || (current.MountPoint != m.MountPoint) != (observed.State == KernelClientDisplaced) {
			return false, errors.New("inconsistent current RBD filesystem mount")
		}
		e.CurrentRBDMount = allowRBDMount(*current)
		e.CurrentRBDMount.UUID = ""
	case KernelClientAbsent, KernelClientReplaced, KernelClientHeld:
		if current != nil || (len(observed.Holders) > 0) != (observed.State == KernelClientHeld) {
			return false, errors.New("inconsistent RBD filesystem holders or current mount")
		}
	default:
		return false, errors.New("unknown RBD filesystem state")
	}
	e.RBDMountState = observed.State
	return run.addHolders(e, observed.Holders), nil
}

// Match the owner's mapping identity. Size may change while mounted.
func sameMappingIdentity(a, b *kernelclient.RBDMapping) bool {
	return a != nil && b != nil && a.Device != "" && a.Device == b.Device && a.ClusterFSID != "" && a.ClusterFSID == b.ClusterFSID &&
		a.Pool != "" && a.Pool == b.Pool && a.Namespace == b.Namespace && a.Image != "" && a.Image == b.Image && a.ImageID != "" && a.ImageID == b.ImageID &&
		a.ClientID != "" && a.ClientID == b.ClientID && a.Snapshot == b.Snapshot && a.Major == b.Major && a.Minor == b.Minor
}
