package kernelowner

import (
	"bytes"
	"encoding/json"
)

// The types below are the JSON objects that owner.py reads and prints. Only
// this package names their keys: the public types of ceph/kernelclient and
// ceph/diagnostics are converted from them and have keys of their own. Spec,
// Mapping, CephFSMount, RBDMount and Holder have the fields of
// kernelclient.Request, RBDMapping, CephFSMount, RBDMount and Holder in the
// same order, so a Go conversion turns one into the other and a field that
// only one side has fails to compile.

// Spec is the request that a fixture records, as owner.py reads it.
type Spec struct {
	ClusterFSID    string `json:"fsid"`
	Client         string `json:"user"`
	ReadOnly       bool   `json:"read_only"`
	Pool           string `json:"pool"`
	Namespace      string `json:"namespace"`
	Image          string `json:"image"`
	Snapshot       string `json:"snapshot"`
	ImageID        string `json:"image_id"`
	Exclusive      bool   `json:"exclusive"`
	Filesystem     string `json:"filesystem"`
	Root           string `json:"root"`
	Hostname       string `json:"hostname"`
	RecoverSession string `json:"recover_session,omitempty"`
	HelperNetwork  bool   `json:"helper_network"`
}

// Mapping is a kernel RBD mapping as owner.py reads it from sysfs.
type Mapping struct {
	Device      string `json:"id"`
	Path        string `json:"path"`
	ClusterFSID string `json:"cluster_fsid"`
	Pool        string `json:"pool"`
	Namespace   string `json:"pool_ns"`
	Image       string `json:"name"`
	ImageID     string `json:"image_id"`
	Snapshot    string `json:"current_snap"`
	SnapshotID  string `json:"snap_id"`
	ClientID    string `json:"client_id"`
	Major       int    `json:"major"`
	Minor       int    `json:"minor"`
	SizeBytes   int64  `json:"size"`
	ReadOnly    bool   `json:"read_only"`
}

// CephFSMount is a CephFS kernel mount as owner.py reads it from the engine
// daemon's mountinfo, with the session that the fixture annotated.
type CephFSMount struct {
	MountPoint       string `json:"point"`
	MountID          string `json:"mount_id"`
	SuperblockDevice string `json:"dev"`
	Type             string `json:"fstype"`
	Source           string `json:"source"`
	Options          string `json:"options"`
	ReadOnly         bool   `json:"read_only"`
	Hostname         string `json:"hostname"`
	SessionID        uint64 `json:"session_id"`
	SessionAddress   string `json:"session_address,omitempty"`
}

// RBDMount is the filesystem mount of a kernel RBD mapping as owner.py
// reads it from the engine daemon's mountinfo.
type RBDMount struct {
	MountPoint   string `json:"point"`
	MountID      string `json:"mount_id"`
	MemberDevice string `json:"member_device,omitempty"`
	RuntimeFSID  string `json:"runtime_fsid,omitempty"`
	Device       string `json:"dev"`
	Type         string `json:"fstype"`
	Source       string `json:"source"`
	Options      string `json:"options"`
	UUID         string `json:"uuid"`
}

// Holder is another mount namespace with a mount of a superblock.
type Holder struct {
	Namespace   string   `json:"namespace"`
	PID         int      `json:"pid"`
	Command     string   `json:"command"`
	ContainerID string   `json:"container"`
	MountPoints []string `json:"points"`
}

// Verdict is one record verdict of inspect, recover or a conflict refusal,
// and the outcome of a release command (unmap, umount, fsumount), which
// sets only Outcome, Detail, Candidates and Holders.
type Verdict struct {
	ID         string          `json:"id"`
	Kind       string          `json:"kind"`
	Phase      string          `json:"phase"`
	Boot       string          `json:"boot"`
	Created    string          `json:"created"`
	Outcome    string          `json:"outcome"`
	Detail     string          `json:"detail"`
	Action     string          `json:"action"`
	Spec       Spec            `json:"spec"`
	MountPhase string          `json:"mount_phase"`
	Candidates []Mapping       `json:"candidates"`
	Holders    []Holder        `json:"holders"`
	Native     json.RawMessage `json:"native"`
	Mount      json.RawMessage `json:"mount"`
}

// Inventory is the reply of inspect and recover.
type Inventory struct {
	Boot      string    `json:"boot"`
	Resources []Verdict `json:"resources"`
}

// Observation is the reply of observe. Current is a Mapping for a kernel
// RBD record and a CephFSMount for a CephFS one. Record is nil when the
// record does not exist.
type Observation struct {
	State   string          `json:"state"`
	Current json.RawMessage `json:"current"`
	Holders []Holder        `json:"holders"`
	FS      *FSObservation  `json:"fs"`
	Record  *ObservedRecord `json:"record"`
}

// FSObservation is the filesystem mount of an observed kernel RBD record.
type FSObservation struct {
	State   string    `json:"state"`
	Current *RBDMount `json:"current"`
	Holders []Holder  `json:"holders"`
}

// ObservedRecord is the owner record that observe read. Native is a Mapping
// or a CephFSMount, as Current of the Observation.
type ObservedRecord struct {
	ID      string          `json:"id"`
	Kind    string          `json:"kind"`
	Phase   string          `json:"phase"`
	Boot    string          `json:"boot"`
	Invalid bool            `json:"invalid"`
	Spec    Spec            `json:"spec"`
	Native  json.RawMessage `json:"native"`
	FS      *FSRecord       `json:"fs"`
}

// FSRecord is the filesystem mount that a kernel RBD record holds.
type FSRecord struct {
	Phase  string   `json:"phase"`
	Native RBDMount `json:"native"`
}

// Identity decodes a native, current or mount object. A missing, null or
// empty object is no identity. An object that is present and does not decode
// is an error, never a missing identity.
func Identity[T any](raw json.RawMessage) (*T, error) {
	switch string(bytes.TrimSpace(raw)) {
	case "", "null", "{}":
		return nil, nil
	}
	var out T
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// Each converts every item with convert; none stays nil.
func Each[W, P any](items []W, convert func(W) P) []P {
	if items == nil {
		return nil
	}
	out := make([]P, 0, len(items))
	for _, item := range items {
		out = append(out, convert(item))
	}
	return out
}
