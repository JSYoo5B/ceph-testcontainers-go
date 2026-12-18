package kernelclient

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelowner"
	"github.com/testcontainers/testcontainers-go"
)

// GateKey names a kernel client prerequisite that the helper of an rbd/krbd
// or cephfs/kernelmount fixture checks before it maps or mounts. Each value
// is the key of the ceph/preflight check of the same prerequisite:
// preflight.CheckKey(key) is that check, and preflight declares its
// CheckKeyKernel constants from these.
type GateKey string

// The prerequisites of a kernel RBD mapping and a CephFS kernel mount.
const (
	// GateRBDDriver is the rbd driver that the engine kernel registers, as a
	// module or built in: its bus in sysfs. It is the check
	// preflight.CheckKeyKernelRBDDriver.
	GateRBDDriver GateKey = "kernel.rbd.driver"
	// GateRBDControl is write access to the bus control file that the map
	// writes. It is the check preflight.CheckKeyKernelRBDControl.
	GateRBDControl GateKey = "kernel.rbd.control"
	// GateRBDDevices is a devtmpfs at the helper's /dev, where the kernel
	// creates the node of a mapping. It is the check
	// preflight.CheckKeyKernelRBDDevices.
	GateRBDDevices GateKey = "kernel.rbd.devices"
	// GateRBDPrivileges is the helper's effective CAP_SYS_ADMIN in the
	// initial user namespace, for a mapping. It is the check
	// preflight.CheckKeyKernelRBDPrivileges.
	GateRBDPrivileges GateKey = "kernel.rbd.privileges"
	// GateCephFSFilesystem is the ceph filesystem type that the engine
	// kernel registers, as a module or built in. It is the check
	// preflight.CheckKeyKernelCephFSFilesystem.
	GateCephFSFilesystem GateKey = "kernel.cephfs.filesystem"
	// GateCephFSPrivileges is the helper's effective CAP_SYS_ADMIN in the
	// initial user namespace, for a mount. It is the check
	// preflight.CheckKeyKernelCephFSPrivileges.
	GateCephFSPrivileges GateKey = "kernel.cephfs.privileges"
)

// GateState is the state of a prerequisite that the helper could not
// confirm. Each value has the text of the ceph/preflight state of the same
// meaning: preflight.State(state) is that state.
type GateState string

// The states of a prerequisite that was not confirmed.
const (
	// GateUnavailable is a prerequisite that the helper proved missing, as
	// preflight.StateUnavailable. The fixture's error is also
	// ceph.ErrEnvironmentUnavailable.
	GateUnavailable GateState = "unavailable"
	// GateUnknown is evidence that the helper could not read, as
	// preflight.StateUnknown. The fixture's error is also
	// ceph.ErrNativeFailure.
	GateUnknown GateState = "unknown"
)

// GateError describes a kernel prerequisite that the helper could not
// confirm: Key names it, State says how it ended, and Cause is the probe's
// reason, such as "unreadable".
type GateError struct {
	Key   GateKey
	State GateState
	Cause string
}

func (e *GateError) Error() string {
	return fmt.Sprintf("kernel client prerequisite %s is %s (%s)", e.Key, e.State, e.Cause)
}

// Kind is the kind of kernel client resource.
type Kind string

// The kinds of kernel client resource.
const (
	// KindRBDMapping is a kernel RBD mapping made by rbd/krbd, with the
	// filesystem mount that its record holds in filesystem mode.
	KindRBDMapping Kind = "krbd"
	// KindCephFSMount is a CephFS kernel mount made by cephfs/kernelmount.
	KindCephFSMount Kind = "cephfs"
)

// Outcome is the state of one owner record, as Inspect sees it or as Recover
// left it.
type Outcome string

// The outcomes of a record.
const (
	// OutcomeOwned is a record whose owner's helper still holds its lease:
	// the owner may still be running, slowly or paused, and nothing is
	// touched.
	OutcomeOwned Outcome = "owned"
	// OutcomeOrphaned is a record whose owner is gone while its mapping or
	// mount is present with the recorded identity: Recover releases it.
	OutcomeOrphaned Outcome = "orphaned"
	// OutcomeReleased is a resource whose absence was confirmed in the
	// kernel. Recover retires its record.
	OutcomeReleased Outcome = "released"
	// OutcomeRetained is a resource that is still present and was not
	// released: its consumers or another mount of its superblock hold it,
	// or the release failed or timed out.
	OutcomeRetained Outcome = "retained"
	// OutcomeAmbiguous is a record whose owner died before it confirmed
	// what it created while a matching resource exists whose owner cannot be
	// established (at the record's mount point, or elsewhere while that
	// point is empty), a record whose mount point holds a mount that is not
	// its intent's, or a confirmed mount that another mount covers at its
	// point or that was moved to another path of the engine daemon's mount
	// namespace.
	// Nothing destructive happens; release the resource yourself and run
	// Recover again.
	OutcomeAmbiguous Outcome = "ambiguous"
	// OutcomePending is a command that may still run in the kernel: a
	// release that did not end after it was killed, or a command that still
	// holds the engine lock.
	OutcomePending Outcome = "pending"
	// OutcomeInaccessible is a record that cannot be read or judged, or
	// whose kernel state cannot be read: the engine kernel's boot ID, the
	// RBD bus, the engine daemon's mount table or a mount namespace that may
	// hold the mount. It is never taken for an absent resource.
	OutcomeInaccessible Outcome = "inaccessible"
	// OutcomeStale is a record of an earlier boot of the engine kernel,
	// whose kernel state no longer exists. Recover retires it.
	OutcomeStale Outcome = "stale"
)

// Unresolved reports whether o refuses a new kernel mapping or mount on the
// engine until it is recovered.
//
//purpose:observation
func (o Outcome) Unresolved() bool {
	switch o {
	case OutcomeOrphaned, OutcomeRetained, OutcomeAmbiguous, OutcomePending, OutcomeInaccessible:
		return true
	}
	return false
}

// Request is what a fixture asked for. It holds no credential.
type Request struct {
	// ClusterFSID is the cluster's FSID.
	ClusterFSID string `json:"cluster_fsid"`
	// Client is the Cephx user, without client.
	Client   string `json:"client"`
	ReadOnly bool   `json:"read_only"`
	// Pool, Namespace, Image, Snapshot, ImageID and Exclusive are the RBD
	// image of a mapping.
	Pool      string `json:"pool"`
	Namespace string `json:"namespace"`
	Image     string `json:"image"`
	Snapshot  string `json:"snapshot"`
	ImageID   string `json:"image_id"`
	Exclusive bool   `json:"exclusive"`
	// Filesystem and Root are the CephFS name and directory of a mount;
	// Hostname is the host name of the mounting helper, which the MDS
	// session reports.
	Filesystem string `json:"filesystem"`
	Root       string `json:"root"`
	Hostname   string `json:"hostname"`
	// RecoverSession is the requested CephFS reconnect policy, empty for the kernel default.
	RecoverSession string `json:"recover_session,omitempty"`
	// HelperNetwork is a map or mount from the network namespace of the
	// fixture's helper instead of the engine daemon's.
	HelperNetwork bool `json:"helper_network"`
}

// RBDMapping is a kernel RBD mapping as the engine kernel's sysfs reports
// it under /sys/bus/rbd/devices.
type RBDMapping struct {
	// Device is the device ID N of /sys/bus/rbd/devices/N and /dev/rbdN.
	// It and the device numbers are reused after an unmap: ClientID and
	// ImageID tell mappings apart.
	Device      string `json:"device"`
	Path        string `json:"path"`
	ClusterFSID string `json:"cluster_fsid"`
	Pool        string `json:"pool"`
	Namespace   string `json:"namespace"`
	Image       string `json:"image"`
	ImageID     string `json:"image_id"`
	// Snapshot is "-" for the image head.
	Snapshot   string `json:"snapshot"`
	SnapshotID string `json:"snapshot_id"`
	// ClientID is the kernel client's Ceph global ID, such as client4235,
	// which the image's watcher reports.
	ClientID  string `json:"client_id"`
	Major     int    `json:"major"`
	Minor     int    `json:"minor"`
	SizeBytes int64  `json:"size_bytes"`
	ReadOnly  bool   `json:"read_only"`
}

// CephFSMount is a CephFS kernel mount as the engine daemon's mountinfo
// reports it.
type CephFSMount struct {
	// MountPoint is the directory in the engine daemon's mount namespace,
	// where Docker resolves the source of a bind mount.
	MountPoint string `json:"mount_point"`
	// MountID is the mount's ID in that namespace; IDs are reused.
	MountID string `json:"mount_id"`
	// SuperblockDevice is the major:minor of the mount's superblock, which
	// every bind of it in other namespaces shares.
	SuperblockDevice string `json:"superblock_device"`
	Type             string `json:"type"`
	// Source is the MON addresses and the mounted root.
	Source string `json:"source"`
	// Options are the superblock options without the secret.
	Options string `json:"options"`
	// ReadOnly is the mount's own access mode, from its per-mount options:
	// a read-only mount can share a writable superblock.
	ReadOnly bool `json:"read_only"`
	// Hostname is the host name that the kernel client reports in its MDS
	// session's client metadata, unique to this mount.
	Hostname string `json:"hostname"`
	// SessionID is the MDS session ID, when the fixture located it.
	SessionID uint64 `json:"session_id"`
	// SessionAddress includes the nonce of the original session.
	SessionAddress string `json:"session_address,omitempty"`
}

// RBDMount is the filesystem mount of a kernel RBD mapping that rbd/krbd
// prepares, as the engine daemon's mountinfo reports it.
type RBDMount struct {
	// MountPoint is the directory in the engine daemon's mount namespace,
	// where Docker resolves the source of a bind mount.
	MountPoint string `json:"mount_point"`
	// MountID is the mount's ID in that namespace; IDs are reused.
	MountID string `json:"mount_id"`
	// MemberDevice identifies the sole Btrfs backing mapping.
	MemberDevice string `json:"member_device,omitempty"`
	// RuntimeFSID can change across Btrfs remounts with duplicate UUIDs.
	RuntimeFSID string `json:"runtime_fsid,omitempty"`
	// Device is the mountinfo major:minor, anonymous for Btrfs.
	Device string `json:"device"`
	Type   string `json:"type"`
	// Source is the mapping's device path, such as /dev/rbd0.
	Source string `json:"source"`
	// Options are the superblock options. They do not identify the mount:
	// ext4 changes them itself, as when it grows online.
	Options string `json:"options"`
	// UUID is the filesystem UUID that the device's superblock holds.
	UUID string `json:"uuid"`
}

// Holder is a mount namespace with another mount of a mount's superblock:
// a consumer container with a bind of it, or the engine daemon's own mount
// namespace with a bind of it at another path. MountPoints are the paths of
// those mounts in that namespace.
type Holder struct {
	Namespace   string   `json:"namespace"`
	PID         int      `json:"pid"`
	Command     string   `json:"command"`
	ContainerID string   `json:"container_id"`
	MountPoints []string `json:"mount_points"`
}

// Resource is one owner record and its verdict.
type Resource struct {
	// ID is the record ID; a fixture reports it as its RecordID.
	ID   string `json:"id"`
	Kind Kind   `json:"kind"`
	// Phase is intent before the owner confirmed what it created, and
	// confirmed after.
	Phase   string  `json:"phase"`
	Boot    string  `json:"boot"`
	Created string  `json:"created"`
	Outcome Outcome `json:"outcome"`
	Detail  string  `json:"detail"`
	// Action is what Recover did: none, retired (the record of a released
	// or stale resource) or release.
	Action string `json:"action"`
	// Request describes the operation recorded by the owner.
	Request Request `json:"request"`
	// RBDMapping or CephFSMount is the confirmed identity. RBDMount is the
	// filesystem mount of an RBD mapping, while its record holds one. An
	// identity that the owner reported and that does not decode makes the
	// resource OutcomeInaccessible.
	RBDMapping  *RBDMapping  `json:"rbd_mapping"`
	CephFSMount *CephFSMount `json:"cephfs_mount"`
	RBDMount    *RBDMount    `json:"rbd_mount"`
	// RBDMountPhase is intent or confirmed for a recorded RBD filesystem
	// mount. An intent can have a candidate in RBDMount without
	// confirmation.
	RBDMountPhase string `json:"rbd_mount_phase,omitempty"`
	// Candidates are the mappings that an ambiguous RBD record may have
	// made.
	Candidates []RBDMapping `json:"candidates"`
	Holders    []Holder     `json:"holders"`
}

// Inventory is the verdict on every owner record of the engine.
type Inventory struct {
	// Boot is the boot ID of the engine kernel.
	Boot      string     `json:"boot"`
	Resources []Resource `json:"resources"`
}

// Unresolved returns the resources that refuse a new mapping or mount.
//
//purpose:observation
func (i *Inventory) Unresolved() []Resource {
	if i == nil {
		return nil
	}
	var out []Resource
	for _, r := range i.Resources {
		if r.Outcome.Unresolved() {
			out = append(out, r)
		}
	}
	return out
}

// ErrUnresolved matches the refusal of a new mapping or mount while the
// engine has unresolved resources of an owner that is gone, and the failure
// of Recover to release them. It is also ceph.ErrInvalidRequest. The
// Terminate of an rbd/krbd filesystem fixture also matches it for an RBD
// image that it keeps because it cannot tie the image to its own create or
// trash move.
var ErrUnresolved = errors.New("unresolved kernel client resources")

// ErrBusy matches a command that could not take the engine lock: another
// kernel client command holds it, and may still run in the kernel. It is
// also ceph.ErrEnvironmentUnavailable.
var ErrBusy = errors.New("a kernel client command holds the engine lock")

// UnresolvedError names the unresolved resources.
type UnresolvedError struct {
	Op        string
	Resources []Resource
}

func (e *UnresolvedError) Error() string {
	parts := make([]string, 0, len(e.Resources))
	for _, r := range e.Resources {
		var part strings.Builder
		fmt.Fprintf(&part, "%s %s %s (%s)", r.Kind, r.ID, r.Outcome, r.Detail)
		for _, h := range r.Holders {
			fmt.Fprintf(&part, " holder(namespace=%q pid=%d container=%q mounts=%q)", h.Namespace, h.PID, h.ContainerID, h.MountPoints)
		}
		parts = append(parts, part.String())
	}
	return fmt.Sprintf("%s: %v: %s; run kernelclient.Recover after the owners are gone", e.Op, ErrUnresolved, strings.Join(parts, "; "))
}

// Is matches ErrUnresolved and ceph.ErrInvalidRequest.
func (e *UnresolvedError) Is(target error) bool {
	return target == ErrUnresolved || target == ceph.ErrInvalidRequest
}

// Inspect reads every owner record on the engine that testcontainers selects
// and judges it against the engine kernel, without changing anything. It
// starts a helper container from img, which needs python3, such as the
// cluster's client image, and removes it. opts customize the helper.
//
// An unreadable inventory is not a clean one: Inspect then returns an error
// and no Inventory. A command that holds the engine lock makes Inspect fail
// with ErrBusy within its bound.
//
//purpose:observation,lifetime
func Inspect(ctx context.Context, img string, opts ...testcontainers.ContainerCustomizer) (*Inventory, error) {
	return run(ctx, "inspect kernel client resources", img, opts, 2*time.Minute, "inspect", "60")
}

// Recover releases the resources of owners that are gone: it unmounts each
// orphaned CephFS mount, then unmounts the filesystem of each orphaned
// kernel RBD mapping that has one and unmaps the mapping, after checking
// that its native identity is still the recorded one, and confirms its
// absence. Each release runs under a deadline of six times the Timeout of
// the fixture that made the resource (in whole seconds) plus 30 seconds:
// with the cluster gone the kernel client's requests fail after that
// Timeout, but a kernel RBD unmap that waits for a watch registration whose
// request was cancelled by an OSD map that left the image's header without
// an up OSD, with no later map that places it again, never ends. Bound the
// whole call with ctx. It retires the records of released and stale
// resources. It leaves owned, ambiguous, pending and inaccessible records
// and every resource without a record alone, never lazily detaches a mount,
// never forces an unmap and never kills a consumer: a mount that a consumer
// still holds and a device that is open stay retained. At the deadline the
// release command is killed and given 10 more seconds to exit; if it exits,
// the resource is read again and is released when it is gone and retained
// when it is present. One that has not exited is pending and keeps the
// engine lock, whether or not its mapping or mount is still present.
//
// It returns the Inventory of what it did, with an UnresolvedError when a
// resource stays unresolved. img and opts are those of Inspect.
//
//purpose:lifetime
func Recover(ctx context.Context, img string, opts ...testcontainers.ContainerCustomizer) (*Inventory, error) {
	inventory, err := run(ctx, "recover kernel client resources", img, opts, recoverLimit, "recover", "60")
	if err != nil {
		return inventory, err
	}
	if left := inventory.Unresolved(); len(left) > 0 {
		return inventory, &UnresolvedError{Op: "recover kernel client resources", Resources: left}
	}
	return inventory, nil
}

// recoverLimit is the backstop of one Recover; each release in it is bounded
// by its own resource's timeout.
const recoverLimit = 2 * time.Hour

func run(ctx context.Context, op, img string, opts []testcontainers.ContainerCustomizer, limit time.Duration, args ...string) (_ *Inventory, err error) {
	if img == "" {
		return nil, &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: op, Err: errors.New("a helper image is required")}
	}
	helperOpts := append(append([]testcontainers.ContainerCustomizer{}, opts...), kernelowner.HelperOptions("")...)
	helper, err := testcontainers.Run(ctx, img, helperOpts...)
	if helper != nil {
		defer func() {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
			defer cancel()
			if terminateErr := helper.Terminate(cleanup); terminateErr != nil {
				err = errors.Join(err, fmt.Errorf("%s: remove the helper: %w", op, terminateErr))
			}
		}()
	}
	if err != nil {
		return nil, &ceph.OperationError{Kind: ceph.ErrEnvironmentUnavailable, Op: op, Target: "kernel client helper", Err: err}
	}
	reply, err := kernelowner.Run(ctx, helper, op, limit, args...)
	if err != nil {
		return nil, kernelowner.Classify(ctx, op, err)
	}
	if reply.Status != kernelowner.StatusOK {
		return nil, refusal(op, reply)
	}
	return decode(reply)
}

func init() { kernelowner.SetRefusal(refusal) }

// refusal is the error of a command that was refused or failed.
func refusal(op string, reply kernelowner.Reply) error {
	var detail struct {
		Resources  []kernelowner.Verdict `json:"resources"`
		LockHolder string                `json:"lock_holder"`
	}
	_ = reply.Decode(&detail)
	switch reply.Kind {
	case "conflict":
		resources := make([]Resource, 0, len(detail.Resources))
		for _, r := range detail.Resources {
			resources = append(resources, public(r))
		}
		return &UnresolvedError{Op: op, Resources: resources}
	case "pending":
		return &ceph.OperationError{Kind: ceph.ErrEnvironmentUnavailable, Op: op, Err: fmt.Errorf("%w: %s (holder %s)", ErrBusy, reply.Message, detail.LockHolder)}
	case "unregistered", "environment":
		return &ceph.OperationError{Kind: ceph.ErrEnvironmentUnavailable, Op: op, Err: errors.New(reply.Message)}
	case "unsupported":
		return &ceph.OperationError{Kind: ceph.ErrUnsupported, Op: op, Err: errors.New(reply.Message)}
	case "invalid":
		return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: op, Err: errors.New(reply.Message)}
	}
	return &ceph.OperationError{Kind: ceph.ErrNativeFailure, Op: op, Err: errors.New(reply.Message)}
}

// public converts a record verdict that owner.py printed. A native or
// mount identity that is present and does not decode makes the resource
// inaccessible instead of leaving its identity out.
func public(r kernelowner.Verdict) Resource {
	out := Resource{ID: r.ID, Kind: Kind(r.Kind), Phase: r.Phase, Boot: r.Boot, Created: r.Created,
		Outcome: Outcome(r.Outcome), Detail: r.Detail, Action: r.Action, Request: Request(r.Spec),
		RBDMountPhase: r.MountPhase, Candidates: kernelowner.Each(r.Candidates, func(m kernelowner.Mapping) RBDMapping { return RBDMapping(m) }),
		Holders: kernelowner.Each(r.Holders, func(h kernelowner.Holder) Holder { return Holder(h) })}
	var err error
	switch out.Kind {
	case KindRBDMapping:
		var m *kernelowner.Mapping
		if m, err = kernelowner.Identity[kernelowner.Mapping](r.Native); m != nil {
			mapping := RBDMapping(*m)
			out.RBDMapping = &mapping
		}
		mount, mountErr := kernelowner.Identity[kernelowner.RBDMount](r.Mount)
		if mount != nil {
			rbdMount := RBDMount(*mount)
			out.RBDMount = &rbdMount
		}
		err = errors.Join(err, mountErr)
	case KindCephFSMount:
		var m *kernelowner.CephFSMount
		if m, err = kernelowner.Identity[kernelowner.CephFSMount](r.Native); m != nil {
			mount := CephFSMount(*m)
			out.CephFSMount = &mount
		}
	}
	if err != nil {
		out.Outcome, out.Detail = OutcomeInaccessible, fmt.Sprintf("the owner reported %s (%s) with an identity that does not decode: %v", r.Outcome, r.Detail, err)
	}
	return out
}

// decode reads the inventory of an inspect or recover command.
func decode(reply kernelowner.Reply) (*Inventory, error) {
	var raw kernelowner.Inventory
	if err := reply.Decode(&raw); err != nil {
		return nil, fmt.Errorf("decode the kernel client inventory: %w", err)
	}
	inventory := &Inventory{Boot: raw.Boot, Resources: make([]Resource, 0, len(raw.Resources))}
	for _, r := range raw.Resources {
		inventory.Resources = append(inventory.Resources, public(r))
	}
	return inventory, nil
}
