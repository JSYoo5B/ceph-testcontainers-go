package diagnostics

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidence"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/kernelmount"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/session"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
)

// KernelClientConfig bounds CollectKernelClients. Zero fields select a two
// minute total timeout, 30 seconds per observation, 64 KiB per text and 32
// items per list (holders, watchers, locks, sessions). RedactValues removes
// additional opaque secrets, as in Config.
//
// InspectionImage, when set, adds the verdict of kernelclient.Inspect on each
// target's owner record: it starts one short-lived helper container from that
// image, which needs python3 (such as the cluster's client image), judges the
// records without changing anything and removes the helper. It is the only
// source of a target whose fixture's helper is gone and of a target that
// names a record without a live handle; without it, such a target reports
// its owner record as unavailable.
//
// The limits are 5 minutes total, 1 second to 2 minutes per observation,
// 1 MiB per text, 256 items per list, 64 targets and 128 redaction values of
// up to 4096 bytes; invalid limits are refused before collection, without a
// report.
type KernelClientConfig struct {
	Timeout          time.Duration
	OperationTimeout time.Duration
	MaxOutputBytes   int
	MaxItems         int
	InspectionImage  string
	RedactValues     []string
}

// KernelClientTarget explicitly selects one kernel client resource for
// CollectKernelClients. Set exactly one of RBDMapping (a kernel RBD mapping
// fixture), CephFSMount (a CephFS kernel mount fixture) and RecordID (the
// owner record of a fixture whose handle the test no longer has, which only
// the inspection of KernelClientConfig.InspectionImage reports). Name labels
// the target in the report, at most 128 bytes without control characters;
// empty selects the record ID. A target that selects nothing, several resources or
// a record that another target already selected is reported as such, with
// nothing collected for it.
type KernelClientTarget struct {
	Name        string
	RBDMapping  *krbd.Container
	CephFSMount *kernelmount.Container
	RecordID    string
}

// KernelClientState is what the engine kernel showed of a target's resource
// when its fixture's helper read the owner record.
type KernelClientState string

// The states of a kernel client resource.
const (
	// KernelClientRaw means the mapping record has no filesystem mount.
	KernelClientRaw KernelClientState = "raw"
	// KernelClientPresent is the recorded mapping or mount with its whole
	// recorded identity; a mount's Holders are the other mounts of its
	// superblock.
	KernelClientPresent KernelClientState = "present"
	// KernelClientCovered is a recorded mount that another mount covers at
	// its point.
	KernelClientCovered KernelClientState = "covered"
	// KernelClientDisplaced is a recorded mount that was moved to another
	// path of the engine daemon's mount namespace.
	KernelClientDisplaced KernelClientState = "displaced"
	// KernelClientHeld is a mount that is gone from its point while other
	// mounts of its superblock, its Holders, remain.
	KernelClientHeld KernelClientState = "held"
	// KernelClientReplaced is a device number that now maps another image or
	// client instance, or a point that now holds another mount: the current
	// one is reported, and it is not the recorded resource.
	KernelClientReplaced KernelClientState = "replaced"
	// KernelClientAbsent is a confirmed absence of the recorded resource
	// while its owner record still exists.
	KernelClientAbsent KernelClientState = "absent"
	// KernelClientUnrecorded is an engine without the owner record: it was
	// retired, which happens after a confirmed release, or never written.
	// It does not say that this collection saw a release.
	KernelClientUnrecorded KernelClientState = "unrecorded"
	// KernelClientUnconfirmed is a record whose map or mount was never
	// confirmed: whether it exists is not established.
	KernelClientUnconfirmed KernelClientState = "unconfirmed"
	// KernelClientPending is a record that could not be read because another
	// kernel client command holds the engine lock and may still be changing
	// the kernel.
	KernelClientPending KernelClientState = "pending"
	// KernelClientUnknown is a resource that was not observed: its helper is
	// gone or stopped, or the read failed. It is never taken for an absence.
	KernelClientUnknown KernelClientState = "unknown"
)

// KernelObservationStatus says how one observation of CollectKernelClients
// ended.
type KernelObservationStatus string

// The statuses of an observation.
const (
	// KernelObserved is an observation that read its source.
	KernelObserved KernelObservationStatus = "observed"
	// KernelUnavailable is an observation whose source is gone or not
	// established, such as a removed helper, an unknown identity or another
	// cluster; nothing was read and nothing is concluded from it.
	KernelUnavailable KernelObservationStatus = "unavailable"
	// KernelFailed is an observation whose read failed, was refused, timed
	// out or was cancelled; nothing is concluded from it.
	KernelFailed KernelObservationStatus = "failed"
	// KernelUnsettled is an observation that was cancelled or timed out
	// while its command in a container could not be confirmed as stopped: it
	// may still run.
	KernelUnsettled KernelObservationStatus = "unsettled"
)

// KernelObservation records one observation and how it ended. Each has its
// own time: observations are not an atomic snapshot of the engine or the
// cluster. Truncated marks a list cut at MaxItems, or a text cut or left out
// at MaxOutputBytes: free text is cut, a value that identifies a native
// resource is omitted whole, and the target or report observation names it.
//
// Source names what was read. The report's observations come in this order:
//
//   - cluster-secrets: the cluster's inventory of the secrets that redaction
//     masks. A failed read leaves the report incomplete.
//   - engine: the Docker engine's kernel version, architecture and server
//     version.
//   - cluster-fsid: the cluster's FSID.
//   - inspection: the verdicts of kernelclient.Inspect, only with
//     InspectionImage.
//   - report: a gap note on the report's own fields.
//
// A target's observations come in this order:
//
//   - target: the refusal of a target that selects nothing or several
//     resources, has an invalid name or record ID, or names a record that
//     another target selected. A refused target has no other observation
//     but a gap note. For a valid mapping, target can also report that the
//     fixture identity could not be read. Independent observations continue.
//   - helper: the Docker state of the fixture's helper, only for a target
//     with a fixture handle.
//   - owner-record: the owner record and the engine kernel's view of it,
//     through the helper's owner command, only for a target with a fixture
//     handle.
//   - inspection: the inspection's verdict on the record, only when it is
//     missing or failed, names another kind, or its holder list was cut.
//   - rbd-clients for a mapping, the watchers and locks of its image, or
//     mds-sessions for a CephFS mount, the MDS sessions of its filesystem.
//   - target: a gap note on the target's fields.
//
// A gap note is an observation with Status KernelObserved whose Error names
// the fields that were cut at MaxOutputBytes or omitted, whole, for their
// length or because they hold a redacted value. It is Truncated unless it
// names only redacted values. It records no failed read, so find failures by
// Status, not by a non-empty Error.
type KernelObservation struct {
	Source     string                  `json:"source"`
	Status     KernelObservationStatus `json:"status"`
	StartedAt  time.Time               `json:"started_at"`
	FinishedAt time.Time               `json:"finished_at"`
	Error      string                  `json:"error,omitempty"`
	Truncated  bool                    `json:"truncated,omitempty"`
}

// KernelEngine is the scope of the kernel client resources: the Docker engine
// that runs the fixtures' helpers, whose kernel holds the mappings and
// mounts. Boot is the engine kernel's boot ID that the inspection read.
type KernelEngine struct {
	KernelVersion string `json:"kernel_version,omitempty"`
	Architecture  string `json:"architecture,omitempty"`
	ServerVersion string `json:"server_version,omitempty"`
	Boot          string `json:"boot,omitempty"`
}

// KernelCephFSMount is the allowlisted identity of a CephFS kernel mount: the
// mount type, its point in the engine daemon's mount namespace (under the
// fixtures' own directory), its mount ID and superblock device, its access
// mode, and the host name and MDS session ID the fixture recorded. The mount
// source and options are not kept.
type KernelCephFSMount struct {
	MountPoint       string `json:"mount_point"`
	MountID          string `json:"mount_id"`
	SuperblockDevice string `json:"superblock_device"`
	Type             string `json:"type"`
	ReadOnly         bool   `json:"read_only"`
	Hostname         string `json:"hostname,omitempty"`
	SessionID        uint64 `json:"session_id,omitempty"`
}

// KernelHolder is another mount namespace with a mount of a kernel
// mount's superblock: its process, container and MountPointCount, the
// number of its mount points. The paths are not kept.
type KernelHolder struct {
	Namespace       string `json:"namespace"`
	PID             int    `json:"pid"`
	Command         string `json:"command"`
	ContainerID     string `json:"container_id,omitempty"`
	MountPointCount int    `json:"mount_point_count"`
}

// KernelRecordVerdict is the judgement of kernelclient.Inspect on a target's
// owner record, as kernelclient.Recover would act on it.
type KernelRecordVerdict struct {
	Outcome kernelclient.Outcome `json:"outcome"`
	Detail  string               `json:"detail,omitempty"`
}

// KernelRBDMount identifies a filesystem mount on the selected mapping.
// Device is the block device major:minor. Only the recorded identity has
// a UUID because mountinfo cannot verify a superblock UUID.
type KernelRBDMount struct {
	MountID string `json:"mount_id"`
	Device  string `json:"device"`
	Type    string `json:"type"`
	UUID    string `json:"uuid,omitempty"`
}

// KernelClientEvidence is what CollectKernelClients found for one target.
//
// Request, Phase and Boot come from the owner record. RecordedRBDMapping and
// RecordedCephFSMount are the identity the fixture confirmed;
// CurrentRBDMapping and CurrentCephFSMount are what the engine kernel shows
// now at the recorded device or mount point, which is another resource when
// State is KernelClientReplaced. Watchers and Locks are those of the
// mapping's kernel client on its image, and Sessions the MDS sessions that
// report the mount's host name; the other clients are only counted. Verdict
// is set when the inspection read the record.
//
// Complete means that every observation of the target read its source
// without truncation; it says nothing about the health of the cluster, the
// durability of the application's data or whether a release succeeded.
type KernelClientEvidence struct {
	Name               string                   `json:"name"`
	Kind               kernelclient.Kind        `json:"kind,omitempty"`
	RecordID           string                   `json:"record_id,omitempty"`
	HelperID           string                   `json:"helper_id,omitempty"`
	State              KernelClientState        `json:"state"`
	Phase              string                   `json:"phase,omitempty"`
	Boot               string                   `json:"boot,omitempty"`
	Request            *kernelclient.Request    `json:"request,omitempty"`
	RecordedRBDMapping *kernelclient.RBDMapping `json:"recorded_rbd_mapping,omitempty"`
	CurrentRBDMapping  *kernelclient.RBDMapping `json:"current_rbd_mapping,omitempty"`
	// RBDMountState describes the filesystem separately from the mapping's
	// State. A record alone supplies no current mountinfo. Holders lists
	// other mount counts by namespace for either kind of filesystem.
	RBDMountState       KernelClientState    `json:"rbd_mount_state,omitempty"`
	RecordedRBDMount    *KernelRBDMount      `json:"recorded_rbd_mount,omitempty"`
	CurrentRBDMount     *KernelRBDMount      `json:"current_rbd_mount,omitempty"`
	RecordedCephFSMount *KernelCephFSMount   `json:"recorded_cephfs_mount,omitempty"`
	CurrentCephFSMount  *KernelCephFSMount   `json:"current_cephfs_mount,omitempty"`
	Holders             []KernelHolder       `json:"holders,omitempty"`
	Watchers            []rbd.ImageWatcher   `json:"watchers,omitempty"`
	Locks               []rbd.ImageLock      `json:"locks,omitempty"`
	OtherWatchers       int                  `json:"other_watchers,omitempty"`
	OtherLocks          int                  `json:"other_locks,omitempty"`
	Sessions            []session.Session    `json:"sessions,omitempty"`
	OtherSessions       int                  `json:"other_sessions,omitempty"`
	Verdict             *KernelRecordVerdict `json:"verdict,omitempty"`
	Observations        []KernelObservation  `json:"observations"`
	Complete            bool                 `json:"complete"`
}

// KernelClientReport is an independent, JSON-serializable report of the
// selected kernel client resources. Observations are those of the cluster's
// secrets, the engine, the cluster's FSID and the inspection, with a gap note
// (see KernelObservation); each target has its own. Complete means
// that every observation succeeded without truncation, not that a resource
// is healthy, that the application's data is durable or that a cleanup
// succeeded.
type KernelClientReport struct {
	SchemaVersion int                    `json:"schema_version"`
	StartedAt     time.Time              `json:"started_at"`
	FinishedAt    time.Time              `json:"finished_at"`
	Complete      bool                   `json:"complete"`
	Engine        KernelEngine           `json:"engine"`
	ClusterFSID   string                 `json:"cluster_fsid,omitempty"`
	Observations  []KernelObservation    `json:"observations"`
	Targets       []KernelClientEvidence `json:"targets"`
}

// CollectKernelClients collects bounded, read-only evidence of the selected
// kernel RBD mappings, their filesystem mounts and CephFS kernel mounts of cluster, for a failed test
// to keep before it releases them. Only the targets are reported: no other
// mapping, mount or record of the engine, and no other client.
//
// It reads, in this order: the cluster's secrets for redaction, the Docker
// engine's kernel version and architecture, the cluster's FSID and, with
// InspectionImage, the verdict of kernelclient.Inspect on every owner record
// of the engine, of which only the targets' are kept. Then, target by target
// in the given order: the Docker
// state of the fixture's helper, the owner record and the kernel's view of
// it through the helper's owner command (as the fixture's Observe does, under
// the engine lock), and the server's view: the image's watchers and locks
// through rbd.ImageClients, or the filesystem's MDS sessions through
// session.List.
//
// Collection changes nothing: it maps, mounts, unmaps, unmounts, retires,
// recovers, loads, starts, stops and restarts nothing, and performs no I/O
// on a device or a mount. A fixture whose helper is gone or stopped reports
// that the helper and its owner record are unavailable and its state
// unknown, never released. Individual failures return both the report and an
// aggregate error; truncation alone is not an error. A canceled caller needs
// a fresh context. Known cluster secrets, RedactValues and recognized secret
// patterns are masked in every text, and mount sources and options, keyrings,
// environment variables and other hosts' paths are never collected.
//
// An invalid configuration, a nil cluster or more than 64 targets is refused
// with an error that matches ceph.ErrInvalidRequest, without a report.
//
//purpose:observation,evidence
func CollectKernelClients(ctx context.Context, cluster *ceph.Container, targets []KernelClientTarget, config KernelClientConfig) (*KernelClientReport, error) {
	config, err := normalizeKernelClientConfig(config, len(targets))
	if err != nil {
		return nil, err
	}
	if cluster == nil {
		return nil, invalid(errors.New("the Ceph cluster is nil"))
	}
	ctx, cancel := context.WithTimeout(ctx, config.Timeout)
	defer cancel()
	sources := newNativeKernelSources(ctx, cluster)
	defer sources.close()
	return collectKernelClients(ctx, config, slices.Clone(targets), sources)
}

func normalizeKernelClientConfig(config KernelClientConfig, targets int) (KernelClientConfig, error) {
	normalized, err := evidence.NormalizeKernelClientConfig(evidence.KernelClientConfig(config))
	if err != nil {
		return config, invalid(err)
	}
	if targets > evidence.MaxKernelClientTargets {
		return config, invalid(fmt.Errorf("%d kernel client targets, at most %d", targets, evidence.MaxKernelClientTargets))
	}
	return KernelClientConfig(normalized), nil
}
