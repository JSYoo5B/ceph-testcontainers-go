package harness

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mgrcommand"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
)

// capabilityID names one behaviour that differs between Ceph releases. It is
// also the Capability of the classified refusal the fixture
// returns where the behaviour is missing.
type capabilityID string

const (
	// CapabilityRGWUpdateThumbprint permits rotation without recreating the provider.
	CapabilityRGWUpdateThumbprint capabilityID = "RGW UpdateOpenIDConnectProviderThumbprint"
	// CapabilityManagerDenialWithMethods selects the debug_monc format with an allowed_methods suffix.
	CapabilityManagerDenialWithMethods capabilityID = "MonClient denial lists allowed methods"

	CapabilityBlueFSReservedLabels capabilityID = "BlueFS perf totals exclude device labels"
	CapabilityLargeWAL             capabilityID = "BlueStore large default WAL allocation"
	CapabilityBlueFSHexExpansion   capabilityID = "BlueFS hexadecimal expansion report"
	// CapabilityBlueFSSpilloverAlert raises BLUEFS_SPILLOVER. BlueStore of
	// Quincy before 17.2.7 reports the alert but never sets it.
	CapabilityBlueFSSpilloverAlert capabilityID = "BlueStore sets the BlueFS spillover alert"
	// CapabilityMClockRecoveryBytes charges a recovery operation the size of
	// its objects. Quincy before 17.2.7 charges a fixed 20 MiB each.
	CapabilityMClockRecoveryBytes capabilityID = "mClock charges recovery by object size"
	CapabilityMONProcessAge       capabilityID = "MON uptime requires process age"
	CapabilityHeldReconnect       capabilityID = "default held reconnect probe"
	CapabilityServerReef          capabilityID = "SERVER_REEF"
	CapabilityServerSquid         capabilityID = "SERVER_SQUID"

	// CapabilityStretchWeightWarning selects the OSDMap health check for
	// unequal stretch buckets, added in Quincy 17.2.8 and Reef 18.2.1.
	CapabilityStretchWeightWarning capabilityID = "stretch mode bucket weight warning"

	// CapabilityMONRankRemoval applies the removal of a MON to the connection
	// scores once, which Quincy does from 17.2.6 on. Older MONs keep the removed
	// rank in the monmap and shift their own score rank again on every later
	// epoch. A connectivity election can then repeat without end.
	CapabilityMONRankRemoval capabilityID = "MON connection scores after a rank removal"

	// CapabilityBlocklistRange blocklists a CIDR range of client addresses,
	// which Quincy has from 17.2.1 on. The 17.2.0 MON refuses the command and
	// lists exact entries only.
	CapabilityBlocklistRange capabilityID = "osd blocklist range"

	// CapabilityPGUpmapPrimary selects a PG primary through the MON.
	CapabilityPGUpmapPrimary capabilityID = "osd pg-upmap-primary"

	// CapabilityKeyRotation creates a pending key that the MONs accept beside
	// the current one, which Quincy has from 17.2.6 on.
	CapabilityKeyRotation capabilityID = "auth get-or-create-pending"
	// CapabilityFSVolumeInfo reports the pending subvolume deletions, which
	// Quincy has from 17.2.4 on.
	CapabilityFSVolumeInfo capabilityID = "fs volume info"

	// CapabilityPGLog exposes individual operations in the live primary PG log.
	// EC tests read a detached shard on Quincy after proving online refusal.
	CapabilityPGLog capabilityID = "pg log"

	// CapabilityRBDNamespaceMapping maps a mirrored RBD namespace to another
	// name. Ceph 19 lacks this in rbd-mirror, cls_rbd and librbd.
	CapabilityRBDNamespaceMapping capabilityID = "RBD remote namespace mapping"
	// CapabilityRBDReadOnlyPoolMetadata is an OSD profile rbd-read-only that
	// lets a namespace-scoped client list the pool's RBD metadata, which
	// librbd does on every image open. Quincy before 17.2.7 denies it.
	CapabilityRBDReadOnlyPoolMetadata capabilityID = "profile rbd-read-only lists pool metadata"
	// CapabilityRBDMirrorLastSnapshotBytes is the size of the last snapshot
	// copy in an image's mirror status (Quincy 17.2.6). An older rbd-mirror
	// reports only the mean of the last two copies, bytes_per_snapshot.
	CapabilityRBDMirrorLastSnapshotBytes capabilityID = "rbd-mirror last_snapshot_bytes"
	// CapabilityMessengerDump is the daemon command "messenger dump" (Ceph
	// 20). Without it the native probes prove encryption from secure-only
	// service modes and client debug_ms READY lines instead.
	CapabilityMessengerDump capabilityID = "messenger dump"
	// CapabilityRGWDecimalTransactionID identifies releases with RGW transaction instance in decimal.
	CapabilityRGWDecimalTransactionID capabilityID = "RGW transaction instance in decimal"
	// CapabilityRGWObjectManifest identifies releases with radosgw-admin object manifest.
	CapabilityRGWObjectManifest capabilityID = "radosgw-admin object manifest"
	// CapabilityRGWPolicyDeleteNoContent identifies releases where RGW DeleteBucketPolicy returns 204.
	CapabilityRGWPolicyDeleteNoContent capabilityID = "RGW DeleteBucketPolicy returns 204"
	// CapabilityRGWOIDCProviderRole selects a scoped IAM role when the
	// gateway does not recognize the dedicated oidc-provider capability.
	CapabilityRGWOIDCProviderRole capabilityID = "RGW OIDC provider management via scoped role"
	// CapabilityRGWSTSOutageAccessDenied identifies the STS response when
	// RGW cannot fetch the issuer discovery document.
	CapabilityRGWSTSOutageAccessDenied capabilityID = "STS returns AccessDenied during provider outage"
	// CapabilityRGWThumbprintSelection identifies gateways that select a
	// signing certificate from multiple published keys by thumbprint.
	CapabilityRGWThumbprintSelection capabilityID = "RGW signing key selection by registered thumbprint"
	// CapabilityRGWAccounts selects native account creation.
	CapabilityRGWAccounts capabilityID = "RGW accounts"
	// CapabilityRGWOwnerTranslation selects replacement of the source ACL.
	CapabilityRGWOwnerTranslation capabilityID = "RGW sync destination owner translation"
	// CapabilityRGWTopicTransportMessage reports the reason for refusing
	// cleartext endpoint credentials in the CreateTopic error response.
	CapabilityRGWTopicTransportMessage capabilityID = "RGW CreateTopic secure transport error message"
	// CapabilityRGWTopicInvalidArgument selects the S3 error code for
	// invalid topic arguments. Quincy retains the IAM handler's error map.
	CapabilityRGWTopicInvalidArgument capabilityID = "RGW CreateTopic returns InvalidArgument"
	// CapabilityRGWNotificationCleartext permits opting in to sending
	// endpoint credentials over HTTP.
	CapabilityRGWNotificationCleartext capabilityID = "rgw_allow_notification_secrets_in_cleartext"
	// CapabilityRGWQueue selects the persistent queue reader.
	CapabilityRGWQueue capabilityID = "persistent topic queue statistics"
	// CapabilityRGWPending selects topic dump for pending notification samples,
	// which Reef has from 18.2.5 on.
	CapabilityRGWPending capabilityID = "persistent topic pending entries before Reef 18.2.5"
	// CapabilityRGWRoleTrustPolicyModify is the radosgw-admin command
	// role-trust-policy modify (Quincy 17.2.8). Older builds name the same
	// operation role modify.
	CapabilityRGWRoleTrustPolicyModify capabilityID = "radosgw-admin role-trust-policy modify"
	// CapabilityRGWSSES3Vault is SSE-S3 with Vault, whose
	// rgw_crypt_sse_s3_* options Quincy has from 17.2.4 on. An older MON
	// refuses to set them.
	CapabilityRGWSSES3Vault capabilityID = "rgw_crypt_sse_s3_backend"
	// CapabilityRGWAccountUserModePipe is an RGW account principal in a
	// user-mode sync pipe. Ceph 19 matches ACL grants by user ID only, so
	// fetching an account-owned object fails with EPERM.
	CapabilityRGWAccountUserModePipe capabilityID = "RGW account principals in user-mode sync pipes"
	// CapabilityRGWPlacementInlineData is the zone placement setting that
	// separates object heads and data (Quincy 17.2.6). Older patches always
	// inline.
	CapabilityRGWPlacementInlineData capabilityID = "RGW placement inline data"
	// CapabilityRGWUserRateLimit is a user-scope RGW rate-limit policy that
	// the gateway applies to requests the user's S3 keys sign. Ceph 19
	// stores the policy and never applies it.
	CapabilityRGWUserRateLimit capabilityID = "RGW user-scope rate limits"
	// CapabilityAlertsRecipientList is a comma-separated
	// mgr/alerts/smtp_destination split by the module before sendmail.
	// On Quincy, Reef and Squid the MGR image's Python parser formats
	// the unsplit string as a single envelope recipient.
	CapabilityAlertsRecipientList capabilityID = "mgr/alerts/smtp_destination recipient lists"
	// CapabilityCephFSStandbyIsolation prevents cross-filesystem standby takeover.
	CapabilityCephFSStandbyIsolation capabilityID = "refuse_standby_for_another_fs"
	// CapabilityCephFSSessionRefusal is the MDSMap flag that refuses new
	// client sessions. Quincy has no such flag.
	CapabilityCephFSSessionRefusal capabilityID = "fs set refuse_client_session"
	// CapabilityCephFSQuiesce coordinates a native writer barrier.
	CapabilityCephFSQuiesce capabilityID = "fs quiesce"
	// CapabilityCephFSMkdirNotDir is the errno for mkdir below the recipe's non-executable file.
	CapabilityCephFSMkdirNotDir capabilityID = "CephFS mkdir under mode 0640 file returns ENOTDIR"
	// CapabilityCephFSCloneNoWait selects whether busy clone workers
	// refuse new jobs. Older volumes modules always queue them.
	CapabilityCephFSCloneNoWait capabilityID = "mgr/volumes/snapshot_clone_no_wait"
	// CapabilityCephFSPausePurging is the volumes module option
	// mgr/volumes/pause_purging, which holds the subvolume purge queue
	// (Reef 18.2.8 and Squid 19.2.5 or later). Without it, setting the option is refused.
	CapabilityCephFSPausePurging capabilityID = "mgr/volumes/pause_purging"
	// CapabilityCephFSGroupInfo is the volumes module of Quincy 17.2.4 or
	// later: it reports a subvolume group's metadata and names a snapshot's
	// pending clones. One module change added both.
	CapabilityCephFSGroupInfo capabilityID = "fs subvolumegroup info"
	// CapabilityCephFSCustomMetadata is the custom metadata of subvolumes
	// and their snapshots, which Quincy has from 17.2.1 on.
	CapabilityCephFSCustomMetadata capabilityID = "fs subvolume metadata"
	// CapabilityCephFSCloneFailure is the errno and message in the status
	// of a failed clone. Quincy 17.2.0 reports only the failed state.
	CapabilityCephFSCloneFailure capabilityID = "clone failure details"
	// CapabilityCephFSScheduleMonths is a snap_schedule module that reads m
	// as minutes and M as months. An older one swaps them and has no repeat
	// in months or years.
	CapabilityCephFSScheduleMonths capabilityID = "snap-schedule repeat in months or years"
	// CapabilityCephFSMirrorSnapshotBytes is the per-snapshot byte count
	// in peer status. Older daemons keep only the cumulative peer counter.
	CapabilityCephFSMirrorSnapshotBytes capabilityID = "cephfs-mirror last_synced_snap.sync_bytes"
	// CapabilityCephFSMirrorRootMode is a cephfs-mirror daemon that copies the
	// mode of a mirrored directory itself (Quincy 17.2.7, Reef 18.2.1). An
	// older one creates the destination directory with mode 0755 and only
	// copies the modes of the entries below it.
	CapabilityCephFSMirrorRootMode capabilityID = "cephfs-mirror copies the mirrored directory's mode"
	// CapabilityCounterSchema is the admin socket command "counter schema"
	// (Ceph 18). A daemon without it has no labeled counters. The Quincy
	// cephfs-mirror keeps no mirror counters under another command.
	CapabilityCounterSchema capabilityID = "counter schema"
	// CapabilityCephFSMirrorPeerCounters is the per-peer counter group of
	// cephfs-mirror, added in Reef 18.2.4. Earlier Reef daemons have the
	// counter schema command without it.
	CapabilityCephFSMirrorPeerCounters capabilityID = "cephfs-mirror per-peer counters"
)

// capabilityRole is the part of a cluster that decides whether it has a
// capability, by the release it runs itself.
type capabilityRole string

const (
	// roleActiveManager is the active MGR, whose modules implement the
	// commands for CephFS volumes, subvolumes and snapshot schedules.
	roleActiveManager capabilityRole = "active MGR"
	// roleGateway is the running radosgw of the cluster's gateways.
	roleGateway capabilityRole = "RGW gateway"
	// roleClient is the toolkit that runs rbd, rados and ceph.
	roleClient capabilityRole = "client toolkit"
)

// releaseCapability is one row of the shared expectation table. A contract
// selects its expectation for the fixture in front of it from its row, never
// from a release prefix of its own.
type releaseCapability struct {
	ID capabilityID
	// Role decides the row in a cluster whose roles run several releases.
	// Empty means that nobody has determined it: such a row needs a cluster
	// of one release.
	Role capabilityRole
	// Detect probes the target that runs the operation. A row with a probe
	// never looks at the release, so a patched image is classified by what
	// it actually has.
	Detect func(t *testing.T, ctx context.Context, cluster *ceph.Container) bool
	// Releases classifies the rows that no tool reveals, and the rows whose
	// fixture detection the contract must not trust to set its own
	// expectation, by major release.
	// Every supported release is listed; a release that is not is an
	// explicit failure of the test configuration, not a guess.
	Releases map[int]bool
	// Observed lists individual builds without inferring a release threshold.
	Observed observedBuilds
	// FirstPatch narrows a supported major release of Releases to its
	// stable patches from FirstPatch[major] on (major.2.FirstPatch[major]).
	FirstPatch map[int]int
	// refusal is the text of the classified error the fixture returns where
	// the capability is missing. Empty when the fixture does not refuse and
	// the contract proves the behaviour another way.
	refusal     string
	refusalKind error // Defaults to ceph.ErrUnsupported.
}

// observedBuilds holds the expectation of individual builds. A build that is
// not listed has none.
type observedBuilds map[string]bool

// reefRange lists every stable Reef patch and expects the capability on first
// to last. 18.2.3 was retagged as 18.2.4 before release. Some capabilities
// arrived or left within the series, so a row takes its range from the source
// or a native run of those patches.
func reefRange(first, last int) observedBuilds {
	builds := observedBuilds{}
	for _, patch := range []int{0, 1, 2, 4, 5, 6, 7, 8} {
		builds["18.2."+strconv.Itoa(patch)] = first <= patch && patch <= last
	}
	return builds
}

func reefAll() observedBuilds           { return reefRange(0, 8) }
func reefNone() observedBuilds          { return reefRange(9, 8) }
func reefFrom(first int) observedBuilds { return reefRange(first, 8) }
func reefUntil(last int) observedBuilds { return reefRange(0, last) }

// quincy adds the expectation of each stable Quincy build.
func (b observedBuilds) quincy(supported bool) observedBuilds {
	for patch := 0; patch <= 8; patch++ {
		b["17.2."+strconv.Itoa(patch)] = supported
	}
	return b
}

// quincyFrom is quincy for a capability that arrived in patch first.
func (b observedBuilds) quincyFrom(first int) observedBuilds {
	b = b.quincy(true)
	for patch := range first {
		b["17.2."+strconv.Itoa(patch)] = false
	}
	return b
}

// throughPatch enables the capability from major.2.0 through major.2.last.
// Later patches use the major release row.
func (b observedBuilds) throughPatch(major, last int) observedBuilds {
	prefix := strconv.Itoa(major) + ".2."
	for patch := 0; patch <= last; patch++ {
		b[prefix+strconv.Itoa(patch)] = true
	}
	return b
}

// ReleaseCapabilities is the inventory of release differences that the
// integration contracts select expectations for. Product code keeps its own
// command-form choices (see docs/contributing/testing.md); this table owns
// the test expectations.
var ReleaseCapabilities = map[capabilityID]releaseCapability{
	CapabilityBlueFSReservedLabels: {
		ID:       CapabilityBlueFSReservedLabels,
		Releases: map[int]bool{19: false, 20: false, 21: false},
		Observed: reefAll().quincy(true).throughPatch(19, 2),
	},
	CapabilityLargeWAL: {
		ID:       CapabilityLargeWAL,
		Releases: map[int]bool{19: false, 20: false, 21: false},
		Observed: reefNone().quincy(true),
	},
	CapabilityBlueFSHexExpansion: {
		ID:       CapabilityBlueFSHexExpansion,
		Releases: map[int]bool{19: false, 20: false, 21: false},
		Observed: reefUntil(7).quincy(true).throughPatch(19, 2),
	},
	CapabilityBlueFSSpilloverAlert: {
		ID:       CapabilityBlueFSSpilloverAlert,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincyFrom(7),
	},
	CapabilityMClockRecoveryBytes: {
		ID:       CapabilityMClockRecoveryBytes,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincyFrom(7),
	},
	CapabilityMONProcessAge: {
		ID:       CapabilityMONProcessAge,
		Releases: map[int]bool{19: false, 20: false, 21: false},
		Observed: reefUntil(4).quincy(true),
	},
	CapabilityHeldReconnect: {
		ID:       CapabilityHeldReconnect,
		Releases: map[int]bool{19: false, 20: false, 21: false},
		Observed: reefNone().quincy(true),
	},
	CapabilityServerReef: {
		ID:       CapabilityServerReef,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincy(false),
	},
	CapabilityServerSquid: {
		ID:       CapabilityServerSquid,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefNone().quincy(false),
	},
	CapabilityStretchWeightWarning: {
		ID:       CapabilityStretchWeightWarning,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefFrom(1).quincyFrom(8),
	},
	CapabilityMONRankRemoval: {
		ID:       CapabilityMONRankRemoval,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincyFrom(6),
	},
	CapabilityBlocklistRange: {
		ID:       CapabilityBlocklistRange,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincyFrom(1),
	},
	CapabilityPGUpmapPrimary: {
		ID:       CapabilityPGUpmapPrimary,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincy(false),
		refusal:  "unsupported by the target's Ceph",
	},
	CapabilityKeyRotation: {
		ID:       CapabilityKeyRotation,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincyFrom(6),
		refusal:  "unsupported by the target's Ceph",
	},
	CapabilityFSVolumeInfo: {
		ID:       CapabilityFSVolumeInfo,
		Role:     roleActiveManager,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincyFrom(4),
		refusal:  "active MGR does not list fs volume info",
	},
	// Only the online command is classified here. Quincy uses offline evidence.
	CapabilityPGLog: {
		ID:       CapabilityPGLog,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincy(false),
	},
	CapabilityRBDNamespaceMapping: {
		ID:      CapabilityRBDNamespaceMapping,
		Role:    roleClient,
		Detect:  detectRBDNamespaceMapping,
		refusal: "needs Ceph 20 or later",
	},
	CapabilityRBDReadOnlyPoolMetadata: {
		ID:       CapabilityRBDReadOnlyPoolMetadata,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincyFrom(7),
	},
	CapabilityRBDMirrorLastSnapshotBytes: {
		ID:       CapabilityRBDMirrorLastSnapshotBytes,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincyFrom(6),
	},
	CapabilityMessengerDump: {
		ID:     CapabilityMessengerDump,
		Detect: detectMessengerDump,
	},
	CapabilityRGWDecimalTransactionID: {
		ID:       CapabilityRGWDecimalTransactionID,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefNone().quincy(false),
	},
	CapabilityRGWObjectManifest: {
		ID:       CapabilityRGWObjectManifest,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefNone().quincy(false),
	},
	CapabilityRGWPolicyDeleteNoContent: {
		ID:         CapabilityRGWPolicyDeleteNoContent,
		FirstPatch: map[int]int{19: 3},
		Releases:   map[int]bool{19: true, 20: true, 21: true},
		Observed:   reefFrom(5).quincy(false),
	},
	CapabilityRGWRoleTrustPolicyModify: {
		ID:       CapabilityRGWRoleTrustPolicyModify,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincyFrom(8),
	},
	CapabilityRGWSSES3Vault: {
		ID:       CapabilityRGWSSES3Vault,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincyFrom(4),
	},
	CapabilityRGWOIDCProviderRole: {
		ID:       CapabilityRGWOIDCProviderRole,
		Releases: map[int]bool{19: false, 20: false, 21: false},
		Observed: reefNone().quincy(false).throughPatch(19, 2),
	},
	CapabilityRGWSTSOutageAccessDenied: {
		ID:       CapabilityRGWSTSOutageAccessDenied,
		Releases: map[int]bool{19: false, 20: false, 21: false},
		Observed: reefUntil(7).quincy(true).throughPatch(19, 2),
	},
	CapabilityRGWThumbprintSelection: {
		ID:         CapabilityRGWThumbprintSelection,
		FirstPatch: map[int]int{19: 3},
		Releases:   map[int]bool{19: true, 20: true, 21: true},
		Observed:   reefFrom(8).quincy(false),
	},
	CapabilityRGWUpdateThumbprint: {
		ID:       CapabilityRGWUpdateThumbprint,
		Releases: map[int]bool{19: false, 20: true, 21: true},
		Observed: reefNone().quincy(false),
	},
	CapabilityManagerDenialWithMethods: {
		// For matching methods, MonConnection::handle_auth_bad_method first
		// logs the error by default in Squid 19.2.6 and Tentacle 20.2.4.
		ID:       CapabilityManagerDenialWithMethods,
		Releases: map[int]bool{19: false, 20: false, 21: false},
		Observed: reefAll().quincy(true).throughPatch(19, 5).throughPatch(20, 3),
	},
	CapabilityRGWAccounts: {
		ID:       CapabilityRGWAccounts,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefNone().quincy(false),
		refusal:  "RGW accounts require Ceph 19 or later",
	},
	CapabilityRGWOwnerTranslation: {
		ID:       CapabilityRGWOwnerTranslation,
		Role:     roleGateway,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefNone().quincy(false),
		refusal:  "retain source ACL grants",
	},
	CapabilityRGWTopicTransportMessage: {
		ID:       CapabilityRGWTopicTransportMessage,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefNone().quincy(false),
	},
	CapabilityRGWTopicInvalidArgument: {
		ID:       CapabilityRGWTopicInvalidArgument,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincy(false),
	},
	CapabilityRGWNotificationCleartext: {
		ID:       CapabilityRGWNotificationCleartext,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincy(false),
	},
	CapabilityRGWQueue: {
		ID:       CapabilityRGWQueue,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincy(true),
	},
	CapabilityRGWPending: {
		ID:          CapabilityRGWPending,
		Releases:    map[int]bool{19: true, 20: true, 21: true},
		Observed:    reefFrom(5).quincy(false),
		refusalKind: ceph.ErrNotImplemented,
		refusal:     "fixture lacks a pending entry reader",
	},
	CapabilityRGWAccountUserModePipe: {
		ID:       CapabilityRGWAccountUserModePipe,
		Role:     roleGateway,
		Observed: observedBuilds{}.quincy(false),
		// No tool reveals it: the pipe is accepted and replicates nothing.
		Releases: map[int]bool{19: false, 20: true, 21: true},
		refusal:  "RGW user-mode sync with an account principal needs Ceph 20 or later",
	},
	CapabilityRGWPlacementInlineData: {
		ID:       CapabilityRGWPlacementInlineData,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincyFrom(6),
		refusal:  "always inlines object data",
	},
	CapabilityRGWUserRateLimit: {
		ID:       CapabilityRGWUserRateLimit,
		Role:     roleGateway,
		Observed: reefAll().quincy(true),
		// No tool reveals it: the policy is stored and read back, and
		// requests the user signs are still admitted.
		Releases: map[int]bool{19: false, 20: true, 21: true},
		refusal:  "Squid (Ceph 19)",
	},
	CapabilityCephFSStandbyIsolation: {
		ID:       CapabilityCephFSStandbyIsolation,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefFrom(4).quincy(false),
		refusal:  "MON cannot isolate standbys",
	},
	CapabilityCephFSSessionRefusal: {
		ID:       CapabilityCephFSSessionRefusal,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincy(false),
		refusal:  "the MDSMap reports no refuse_client_session flag",
	},
	CapabilityCephFSQuiesce: {
		ID:       CapabilityCephFSQuiesce,
		Role:     roleActiveManager,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefNone().quincy(false),
		refusal:  "active MGR does not list fs quiesce",
	},
	CapabilityCephFSMkdirNotDir: {
		ID:         CapabilityCephFSMkdirNotDir,
		FirstPatch: map[int]int{19: 4, 20: 1},
		Releases:   map[int]bool{19: true, 20: true, 21: true},
		Observed:   reefNone().quincy(false),
	},
	CapabilityCephFSCloneNoWait: {
		ID:       CapabilityCephFSCloneNoWait,
		Role:     roleActiveManager,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefFrom(4).quincy(false),
	},
	CapabilityCephFSPausePurging: {
		ID:       CapabilityCephFSPausePurging,
		Role:     roleActiveManager,
		Observed: reefFrom(8).quincy(false),
		// Only setting the option reveals it. The expectation comes from
		// the release, so a refusal on a release that has it fails instead
		// of passing as a missing capability.
		Releases:   map[int]bool{19: true, 20: true, 21: true},
		FirstPatch: map[int]int{19: 5},
	},
	CapabilityCephFSGroupInfo: {
		ID:       CapabilityCephFSGroupInfo,
		Role:     roleActiveManager,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincyFrom(4),
		refusal:  "active MGR does not list fs subvolumegroup info",
	},
	CapabilityCephFSCustomMetadata: {
		ID:       CapabilityCephFSCustomMetadata,
		Role:     roleActiveManager,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincyFrom(1),
	},
	CapabilityCephFSCloneFailure: {
		ID:       CapabilityCephFSCloneFailure,
		Role:     roleActiveManager,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincyFrom(1),
	},
	CapabilityCephFSScheduleMonths: {
		ID:       CapabilityCephFSScheduleMonths,
		Role:     roleActiveManager,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefFrom(4).quincyFrom(8),
		refusal:  "the snap_schedule module of this release cannot repeat",
	},
	CapabilityCephFSMirrorSnapshotBytes: {
		ID:         CapabilityCephFSMirrorSnapshotBytes,
		Releases:   map[int]bool{19: true, 20: true, 21: true},
		Observed:   reefFrom(5).quincy(false),
		FirstPatch: map[int]int{19: 1},
	},
	CapabilityCephFSMirrorRootMode: {
		ID:       CapabilityCephFSMirrorRootMode,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefFrom(1).quincyFrom(7),
	},
	CapabilityCounterSchema: {
		ID:       CapabilityCounterSchema,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefAll().quincy(false),
	},
	CapabilityCephFSMirrorPeerCounters: {
		ID:       CapabilityCephFSMirrorPeerCounters,
		Releases: map[int]bool{19: true, 20: true, 21: true},
		Observed: reefFrom(4).quincy(false),
	},
	CapabilityAlertsRecipientList: {
		ID: CapabilityAlertsRecipientList,
		// The To header preserves the list even when the SMTP envelope
		// contains only its first address.
		Observed: reefNone().quincy(false),
		Releases: map[int]bool{19: false, 20: true, 21: true},
	},
}

// CapabilitySupported reports whether cluster has capability id. A row with a
// role is judged by the release that this role runs now. For any other row,
// every daemon must run the release of the essential image. A mixed-release
// cluster is then an explicit failure, as are an unparseable version and a
// release without a row: none is evidence that a release lacks a feature.
func CapabilitySupported(t *testing.T, ctx context.Context, cluster *ceph.Container, id capabilityID) bool {
	t.Helper()
	row, ok := ReleaseCapabilities[id]
	if !ok {
		t.Fatalf("capability %q has no row in releaseCapabilities", id)
	}
	if row.Role == "" {
		requireUniformRelease(t, ctx, cluster, id)
	}
	supported, release, err := judgeCapability(row, StaticFacts(cluster).CephVersion,
		func(role capabilityRole) string { return roleRelease(t, ctx, cluster, role) },
		func() bool { return row.Detect(t, ctx, cluster) })
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("capability %q supported=%v on Ceph %s of the %s", id, supported, release, cmp.Or(string(row.Role), "cluster"))
	return supported
}

// judgeCapability selects the release that decides row, which is the
// cluster's own unless the row has a role, and reads the row for it.
func judgeCapability(row releaseCapability, cluster string, role func(capabilityRole) string, detect func() bool) (supported bool, release string, err error) {
	release = cluster
	if row.Role != "" {
		release = role(row.Role)
	}
	if row.Detect != nil {
		return detect(), release, nil
	}
	supported, err = ClassifyRelease(row, release)
	return supported, release, err
}

// roleRelease reads the release from the daemon or binary that does the work.
func roleRelease(t *testing.T, ctx context.Context, cluster *ceph.Container, role capabilityRole) string {
	t.Helper()
	switch role {
	case roleActiveManager:
		release, err := mgrcommand.ActiveRelease(ctx, cluster)
		if err != nil {
			t.Fatal(err)
		}
		return release
	case roleClient:
		client, err := cluster.ClientContainer(ctx)
		if err != nil {
			t.Fatalf("select the client container: %v", err)
		}
		return NativeBinaryRelease(t, ctx, client, "rbd")
	case roleGateway:
		gateways, err := rgw.Gateways(ctx, cluster)
		if err != nil || len(gateways) == 0 {
			t.Fatalf("the cluster runs %d gateways, and one must decide the capability: %v", len(gateways), err)
		}
		release := ""
		for _, gateway := range gateways {
			found := NativeBinaryRelease(t, ctx, gateway.Container, "/proc/1/exe")
			if release != "" && found != release {
				t.Fatalf("the gateways of the cluster run Ceph %s and %s, so none decides the capability", release, found)
			}
			release = found
		}
		return release
	}
	t.Fatalf("no release is known for the role %q", role)
	return ""
}

// ClassifyRelease reads a release-limited row for version. A patch release
// that the table does not list is classified by its major release.
func ClassifyRelease(row releaseCapability, version string) (bool, error) {
	if row.Releases == nil {
		return false, errors.New("capability " + string(row.ID) + " is detected, not classified by release")
	}
	major, err := cephMajor(version)
	if err != nil {
		return false, errors.New("capability " + string(row.ID) + ": " + err.Error())
	}
	if supported, ok := row.Observed[version]; ok {
		return supported, nil
	}
	supported, listed := row.Releases[major]
	if !listed {
		return false, errors.New("capability " + string(row.ID) + " has no expectation for Ceph " + version +
			"; add the release to releaseCapabilities after observing it")
	}
	if first, narrowed := row.FirstPatch[major]; supported && narrowed {
		match := cephStablePattern.FindStringSubmatch(version)
		if match == nil {
			return false, errors.New("capability " + string(row.ID) + ": Ceph " + version + " is not a stable patch release")
		}
		patch, err := strconv.Atoi(match[1])
		if err != nil {
			return false, errors.New("capability " + string(row.ID) + ": " + err.Error())
		}
		return patch >= first, nil
	}
	return supported, nil
}

var (
	cephReleasePattern = regexp.MustCompile(`^(\d+)\.\d+\.\d+$`)
	cephStablePattern  = regexp.MustCompile(`^\d+\.2\.(\d+)$`)
)

func cephMajor(version string) (int, error) {
	match := cephReleasePattern.FindStringSubmatch(version)
	if match == nil {
		return 0, errors.New("unrecognized Ceph release " + strconv.Quote(version))
	}
	return strconv.Atoi(match[1])
}

// RequireCapabilityRefused proves that the fixture refused an operation that
// needs id with the expected kind, before any change. That refusal is the
// whole contract of the case on such a cluster, so callers return afterwards
// instead of skipping.
func RequireCapabilityRefused(t *testing.T, err error, cluster *ceph.Container, id capabilityID, detail string) *ceph.OperationError {
	t.Helper()
	row := ReleaseCapabilities[id]
	version := StaticFacts(cluster).CephVersion
	// The refusal of a client's missing rbd option names the cluster.
	if row.Role != "" && row.Role != roleClient {
		version = roleRelease(t, t.Context(), cluster, row.Role)
	}
	kind := row.refusalKind
	if kind == nil {
		kind = ceph.ErrUnsupported
	}
	var refusal *ceph.OperationError
	if !errors.As(err, &refusal) || !errors.Is(err, kind) || refusal.Kind != kind || (kind == ceph.ErrNotImplemented && errors.Is(err, ceph.ErrUnsupported)) ||
		refusal.Capability != string(id) || refusal.Version != version ||
		!strings.Contains(err.Error(), row.refusal) || !strings.Contains(err.Error(), detail) {
		t.Fatalf("%s error = %v, want %v %q for capability %q from Ceph %s",
			detail, err, kind, row.refusal, id, version)
	}
	t.Logf("%s (Ceph %s) refused %s before any change", refusal.Target, refusal.Version, detail)
	return refusal
}

var (
	uniformReleases   sync.Map // *ceph.Container -> error
	capabilityResults sync.Map // capabilityKey -> bool
)

type capabilityKey struct {
	cluster *ceph.Container
	id      capabilityID
}

// requireUniformRelease fails unless every daemon that "ceph versions"
// reports runs the release of the essential image. A cluster with role images
// of several releases has no single expectation.
func requireUniformRelease(t *testing.T, ctx context.Context, cluster *ceph.Container, id capabilityID) {
	t.Helper()
	if cached, ok := uniformReleases.Load(cluster); ok {
		if cached != nil {
			t.Fatal(cached)
		}
		return
	}
	probe, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	data, err := cluster.Ceph(probe, "versions", "--format", "json")
	if err != nil {
		t.Fatalf("read daemon releases for capability %q: %v", id, err)
	}
	err = UniformRelease(data, StaticFacts(cluster).CephVersion)
	if err != nil {
		err = errors.New("capability " + string(id) + ": " + err.Error())
	}
	uniformReleases.Store(cluster, err)
	if err != nil {
		t.Fatal(err)
	}
}

var DaemonVersionPattern = regexp.MustCompile(`^ceph version (\d+\.\d+\.\d+)\S* `)

// UniformRelease checks "ceph versions" output against the control release.
func UniformRelease(data []byte, control string) error {
	var versions struct {
		Overall map[string]int `json:"overall"`
	}
	if err := json.Unmarshal(data, &versions); err != nil || len(versions.Overall) == 0 {
		return errors.New("ceph versions reported no daemon releases: " + strconv.Quote(string(data)))
	}
	for description := range versions.Overall {
		match := DaemonVersionPattern.FindStringSubmatch(description + " ")
		if match == nil {
			return errors.New("unrecognized daemon release " + strconv.Quote(description))
		}
		if match[1] != control {
			return errors.New("mixed-release cluster: a daemon runs Ceph " + match[1] + " and the essential image Ceph " +
				control + "; the contracts have no expectation for mixed role releases")
		}
	}
	return nil
}

func cachedCapability(t *testing.T, cluster *ceph.Container, id capabilityID, probe func() bool) bool {
	t.Helper()
	key := capabilityKey{cluster: cluster, id: id}
	if cached, ok := capabilityResults.Load(key); ok {
		return cached.(bool)
	}
	supported := probe()
	capabilityResults.Store(key, supported)
	return supported
}

// detectRBDNamespaceMapping reads the usage of "rbd mirror pool enable" in
// the client runtime, as the fixture does before it maps namespaces.
func detectRBDNamespaceMapping(t *testing.T, ctx context.Context, cluster *ceph.Container) bool {
	t.Helper()
	return cachedCapability(t, cluster, CapabilityRBDNamespaceMapping, func() bool {
		client, err := cluster.ClientContainer(ctx)
		if err != nil {
			t.Fatalf("select the client container for capability %q: %v", CapabilityRBDNamespaceMapping, err)
		}
		return strings.Contains(ExecOutput(t, ctx, client, "rbd", "help", "mirror", "pool", "enable"), "--remote-namespace")
	})
}

// detectMessengerDump reads the command list of the quorum leader.
func detectMessengerDump(t *testing.T, ctx context.Context, cluster *ceph.Container) bool {
	t.Helper()
	return cachedCapability(t, cluster, CapabilityMessengerDump, func() bool {
		probe, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		data, err := cluster.Ceph(probe, "quorum_status", "--format", "json")
		var quorum struct {
			Leader string `json:"quorum_leader_name"`
		}
		if err != nil || json.Unmarshal(data, &quorum) != nil || quorum.Leader == "" {
			t.Fatalf("read the quorum leader for capability %q: %v %s", CapabilityMessengerDump, err, data)
		}
		help, err := cluster.Ceph(probe, "tell", "mon."+quorum.Leader, "help")
		if err != nil {
			t.Fatalf("read the commands of mon.%s for capability %q: %v", quorum.Leader, CapabilityMessengerDump, err)
		}
		return strings.Contains(string(help), "messenger dump")
	})
}
