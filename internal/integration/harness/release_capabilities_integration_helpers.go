//go:build all || integration

package harness

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
)

// capabilityID names one behaviour that differs between Ceph releases. It is
// also the Capability of the classified ceph.ErrUnsupported the fixture
// returns where the behaviour is missing.
type capabilityID string

const (
	// CapabilityRBDNamespaceMapping maps a mirrored RBD namespace to another
	// name (Ceph 20 and later, or a patched image that has the option).
	CapabilityRBDNamespaceMapping capabilityID = "rbd mirror pool enable --remote-namespace"
	// CapabilityMessengerDump is the daemon command "messenger dump" (Ceph
	// 20). Without it the native probes prove encryption from secure-only
	// service modes and client debug_ms READY lines instead.
	CapabilityMessengerDump capabilityID = "messenger dump"
	// CapabilityRGWAccountUserModePipe is an RGW account principal in a
	// user-mode sync pipe. Ceph 19 resolves no source for such a pipe.
	CapabilityRGWAccountUserModePipe capabilityID = "RGW account principals in user-mode sync pipes"
	// CapabilityRGWUserRateLimit is a user-scope RGW rate-limit policy that
	// the gateway applies to requests the user's S3 keys sign. Ceph 19
	// stores the policy and never applies it.
	CapabilityRGWUserRateLimit capabilityID = "RGW user-scope rate limits"
	// CapabilityAlertsRecipientList is a comma-separated
	// mgr/alerts/smtp_destination delivered as one SMTP envelope recipient
	// per address. Ceph 19 hands the whole value to smtplib as one
	// recipient.
	CapabilityAlertsRecipientList capabilityID = "mgr/alerts/smtp_destination recipient lists"
	// CapabilityCephFSSnapshotPath is the MGR command that reads a
	// subvolume snapshot's frozen data path (Squid 19.2.4 and later).
	// Without it subvolume.CreateSnapshot and SnapshotInfo are refused.
	CapabilityCephFSSnapshotPath capabilityID = "fs subvolume snapshot getpath"
	// CapabilityCephFSMirrorDirectoryList is the MGR command that lists a
	// filesystem's native mirroring policy (Squid 19.2.4 and later).
	// Without it the mirror fixture refuses the directory operations that
	// read the policy.
	CapabilityCephFSMirrorDirectoryList capabilityID = "fs snapshot mirror ls"
)

// releaseCapability is one row of the shared expectation table. A contract
// selects its expectation for the fixture in front of it from its row, never
// from a release prefix of its own.
type releaseCapability struct {
	ID capabilityID
	// detect probes the target that runs the operation. A row with a probe
	// never looks at the release, so a patched image is classified by what
	// it actually has.
	Detect func(t *testing.T, ctx context.Context, cluster *ceph.Container) bool
	// releases classifies the rows that no tool reveals, by major release.
	// Every supported release is listed; a release that is not is an
	// explicit failure of the test configuration, not a guess.
	Releases map[int]bool
	// refusal is the text of the classified error the fixture returns where
	// the capability is missing. Empty when the fixture does not refuse and
	// the contract proves the behaviour another way.
	refusal string
}

// ReleaseCapabilities is the inventory of release differences that the
// integration contracts select expectations for. Product code keeps its own
// command-form choices (see docs/contributing/testing.md); this table owns
// the test expectations.
var ReleaseCapabilities = map[capabilityID]releaseCapability{
	CapabilityRBDNamespaceMapping: {
		ID:      CapabilityRBDNamespaceMapping,
		Detect:  detectRBDNamespaceMapping,
		refusal: "needs Ceph 20 or later",
	},
	CapabilityMessengerDump: {
		ID:     CapabilityMessengerDump,
		Detect: detectMessengerDump,
	},
	CapabilityRGWAccountUserModePipe: {
		ID: CapabilityRGWAccountUserModePipe,
		// No tool reveals it: the pipe is accepted and replicates nothing.
		Releases: map[int]bool{19: false, 20: true, 21: true},
		refusal:  "RGW user-mode sync with an account principal needs Ceph 20 or later",
	},
	CapabilityRGWUserRateLimit: {
		ID: CapabilityRGWUserRateLimit,
		// No tool reveals it: the policy is stored and read back, and
		// requests the user signs are still admitted.
		Releases: map[int]bool{19: false, 20: true, 21: true},
		refusal:  "RGW user-scope rate limits need Ceph 20 or later",
	},
	CapabilityCephFSSnapshotPath: {
		ID:      CapabilityCephFSSnapshotPath,
		Detect:  detectCephFSSnapshotPath,
		refusal: "(Squid 19.2.4 and later)",
	},
	CapabilityCephFSMirrorDirectoryList: {
		ID:      CapabilityCephFSMirrorDirectoryList,
		Detect:  detectCephFSMirrorDirectoryList,
		refusal: "(Squid 19.2.4 and later)",
	},
	CapabilityAlertsRecipientList: {
		ID: CapabilityAlertsRecipientList,
		// No tool reveals it: the module accepts the list, writes it to the
		// To header and sends one RCPT TO with the whole value.
		Releases: map[int]bool{19: false, 20: true, 21: true},
	},
}

// CapabilitySupported reports whether cluster has capability id, after
// proving that every daemon runs the release of its essential image. A
// mixed-release cluster, an unparseable version and a release without a row
// are explicit failures: none is evidence that a release lacks a feature.
func CapabilitySupported(t *testing.T, ctx context.Context, cluster *ceph.Container, id capabilityID) bool {
	t.Helper()
	row, ok := ReleaseCapabilities[id]
	if !ok {
		t.Fatalf("capability %q has no row in releaseCapabilities", id)
	}
	requireUniformRelease(t, ctx, cluster, id)
	if row.Detect != nil {
		supported := row.Detect(t, ctx, cluster)
		t.Logf("capability %q detected=%v on Ceph %s (%s)", id, supported, StaticFacts(cluster).CephVersion, StaticFacts(cluster).Images.Essential)
		return supported
	}
	supported, err := ClassifyRelease(row, StaticFacts(cluster).CephVersion)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("capability %q supported=%v by the release row of Ceph %s", id, supported, StaticFacts(cluster).CephVersion)
	return supported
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
	supported, listed := row.Releases[major]
	if !listed {
		return false, errors.New("capability " + string(row.ID) + " has no expectation for Ceph " + version +
			"; add the release to releaseCapabilities after observing it")
	}
	return supported, nil
}

var cephReleasePattern = regexp.MustCompile(`^(\d+)\.\d+\.\d+$`)

func cephMajor(version string) (int, error) {
	match := cephReleasePattern.FindStringSubmatch(version)
	if match == nil {
		return 0, errors.New("unrecognized Ceph release " + strconv.Quote(version))
	}
	return strconv.Atoi(match[1])
}

// RequireCapabilityRefused proves that the fixture refused an operation that
// needs id as unsupported by cluster, before any change. That refusal is the
// whole contract of the case on such a cluster, so callers return afterwards
// instead of skipping.
func RequireCapabilityRefused(t *testing.T, err error, cluster *ceph.Container, id capabilityID, detail string) *ceph.OperationError {
	t.Helper()
	row := ReleaseCapabilities[id]
	var refusal *ceph.OperationError
	if !errors.As(err, &refusal) || !errors.Is(err, ceph.ErrUnsupported) || refusal.Kind != ceph.ErrUnsupported ||
		refusal.Capability != string(id) || refusal.Version != StaticFacts(cluster).CephVersion ||
		!strings.Contains(err.Error(), row.refusal) || !strings.Contains(err.Error(), detail) {
		t.Fatalf("%s error = %v, want ErrUnsupported %q for capability %q from Ceph %s",
			detail, err, row.refusal, id, StaticFacts(cluster).CephVersion)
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

// detectCephFSSnapshotPath reads the command list of the active MGR, as the
// fixture does before it creates or reads a subvolume snapshot.
func detectCephFSSnapshotPath(t *testing.T, ctx context.Context, cluster *ceph.Container) bool {
	t.Helper()
	return cachedCapability(t, cluster, CapabilityCephFSSnapshotPath, func() bool {
		return managerListsCommand(t, ctx, cluster, CapabilityCephFSSnapshotPath)
	})
}

// detectCephFSMirrorDirectoryList reads the command list of the source
// cluster's active MGR, as the mirror fixture does before it reads the
// directory policy. The mirroring module must be enabled, which mirror.Run
// does, so call it after the fixture started.
func detectCephFSMirrorDirectoryList(t *testing.T, ctx context.Context, cluster *ceph.Container) bool {
	t.Helper()
	return cachedCapability(t, cluster, CapabilityCephFSMirrorDirectoryList, func() bool {
		return managerListsCommand(t, ctx, cluster, CapabilityCephFSMirrorDirectoryList)
	})
}

// managerListsCommand reports whether the active MGR lists the command
// whose literal words are id.
func managerListsCommand(t *testing.T, ctx context.Context, cluster *ceph.Container, id capabilityID) bool {
	t.Helper()
	probe, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	data, err := cluster.Ceph(probe, "tell", "mgr", "get_command_descriptions")
	if err != nil {
		t.Fatalf("read the MGR commands for capability %q: %v", id, err)
	}
	listed, err := clusterutil.CommandListed(data, strings.Fields(string(id))...)
	if err != nil {
		t.Fatalf("capability %q: %v", id, err)
	}
	return listed
}
