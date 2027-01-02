package integration_test

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

// capabilityPatches are the published patches that every capability is
// classified on. Ceph 18.2.3 was never published.
var capabilityPatches = patchRanges("17.2.0-8 18.2.0-2 18.2.4-8 19.2.0-8 20.2.0-6 21.2.0-2")

// Capabilities that a release line and every later one have.
const (
	fromReef     = "18.2.0-8 " + fromSquid
	fromSquid    = "19.2.0-8 " + fromTentacle
	fromTentacle = "20.2.0-6 21.2.0-2"
)

// capabilityReleases lists the patches of capabilityPatches that have each
// capability. The other patches lack it.
var capabilityReleases = map[string]string{
	string(harness.CapabilityBlueFSReservedLabels):       "17.2.0-8 18.2.0-8 19.2.0-2",
	string(harness.CapabilityLargeWAL):                   "17.2.0-8",
	string(harness.CapabilityBlueFSHexExpansion):         "17.2.0-8 18.2.0-7 19.2.0-2",
	string(harness.CapabilityBlueFSSpilloverAlert):       "17.2.7-8 " + fromReef,
	string(harness.CapabilityMClockRecoveryBytes):        "17.2.7-8 " + fromReef,
	string(harness.CapabilityMONProcessAge):              "17.2.0-8 18.2.0-4",
	string(harness.CapabilityHeldReconnect):              "17.2.0-8",
	string(harness.CapabilityServerReef):                 fromReef,
	string(harness.CapabilityServerSquid):                fromSquid,
	string(harness.CapabilityStretchWeightWarning):       "17.2.8 18.2.1-8 " + fromSquid,
	string(harness.CapabilityMONRankRemoval):             "17.2.6-8 " + fromReef,
	string(harness.CapabilityBlocklistRange):             "17.2.1-8 " + fromReef,
	string(harness.CapabilityPGUpmapPrimary):             fromReef,
	string(harness.CapabilityKeyRotation):                "17.2.6-8 " + fromReef,
	string(harness.CapabilityFSVolumeInfo):               "17.2.4-8 " + fromReef,
	string(harness.CapabilityPGLog):                      fromReef,
	string(harness.CapabilityRBDReadOnlyPoolMetadata):    "17.2.7-8 " + fromReef,
	string(harness.CapabilityRBDMirrorLastSnapshotBytes): "17.2.6-8 " + fromReef,
	string(harness.CapabilityRGWDecimalTransactionID):    fromSquid,
	string(harness.CapabilityRGWObjectManifest):          fromSquid,
	string(harness.CapabilityRGWPolicyDeleteNoContent):   "18.2.5-8 19.2.3-8 " + fromTentacle,
	string(harness.CapabilityRGWRoleTrustPolicyModify):   "17.2.8 " + fromReef,
	string(harness.CapabilityRGWSSES3Vault):              "17.2.4-8 " + fromReef,
	string(harness.CapabilityRGWOIDCProviderRole):        "19.2.0-2",
	string(harness.CapabilityRGWSTSOutageAccessDenied):   "17.2.0-8 18.2.0-7 19.2.0-2",
	string(harness.CapabilityRGWThumbprintSelection):     "18.2.8 19.2.3-8 " + fromTentacle,
	string(harness.CapabilityRGWUpdateThumbprint):        fromTentacle,
	string(harness.CapabilityManagerDenialWithMethods):   "17.2.0-8 18.2.0-8 19.2.0-5 20.2.0-3",
	string(harness.CapabilityRGWAccounts):                fromSquid,
	string(harness.CapabilityRGWOwnerTranslation):        fromSquid,
	string(harness.CapabilityRGWTopicTransportMessage):   fromSquid,
	string(harness.CapabilityRGWTopicInvalidArgument):    fromReef,
	string(harness.CapabilityRGWNotificationCleartext):   fromReef,
	string(harness.CapabilityRGWQueue):                   "17.2.0-8 " + fromReef,
	string(harness.CapabilityRGWPending):                 "18.2.5-8 " + fromSquid,
	string(harness.CapabilityRGWAccountUserModePipe):     fromTentacle,
	string(harness.CapabilityRGWPlacementInlineData):     "17.2.6-8 " + fromReef,
	string(harness.CapabilityRGWUserRateLimit):           "17.2.0-8 18.2.0-8 " + fromTentacle,
	string(harness.CapabilityCephFSStandbyIsolation):     "18.2.4-8 " + fromSquid,
	string(harness.CapabilityCephFSSessionRefusal):       fromReef,
	string(harness.CapabilityCephFSQuiesce):              fromSquid,
	string(harness.CapabilityCephFSMkdirNotDir):          "19.2.4-8 20.2.1-6 21.2.0-2",
	string(harness.CapabilityCephFSCloneNoWait):          "18.2.4-8 " + fromSquid,
	string(harness.CapabilityCephFSPausePurging):         "18.2.8 19.2.5-8 " + fromTentacle,
	string(harness.CapabilityCephFSGroupInfo):            "17.2.4-8 " + fromReef,
	string(harness.CapabilityCephFSCustomMetadata):       "17.2.1-8 " + fromReef,
	string(harness.CapabilityCephFSCloneFailure):         "17.2.1-8 " + fromReef,
	string(harness.CapabilityCephFSScheduleMonths):       "17.2.8 18.2.4-8 " + fromSquid,
	string(harness.CapabilityCephFSMirrorSnapshotBytes):  "18.2.5-8 19.2.1-8 " + fromTentacle,
	string(harness.CapabilityCephFSMirrorRootMode):       "17.2.7-8 18.2.1-8 " + fromSquid,
	string(harness.CapabilityCounterSchema):              fromReef,
	string(harness.CapabilityCephFSMirrorPeerCounters):   "18.2.4-8 " + fromSquid,
	string(harness.CapabilityAlertsRecipientList):        fromTentacle,
}

// capabilityDetected are the capabilities that a probe of the target decides,
// whatever its release.
var capabilityDetected = []string{
	string(harness.CapabilityMessengerDump),
	string(harness.CapabilityRBDNamespaceMapping),
}

// patchRanges expands "19.2.0-2 20.2.4" to the patches it names.
func patchRanges(text string) []string {
	var patches []string
	for _, item := range strings.Fields(text) {
		var major, first, last int
		if n, _ := fmt.Sscanf(item, "%d.2.%d-%d", &major, &first, &last); n == 2 {
			last = first
		} else if n != 3 {
			panic("malformed patch range " + item)
		}
		for patch := first; patch <= last; patch++ {
			patches = append(patches, fmt.Sprintf("%d.2.%d", major, patch))
		}
	}
	return patches
}

// TestReleaseCapabilityTable checks the shared expectation table without a
// cluster: it has exactly the capabilities of capabilityDetected and
// capabilityReleases, and classifies the latter on each published patch as
// listed there.
func TestReleaseCapabilityTable(t *testing.T) {
	var rows []string
	for id := range harness.ReleaseCapabilities {
		rows = append(rows, string(id))
	}
	slices.Sort(rows)
	expected := slices.Sorted(maps.Keys(capabilityReleases))
	expected = append(expected, capabilityDetected...)
	slices.Sort(expected)
	if !slices.Equal(rows, expected) {
		missing := slices.DeleteFunc(slices.Clone(expected), func(id string) bool { return slices.Contains(rows, id) })
		unlisted := slices.DeleteFunc(slices.Clone(rows), func(id string) bool { return slices.Contains(expected, id) })
		t.Fatalf("ReleaseCapabilities lacks %q and has %q, which neither capabilityReleases nor capabilityDetected lists (an ID in both lists also fails)", missing, unlisted)
	}
	for id, row := range harness.ReleaseCapabilities {
		t.Run(string(id), func(t *testing.T) {
			if row.ID != id || id == "" {
				t.Fatalf("row %q has id %q", id, row.ID)
			}
			if (row.Detect == nil) == (row.Releases == nil) {
				t.Fatal("the capability must be either detected or classified by release")
			}
			detected := slices.Contains(capabilityDetected, string(id))
			if detected != (row.Detect != nil) {
				t.Fatalf("listed in capabilityDetected: %t, has a probe: %t", detected, row.Detect != nil)
			}
			if detected {
				return
			}
			supported := patchRanges(capabilityReleases[string(id)])
			for _, version := range capabilityPatches {
				if id == harness.CapabilityRGWAccountUserModePipe && strings.HasPrefix(version, "18.") {
					continue // TestReleaseCapabilityRefusesVersions
				}
				want := slices.Contains(supported, version)
				if got, err := harness.ClassifyRelease(row, version); err != nil || got != want {
					t.Errorf("Ceph %s: got %v, %v, want %v", version, got, err, want)
				}
			}
			// A later patch than the table knows is classified by its line.
			for _, later := range []struct{ version, last string }{{"19.2.9", "19.2.8"}, {"20.2.9", "20.2.6"}, {"21.2.9", "21.2.2"}} {
				want := slices.Contains(supported, later.last)
				if got, err := harness.ClassifyRelease(row, later.version); err != nil || got != want {
					t.Errorf("Ceph %s: got %v, %v, want %v as on %s", later.version, got, err, want, later.last)
				}
			}
		})
	}
}

// TestReleaseCapabilityRefusesVersions checks that a release without an
// expectation, an unstable patch and an unparseable version are explicit
// errors, and never evidence that the release lacks a feature.
func TestReleaseCapabilityRefusesVersions(t *testing.T) {
	for id, row := range harness.ReleaseCapabilities {
		refused := map[string]string{
			"17.2.9": "no expectation for Ceph 17.2.9", "17.2.10": "no expectation for Ceph 17.2.10",
			"18.2.9": "no expectation for Ceph 18.2.9", "22.2.0": "no expectation for Ceph 22.2.0",
			"": "unrecognized Ceph release", "20.2": "unrecognized Ceph release", "v20.2.4": "unrecognized Ceph release",
		}
		switch {
		case row.Detect != nil:
			refused = map[string]string{"20.2.4": "is detected, not classified by release"}
		case id == harness.CapabilityRGWAccountUserModePipe:
			refused["18.2.7"] = "no expectation for Ceph 18.2.7"
		case row.FirstPatch != nil:
			refused["19.1.0"] = "not a stable patch release"
		}
		t.Run(string(id), func(t *testing.T) {
			for version, want := range refused {
				if got, err := harness.ClassifyRelease(row, version); err == nil || !strings.Contains(err.Error(), want) {
					t.Errorf("Ceph %q: got %v, %v; want error %q", version, got, err, want)
				}
			}
		})
	}
}

// TestUniformRelease accepts one release of every daemon, which must be that
// of the essential image.
func TestUniformRelease(t *testing.T) {
	const tentacle = "ceph version 20.2.4 (7f793731f1b39eb4f465e960113d2363c311b964) tentacle (stable - RelWithDebInfo)"
	const squid = "ceph version 19.2.5 (aa4a4a4a) squid (stable)"
	uniform := `{"mon":{"` + tentacle + `":1},"overall":{"` + tentacle + `":6}}`
	if err := harness.UniformRelease([]byte(uniform), "20.2.4"); err != nil {
		t.Fatal(err)
	}
	for data, want := range map[string]string{
		`{"overall":{"` + tentacle + `":5,"` + squid + `":1}}`: "mixed-release cluster",
		uniform:                         "mixed-release cluster", // against a 19.2.5 essential image below
		`{"overall":{}}`:                "no daemon releases",
		`not json`:                      "no daemon releases",
		`{"overall":{"ceph 20.2.4":1}}`: "unrecognized daemon release",
	} {
		control := "20.2.4"
		if data == uniform {
			control = "19.2.5"
		}
		if err := harness.UniformRelease([]byte(data), control); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("uniformRelease(%s, %s) = %v, want %q", data, control, err, want)
		}
	}
}
