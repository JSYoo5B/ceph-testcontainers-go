package integration_test

import (
	"strconv"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

// TestReleaseCapabilityTable checks the shared expectation table without a
// cluster: every row is either detected or lists each supported release, an
// unlisted patch is classified by its major release, and an unknown release,
// an unparseable version and a mixed-release cluster are explicit errors.
func TestReleaseCapabilityTable(t *testing.T) {
	for id, row := range harness.ReleaseCapabilities {
		if row.ID != id || id == "" {
			t.Fatalf("row %q has id %q", id, row.ID)
		}
		if (row.Detect == nil) == (row.Releases == nil) {
			t.Fatalf("capability %q must be either detected or classified by release", id)
		}
		if row.Detect == nil {
			want := false
			switch id {
			case harness.CapabilityBlueFSReservedLabels, harness.CapabilityLargeWAL, harness.CapabilityBlueFSHexExpansion,
				harness.CapabilityMONProcessAge, harness.CapabilityHeldReconnect, harness.CapabilityManagerDenialWithMethods,
				harness.CapabilityRGWQueue, harness.CapabilityRGWUserRateLimit, harness.CapabilityRGWSTSOutageAccessDenied:
				want = true
			}
			// Capabilities that arrived within the Quincy series.
			first := map[string]int{
				string(harness.CapabilityCephFSGroupInfo):            4,
				string(harness.CapabilityBlocklistRange):             1,
				string(harness.CapabilityCephFSCustomMetadata):       1,
				string(harness.CapabilityCephFSCloneFailure):         1,
				string(harness.CapabilityCephFSScheduleMonths):       8,
				string(harness.CapabilityCephFSMirrorRootMode):       7,
				string(harness.CapabilityRBDReadOnlyPoolMetadata):    7,
				string(harness.CapabilityRBDMirrorLastSnapshotBytes): 6,
				string(harness.CapabilityFSVolumeInfo):               4,
				string(harness.CapabilityKeyRotation):                6,
				string(harness.CapabilityRGWPlacementInlineData):     6,
				string(harness.CapabilityStretchWeightWarning):       8,
				string(harness.CapabilityMONRankRemoval):             6,
				string(harness.CapabilityRGWRoleTrustPolicyModify):   8,
				string(harness.CapabilityRGWSSES3Vault):              4,
				string(harness.CapabilityBlueFSSpilloverAlert):       7,
				string(harness.CapabilityMClockRecoveryBytes):        7,
			}
			arrived, within := first[string(id)]
			for patch := 0; patch <= 8; patch++ {
				want := want || within && patch >= arrived
				version := "17.2." + strconv.Itoa(patch)
				if got, err := harness.ClassifyRelease(row, version); err != nil || got != want {
					t.Fatalf("%s on %s: got %v, %v, want %v", id, version, got, err, want)
				}
			}
		}
		for _, major := range []int{19, 20, 21} {
			if _, listed := row.Releases[major]; row.Releases != nil && !listed {
				t.Fatalf("capability %q has no expectation for supported Ceph %d", id, major)
			}
		}
	}
	pipe := harness.ReleaseCapabilities[harness.CapabilityRGWAccountUserModePipe]
	for version, want := range map[string]bool{"19.2.5": false, "19.2.9": false, "20.2.4": true, "20.2.0": true, "21.2.0": true, "21.2.9": true} {
		if got, err := harness.ClassifyRelease(pipe, version); err != nil || got != want {
			t.Fatalf("classifyRelease(%q) = %v, %v; want %v", version, got, err, want)
		}
	}
	for version, want := range map[string]string{
		"22.2.0": "no expectation for Ceph 22.2.0", "18.2.7": "no expectation for Ceph 18.2.7",
		"": "unrecognized Ceph release", "20.2": "unrecognized Ceph release", "v20.2.4": "unrecognized Ceph release",
	} {
		if got, err := harness.ClassifyRelease(pipe, version); err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("classifyRelease(%q) = %v, %v; want error %q", version, got, err, want)
		}
	}
	rows := harness.ReleaseCapabilities
	if rows[harness.CapabilityCephFSMkdirNotDir].FirstPatch[19] != 4 ||
		rows[harness.CapabilityCephFSPausePurging].FirstPatch[19] != 5 {
		t.Fatal("the CephFS rows are not classified by their first Squid patch")
	}
	for id, row := range rows {
		switch id {
		case harness.CapabilityBlueFSReservedLabels, harness.CapabilityLargeWAL, harness.CapabilityBlueFSHexExpansion, harness.CapabilityMONProcessAge, harness.CapabilityHeldReconnect, harness.CapabilityServerReef, harness.CapabilityServerSquid:
			modern := id == harness.CapabilityServerReef || id == harness.CapabilityServerSquid
			for version, want := range map[string]bool{"17.2.8": !modern, "18.2.8": id == harness.CapabilityBlueFSReservedLabels || id == harness.CapabilityServerReef, "19.2.8": modern, "20.2.6": modern, "21.2.2": modern} {
				if got, err := harness.ClassifyRelease(row, version); err != nil || got != want {
					t.Fatalf("%s on %s: got %v, %v, want %v", id, version, got, err, want)
				}
			}
			for _, version := range []string{"17.2.9", "18.2.9"} {
				if _, err := harness.ClassifyRelease(row, version); err == nil {
					t.Fatalf("%s inferred %s", id, version)
				}
			}
		case harness.CapabilityRGWUpdateThumbprint, harness.CapabilityManagerDenialWithMethods:
			update := id == harness.CapabilityRGWUpdateThumbprint
			for version, want := range map[string]bool{
				"17.2.8": !update,
				"18.2.8": !update,
				"19.2.8": false,
				"20.2.6": update,
				"21.2.2": update,
			} {
				if got, err := harness.ClassifyRelease(row, version); err != nil || got != want {
					t.Fatalf("%s on %s: got %v, %v, want %v", id, version, got, err, want)
				}
			}
		case harness.CapabilityRGWQueue, harness.CapabilityRGWPending:
			for version, want := range map[string]bool{"17.2.8": id == harness.CapabilityRGWQueue, "18.2.8": true, "19.2.8": true, "20.2.6": true, "21.2.2": true} {
				if got, err := harness.ClassifyRelease(row, version); err != nil || got != want {
					t.Fatalf("%s on %s: got %v, %v, want %v", id, version, got, err, want)
				}
			}
			for _, version := range []string{"17.2.9", "17.2.10", "18.2.9"} {
				if _, err := harness.ClassifyRelease(row, version); err == nil {
					t.Fatalf("%s inferred %s", id, version)
				}
			}
		case harness.CapabilityRGWOwnerTranslation, harness.CapabilityRGWAccounts, harness.CapabilityRGWUserRateLimit, harness.CapabilityRGWDecimalTransactionID, harness.CapabilityRGWObjectManifest:
			for version, want := range map[string]bool{"17.2.8": id == harness.CapabilityRGWUserRateLimit, "18.2.8": id == harness.CapabilityRGWUserRateLimit, "19.2.8": id != harness.CapabilityRGWUserRateLimit, "20.2.6": true, "21.2.2": true} {
				if got, err := harness.ClassifyRelease(row, version); err != nil || got != want {
					t.Fatalf("%s on %s: got %v, %v, want %v", id, version, got, err, want)
				}
			}
			for _, version := range []string{"17.2.9", "17.2.10", "18.2.9"} {
				if _, err := harness.ClassifyRelease(row, version); err == nil {
					t.Fatalf("%s inferred %s", id, version)
				}
			}
		case harness.CapabilityRGWTopicInvalidArgument, harness.CapabilityRGWNotificationCleartext:
			for _, version := range []string{"18.2.0", "18.2.1", "18.2.2", "18.2.4", "18.2.5", "18.2.6", "18.2.7", "18.2.8", "19.2.0", "20.2.6", "21.2.2"} {
				if got, err := harness.ClassifyRelease(row, version); err != nil || !got {
					t.Fatalf("%s on %s: got %v, %v, want true", id, version, got, err)
				}
			}
		case harness.CapabilityRGWPolicyDeleteNoContent, harness.CapabilityCephFSPausePurging, harness.CapabilityPGUpmapPrimary, harness.CapabilityCephFSStandbyIsolation, harness.CapabilityCephFSQuiesce, harness.CapabilityCephFSMkdirNotDir:
			want := id != harness.CapabilityCephFSQuiesce && id != harness.CapabilityCephFSMkdirNotDir
			if got, err := harness.ClassifyRelease(row, "18.2.8"); err != nil || got != want {
				t.Fatalf("%s Reef: got %v, %v", id, got, err)
			}
			if id == harness.CapabilityRGWPolicyDeleteNoContent || id == harness.CapabilityCephFSStandbyIsolation || id == harness.CapabilityPGUpmapPrimary {
				if got, err := harness.ClassifyRelease(row, "17.2.8"); err != nil || got {
					t.Fatalf("%s Quincy: got %v, %v", id, got, err)
				}
			}
			for _, version := range []string{"17.2.9", "17.2.10", "18.2.9"} {
				if _, err := harness.ClassifyRelease(row, version); err == nil {
					t.Fatalf("%s inferred %s", id, version)
				}
			}
		}
		if row.FirstPatch == nil {
			continue
		}

		first := row.FirstPatch[19]
		for version, want := range map[string]bool{"19.2.0": false, "19.2." + strconv.Itoa(first-1): false, "19.2." + strconv.Itoa(first): true, "19.2.8": true, "20.2.0": id != harness.CapabilityCephFSMkdirNotDir, "20.2.1": true, "20.2.6": true, "21.2.0": true} {
			if got, err := harness.ClassifyRelease(row, version); err != nil || got != want {
				t.Fatalf("%s: classifyRelease(%q) = %v, %v; want %v", id, version, got, err, want)
			}
		}
		for _, version := range []string{"19.1.0", "18.2.9", "22.2.0", "19.2", ""} {
			if got, err := harness.ClassifyRelease(row, version); err == nil {
				t.Fatalf("%s: classifyRelease(%q) = %v without an error", id, version, got)
			}
		}
	}
	// Capabilities that changed within a release series.
	patches := map[string]map[string]bool{
		string(harness.CapabilityStretchWeightWarning): {
			"18.2.0": false, "18.2.1": true, "18.2.8": true,
			"19.2.0": true, "19.2.8": true, "20.2.6": true, "21.2.2": true,
		},
		string(harness.CapabilityAlertsRecipientList): {
			"17.2.6": false, "17.2.8": false, "18.2.0": false, "18.2.2": false, "18.2.8": false,
			"19.2.0": false, "19.2.8": false, "20.2.0": true, "21.2.2": true,
		},
		string(harness.CapabilityRGWTopicTransportMessage): {
			"18.2.0": false, "18.2.7": false, "18.2.8": false, "19.2.0": true, "20.2.6": true, "21.2.2": true,
		},
		string(harness.CapabilityRGWOIDCProviderRole): {
			"18.2.8": false, "19.2.0": true, "19.2.1": true, "19.2.2": true, "19.2.3": false,
			"19.2.8": false, "20.2.6": false, "21.2.2": false,
		},
		string(harness.CapabilityRGWSTSOutageAccessDenied): {
			"18.2.0": true, "18.2.7": true, "18.2.8": false,
			"19.2.0": true, "19.2.1": true, "19.2.2": true, "19.2.3": false,
			"19.2.8": false, "20.2.6": false, "21.2.2": false,
		},
		string(harness.CapabilityRGWThumbprintSelection): {
			"18.2.7": false, "18.2.8": true, "19.2.0": false, "19.2.1": false, "19.2.2": false,
			"19.2.3": true, "19.2.8": true, "20.2.6": true, "21.2.2": true,
		},
		string(harness.CapabilityManagerDenialWithMethods): {
			"19.2.0": true, "19.2.4": true, "19.2.5": true, "19.2.6": false, "19.2.7": false,
			"20.2.0": true, "20.2.1": true, "20.2.2": true, "20.2.3": true, "20.2.4": false, "20.2.5": false,
		},
		string(harness.CapabilityBlueFSReservedLabels): {
			"19.2.0": true, "19.2.1": true, "19.2.2": true, "19.2.3": false,
		},
		string(harness.CapabilityBlueFSHexExpansion): {
			"18.2.0": true, "18.2.7": true, "18.2.8": false,
			"19.2.0": true, "19.2.1": true, "19.2.2": true, "19.2.3": false,
		},
		string(harness.CapabilityBlueFSSpilloverAlert):   {"17.2.0": false, "17.2.6": false, "17.2.7": true, "18.2.0": true, "19.2.0": true, "20.2.6": true, "21.2.2": true},
		string(harness.CapabilityMClockRecoveryBytes):    {"17.2.0": false, "17.2.6": false, "17.2.7": true, "18.2.0": true, "19.2.0": true, "20.2.6": true, "21.2.2": true},
		string(harness.CapabilityMONProcessAge):          {"18.2.0": true, "18.2.4": true, "18.2.5": false},
		string(harness.CapabilityCephFSStandbyIsolation): {"18.2.0": false, "18.2.2": false, "18.2.4": true},
		string(harness.CapabilityRGWPolicyDeleteNoContent): {
			"18.2.0": false, "18.2.4": false, "18.2.5": true,
			"19.2.0": false, "19.2.1": false, "19.2.2": false, "19.2.3": true,
		},
		string(harness.CapabilityRGWPending):                 {"18.2.0": false, "18.2.4": false, "18.2.5": true},
		string(harness.CapabilityCephFSCloneNoWait):          {"17.2.6": false, "18.2.0": false, "18.2.2": false, "18.2.4": true, "18.2.8": true, "19.2.0": true, "20.2.6": true, "21.2.2": true},
		string(harness.CapabilityCephFSPausePurging):         {"18.2.0": false, "18.2.7": false, "18.2.8": true},
		string(harness.CapabilityRBDReadOnlyPoolMetadata):    {"17.2.2": false, "17.2.6": false, "17.2.7": true, "18.2.0": true, "19.2.0": true, "20.2.6": true, "21.2.2": true},
		string(harness.CapabilityRGWPlacementInlineData):     {"17.2.0": false, "17.2.5": false, "17.2.6": true, "17.2.8": true, "18.2.0": true, "20.2.6": true},
		string(harness.CapabilityRBDMirrorLastSnapshotBytes): {"17.2.3": false, "17.2.5": false, "17.2.6": true, "18.2.0": true},
		string(harness.CapabilityCephFSMirrorSnapshotBytes):  {"18.2.4": false, "18.2.5": true, "18.2.8": true, "19.2.0": false, "19.2.1": true},
		string(harness.CapabilityCephFSMirrorRootMode):       {"17.2.4": false, "17.2.6": false, "17.2.7": true, "18.2.0": false, "18.2.1": true},
		string(harness.CapabilityCounterSchema):              {"17.2.0": false, "17.2.4": false, "17.2.8": false, "18.2.0": true},
		string(harness.CapabilityCephFSGroupInfo):            {"17.2.0": false, "17.2.3": false, "17.2.4": true, "18.2.0": true},
		string(harness.CapabilityCephFSScheduleMonths):       {"17.2.0": false, "17.2.7": false, "17.2.8": true, "18.2.0": false, "18.2.2": false, "18.2.4": true},
	}
	for id, row := range rows {
		for version, want := range patches[string(id)] {
			if got, err := harness.ClassifyRelease(row, version); err != nil || got != want {
				t.Fatalf("%s on %s: got %v, %v, want %v", id, version, got, err, want)
			}
		}
	}
	if _, err := harness.ClassifyRelease(harness.ReleaseCapabilities[harness.CapabilityMessengerDump], "20.2.4"); err == nil {
		t.Fatal("a detected capability was classified by release")
	}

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
