package harness

import (
	"testing"
)

// The release of the gateway decides an RGW row, in both directions and
// whatever the cluster runs.
func TestCapabilityIsJudgedByItsRole(t *testing.T) {
	gateway := func(release string) func(capabilityRole) string {
		return func(role capabilityRole) string {
			if role != roleGateway {
				t.Errorf("asked for the release of the %s", role)
			}
			return release
		}
	}
	// No real RGW row tells Ceph 20 from 21 yet.
	newest := releaseCapability{ID: "RGW behaviour of Ceph 21", Role: roleGateway, Releases: map[int]bool{19: false, 20: false, 21: true}}
	for _, test := range []struct {
		row              releaseCapability
		cluster, gateway string
		want             bool
	}{
		{newest, "20.2.6", "21.2.2", true},
		{newest, "21.2.2", "20.2.6", false},
		{ReleaseCapabilities[CapabilityRGWUserRateLimit], "20.2.6", "21.2.2", true},
		{ReleaseCapabilities[CapabilityRGWUserRateLimit], "21.2.2", "20.2.6", true},
		{ReleaseCapabilities[CapabilityRGWUserRateLimit], "19.2.8", "20.2.6", true},
		{ReleaseCapabilities[CapabilityRGWUserRateLimit], "20.2.6", "19.2.8", false},
	} {
		got, release, err := judgeCapability(test.row, test.cluster, gateway(test.gateway), nil)
		if err != nil || got != test.want || release != test.gateway {
			t.Errorf("%q with a %s gateway in a %s cluster = %v by %s, %v; want %v", test.row.ID, test.gateway, test.cluster, got, release, err, test.want)
		}
	}
}

// The refusals of these operations name the release of the part that refuses,
// and a cluster of several releases is judged by the same part.
func TestCapabilityRoles(t *testing.T) {
	want := map[capabilityID]capabilityRole{
		CapabilityFSVolumeInfo:           roleActiveManager,
		CapabilityCephFSPausePurging:     roleActiveManager,
		CapabilityCephFSCloneNoWait:      roleActiveManager,
		CapabilityCephFSCloneFailure:     roleActiveManager,
		CapabilityCephFSCustomMetadata:   roleActiveManager,
		CapabilityCephFSGroupInfo:        roleActiveManager,
		CapabilityCephFSScheduleMonths:   roleActiveManager,
		CapabilityCephFSQuiesce:          roleActiveManager,
		CapabilityRBDNamespaceMapping:    roleClient,
		CapabilityRGWAccountUserModePipe: roleGateway,
		CapabilityRGWOwnerTranslation:    roleGateway,
		CapabilityRGWUserRateLimit:       roleGateway,
	}
	for id, row := range ReleaseCapabilities {
		if row.Role != want[id] {
			t.Errorf("%q is decided by the %q, want %q", id, row.Role, want[id])
		}
	}
}

func TestCapabilityWithoutARoleIsJudgedByTheCluster(t *testing.T) {
	row := ReleaseCapabilities[CapabilityAlertsRecipientList]
	got, release, err := judgeCapability(row, "19.2.8", func(role capabilityRole) string {
		t.Errorf("asked for the release of the %q", role)
		return "20.2.6"
	}, nil)
	if err != nil || got || release != "19.2.8" {
		t.Fatalf("judged %v by %s, %v", got, release, err)
	}
}
