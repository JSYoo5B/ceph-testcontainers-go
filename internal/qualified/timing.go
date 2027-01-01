// Package qualified lists the Ceph patches on which the release-bound
// features of the library were measured: the daemon timing profiles and the
// resource estimates of preflight. Each list is written only here. A new
// supported patch stays in a list only after native runs on exactly that
// patch, or is refused with the reason
// (docs/contributing/ci.md#supported-releases).
package qualified

import "slices"

// TimingProfile is the record of one daemon timing profile. The profiles have
// separate lists because their evidence is separate.
type TimingProfile struct {
	// Name is the field that selects the profile.
	Name string
	// Accepted are the patches on which Tests passed through the accepted path.
	Accepted []string
	// Refused are supported patches on which the profile does not work, each
	// with the measured reason.
	Refused map[string]string
	// Tests are the native tests that qualify a patch.
	Tests []string
}

// Accepts reports whether the profile was qualified on exactly this patch.
func (p TimingProfile) Accepts(release string) bool { return slices.Contains(p.Accepted, release) }

var (
	// DirectoryPins is cephfs.TimingProfile.DirectoryPins, judged by the MDS.
	DirectoryPins = TimingProfile{
		Name:     "DirectoryPins",
		Accepted: []string{"19.2.5", "19.2.7", "19.2.8", "20.2.4", "20.2.5", "20.2.6", "21.2.1", "21.2.2"},
		Tests:    []string{"TestCephFSPinTimingQualification"},
	}
	// JournalPolling is rbd/mirror.TimingProfile.JournalPolling, judged by rbd-mirror.
	JournalPolling = TimingProfile{
		Name:     "JournalPolling",
		Accepted: []string{"19.2.7", "19.2.8", "20.2.4", "20.2.5", "20.2.6", "21.2.1", "21.2.2"},
		Tests:    []string{"TestRBDJournalTimingProfile", "TestRBDJournalPollingTiming"},
	}
	// IncrementalSync is rgw/multisite.TimingProfile.IncrementalSync, judged by radosgw.
	IncrementalSync = TimingProfile{
		Name:     "IncrementalSync",
		Accepted: []string{"19.2.7", "19.2.8", "20.2.4", "20.2.5", "20.2.6", "21.2.1", "21.2.2"},
		Tests: []string{"TestRGWStartupPollTimingProfile", "TestRGWTopologyStartupTimingEffectiveValues",
			"TestRGWIncrementalPollTimingQualification"},
	}
)
