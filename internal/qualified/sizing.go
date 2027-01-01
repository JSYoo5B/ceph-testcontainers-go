package qualified

import (
	"maps"
	"slices"
	"strings"
)

// Sizing is what the resource measurements of one Ceph patch established.
// The demand itself is in ceph/preflight.
type Sizing struct {
	// Measured is the patch that was measured.
	Measured string
	// Decision says why the numbers of Measured are used for another patch. It
	// is empty for the measured patch itself.
	Decision string
	// ManagerMiB is the memory of each manager beyond the common allowance.
	ManagerMiB int
	// Desktop says that the Docker Desktop linux/arm64 sample covers it too.
	Desktop bool
	// IdleRBD says that the idle and regional RBD samples cover it too.
	IdleRBD bool
}

var measured = []Sizing{
	{Measured: "19.2.7", ManagerMiB: 256},
	{Measured: "20.2.5", Desktop: true, IdleRBD: true},
}

// reused are the patches that take the numbers of a measured patch of their
// release line, each with the written decision.
var reused = map[string]struct{ measured, decision string }{
	"19.2.8": {"19.2.7", "next patch of the same line, with the same daemons, fixture settings and rounded allowances"},
	"20.2.6": {"20.2.5", "next patch of the same line, with the same daemons, fixture settings and rounded allowances"},
}

// Unsized are the supported patches without an estimate, each with the reason.
var Unsized = map[string]string{
	"21.2.2": "no patch of the 21.2 line has been measured",
}

// SizingOf returns the measurements that apply to a patch.
func SizingOf(release string) (Sizing, bool) {
	from := reused[release]
	for _, sizing := range measured {
		if sizing.Measured == release {
			return sizing, true
		}
		if sizing.Measured == from.measured {
			sizing.Decision = from.decision
			return sizing, true
		}
	}
	return Sizing{}, false
}

// Sized lists the patches with an estimate, the measured ones first.
func Sized() []string {
	var releases []string
	for _, sizing := range measured {
		releases = append(releases, sizing.Measured)
	}
	return append(releases, slices.Sorted(maps.Keys(reused))...)
}

// SizedText names the patches with an estimate that covers accepts, and the
// patch whose numbers each uses if that is another one.
func SizedText(covers func(Sizing) bool) string {
	var names []string
	for _, release := range Sized() {
		sizing, _ := SizingOf(release)
		if !covers(sizing) {
			continue
		}
		if sizing.Measured != release {
			release += " (with the numbers of " + sizing.Measured + ")"
		}
		names = append(names, release)
	}
	return strings.Join(names, ", ")
}
