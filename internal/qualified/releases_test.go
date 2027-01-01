package qualified

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

var patch = regexp.MustCompile(`\b\d+\.\d+\.\d+\b`)

func read(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "..", filepath.FromSlash(path)))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// supported reads RELEASES, the one list of supported releases.
func supported(t *testing.T) []string {
	t.Helper()
	line := regexp.MustCompile(`(?m)^RELEASES = \(.*\)$`).FindString(read(t, ".github/scripts/tests.py"))
	releases := patch.FindAllString(line, -1)
	if len(releases) == 0 {
		t.Fatal("no RELEASES in .github/scripts/tests.py")
	}
	return releases
}

func profiles() []TimingProfile {
	return []TimingProfile{DirectoryPins, JournalPolling, IncrementalSync}
}

func TestEverySupportedReleaseHasATimingRecord(t *testing.T) {
	for _, release := range supported(t) {
		for _, profile := range profiles() {
			if problem := unrecorded(profile, release); problem != "" {
				t.Error(problem)
			}
		}
	}
}

func unrecorded(profile TimingProfile, release string) string {
	reason, refused := profile.Refused[release]
	switch accepted := profile.Accepts(release); {
	case accepted && refused:
		return profile.Name + " both accepts and refuses Ceph " + release
	case refused && reason == "":
		return profile.Name + " refuses Ceph " + release + " without a reason"
	case !accepted && !refused:
		return profile.Name + " has no record for the supported Ceph " + release + ". Add it to Accepted in internal/qualified/timing.go on your branch, run " + strings.Join(profile.Tests, ", ") +
			" on it without a skip, then keep it or move it to Refused with the measured reason (docs/contributing/ci.md#supported-releases)"
	}
	return ""
}

func TestAnUnrecordedReleaseNamesTheWork(t *testing.T) {
	profile := TimingProfile{Name: "Polling", Accepted: []string{"20.2.6"}, Refused: map[string]string{"19.2.8": "ignored by the daemon", "21.2.2": ""}, Tests: []string{"TestPolling"}}
	for release, want := range map[string]string{"20.2.6": "", "19.2.8": "", "21.2.2": "without a reason", "20.2.7": "run TestPolling"} {
		got := unrecorded(profile, release)
		if (got == "") != (want == "") || !strings.Contains(got, want) || got != "" && (!strings.Contains(got, release) || !strings.Contains(got, profile.Name)) {
			t.Errorf("Ceph %s: %q, want %q", release, got, want)
		}
	}
	if profile.Accepts("20.2.60") || profile.Accepts("v20.2.6") || profile.Accepts("") {
		t.Error("accepted something other than the exact patch")
	}
}

// The guide lists the patches of each profile in one table row. The other
// pages link to it.
func TestTheTimingGuideListsTheSamePatches(t *testing.T) {
	guide := read(t, "docs/guides/daemon-timing.md")
	for _, profile := range profiles() {
		row := regexp.MustCompile("(?m)^\\| `" + profile.Name + "` \\|(.*)\\|(.*)\\|$").FindStringSubmatch(guide)
		if row == nil {
			t.Errorf("docs/guides/daemon-timing.md has no row for %s", profile.Name)
			continue
		}
		var refused []string
		for release := range profile.Refused {
			refused = append(refused, release)
		}
		slices.Sort(refused)
		if got := patch.FindAllString(row[1], -1); !slices.Equal(got, profile.Accepted) {
			t.Errorf("docs/guides/daemon-timing.md: %s accepts %v, the code accepts %v", profile.Name, got, profile.Accepted)
		}
		if got := patch.FindAllString(row[2], -1); !slices.Equal(got, refused) {
			t.Errorf("docs/guides/daemon-timing.md: %s refuses %v, the code refuses %v", profile.Name, got, refused)
		}
	}
}

func TestEverySupportedReleaseHasASizingRecord(t *testing.T) {
	guide := read(t, "docs/guides/ceph-preflight.md")
	_, section, _ := strings.Cut(guide, "\n## Estimate memory and disk\n")
	section, _, _ = strings.Cut(section, "\n```")
	for _, release := range supported(t) {
		sizing, sized := SizingOf(release)
		reason, unsized := Unsized[release]
		switch {
		case sized == unsized || unsized && reason == "":
			t.Errorf("Ceph %s needs either a measurement or a decision in measured or reused, or a reason in Unsized (internal/qualified/sizing.go)", release)
		case sized && sizing.Measured != release && sizing.Decision == "":
			t.Errorf("Ceph %s uses the numbers of %s without a written decision", release, sizing.Measured)
		}
		if !slices.Contains(patch.FindAllString(section, -1), release) {
			t.Errorf("the introduction of Estimate memory and disk in docs/guides/ceph-preflight.md does not name Ceph %s", release)
		}
	}
}
