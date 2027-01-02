package harness

import (
	"os"
	"regexp"
	"strconv"
	"testing"
)

var releaseTag = regexp.MustCompile(`(\d+)\.(\d+)\.(\d+)$`)

// NeedsCeph skips a test whose premise the image under test lacks. first names
// the first patch of each stable series that has it, oldest series first: an
// older series lacks it, and a newer one has it. The release is the one in the
// tag of the essential image, so the test stops before any container starts. It
// says nothing about a role image of another release: a test that runs two
// releases takes them from ReleasePair. An image without a release in its tag
// runs the test.
//
// CI accepts a skip only when its reason starts with "not applicable: ", which
// says that the chosen release, image or network mode has nothing to test. Any
// other skip means that the runner lacks something, and fails the run.
func NeedsCeph(t *testing.T, premise string, first ...string) {
	t.Helper()
	image, err := IntegrationImage(os.Getenv, "CEPH_TEST_ESSENTIAL_IMAGE")
	if err != nil {
		t.Fatal(err)
	}
	if release := releaseTag.FindString(image); release != "" && !releaseHas(release, first) {
		t.Skipf("not applicable: Ceph %s lacks %s, which arrived in %v", release, premise, first)
	}
}

// OnlyCeph skips a test that is about one patch on any other one, before any
// container starts. CI plans no such patch by itself, so the reason tells how to
// ask for it.
func OnlyCeph(t *testing.T, premise, patch string) {
	t.Helper()
	image, err := IntegrationImage(os.Getenv, "CEPH_TEST_ESSENTIAL_IMAGE")
	if err != nil {
		t.Fatal(err)
	}
	if release := releaseTag.FindString(image); release != "" && release != patch {
		t.Skipf("not applicable: %s needs Ceph %s, not %s; name it with --release %s or `on %s`", premise, patch, release, patch, patch)
	}
}

func releaseHas(release string, first []string) bool {
	got := releaseNumbers(release)
	newest := 0
	for _, patch := range first {
		want := releaseNumbers(patch)
		if got[0] == want[0] {
			return got[1] > want[1] || got[1] == want[1] && got[2] >= want[2]
		}
		newest = max(newest, want[0])
	}
	return got[0] > newest
}

func releaseNumbers(release string) (numbers [3]int) {
	for i, digits := range releaseTag.FindStringSubmatch(release)[1:] {
		numbers[i], _ = strconv.Atoi(digits)
	}
	return numbers
}
