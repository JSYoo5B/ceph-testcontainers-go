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
// image tag, so the test stops before any container starts. An image without a
// release in its tag runs the test.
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
