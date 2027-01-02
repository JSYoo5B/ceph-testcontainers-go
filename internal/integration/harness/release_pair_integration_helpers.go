package harness

import (
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// supportedReleases are the patches that a local run uses for the release
// lines of ReleasePair. They follow RELEASES in tests.py, which
// test_release_defaults.py compares.
var supportedReleases = map[string]string{
	"19": "19.2.8",
	"20": "20.2.6",
	"21": "21.2.2",
}

// releaseNames are the names that the MONs use for a release line, such as in
// require_osd_release and min_mon_release_name.
var releaseNames = map[string]string{
	"18": "reef",
	"19": "squid",
	"20": "tentacle",
	"21": "umbrella",
}

// PairRelease is one of the two Ceph releases that a mixed test runs together.
type PairRelease struct {
	// Release is the version that every image of Images holds, such as 20.2.6.
	Release string
	// Name is the release name, such as tentacle.
	Name   string
	Images ceph.ImageSet
}

// ReleasePair returns the two Ceph releases of a test that runs both in one
// cluster, or in two clusters that work together, the older one first. pairs
// lists what the test runs on, each as "older+newer". A release line such as
// "19" stands for its supported patch. A full patch stays fixed, and a comment
// beside it says why.
//
// tests.py reads the call to plan the test, so write it in the test function
// itself, with string literals. CI runs the test once for each pair, with the
// older release in the CEPH_TEST_<ROLE>_IMAGE variables and the newer one in
// CEPH_TEST_OTHER_<ROLE>_IMAGE. A test that needs the newer release on the
// other side swaps the two itself. Without these variables the test runs the
// first of pairs.
func ReleasePair(t *testing.T, pairs ...string) (older, newer PairRelease) {
	t.Helper()
	older, newer, err := releasePair(os.Getenv, pairs)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("release pair %s+%s: %s and %s", older.Release, newer.Release, older.Images.Essential, newer.Images.Essential)
	return older, newer
}

func releasePair(getenv func(string) string, pairs []string) (older, newer PairRelease, err error) {
	if len(pairs) == 0 {
		return older, newer, fmt.Errorf("a mixed test names the pairs it runs on")
	}
	if getenv("CEPH_TEST_ESSENTIAL_IMAGE") == "" && getenv("CEPH_TEST_OTHER_ESSENTIAL_IMAGE") == "" {
		from, to, _ := strings.Cut(pairs[0], "+")
		return defaultPairRelease(from), defaultPairRelease(to), nil
	}
	if older, err = selectedPairRelease(getenv, "CEPH_TEST_"); err != nil {
		return older, newer, err
	}
	if newer, err = selectedPairRelease(getenv, "CEPH_TEST_OTHER_"); err != nil {
		return older, newer, err
	}
	for _, pair := range pairs {
		if from, to, ok := strings.Cut(pair, "+"); ok && onLine(older.Release, from) && onLine(newer.Release, to) {
			return older, newer, nil
		}
	}
	return older, newer, fmt.Errorf("the test runs on the pairs %v, not on %s+%s", pairs, older.Release, newer.Release)
}

// onLine reports whether release is the patch wanted, or on the line wanted.
func onLine(release, wanted string) bool {
	return release == wanted || !strings.Contains(wanted, ".") && strings.HasPrefix(release, wanted+".")
}

func pairRelease(release string, images ceph.ImageSet) PairRelease {
	line, _, _ := strings.Cut(release, ".")
	return PairRelease{Release: release, Name: releaseNames[line], Images: images}
}

func defaultPairRelease(wanted string) PairRelease {
	release := wanted
	if patch, ok := supportedReleases[wanted]; ok {
		release = patch
	}
	image := func(role string) string {
		return "ghcr.io/jsyoo5b/ceph-testcontainers-" + role + ":official-" + release
	}
	return pairRelease(release, ceph.ImageSet{Essential: image("essential"), Client: image("client"), CephFS: image("cephfs"), RBDAux: image("rbd-aux"), RGW: image("rgw")})
}

// selectedPairRelease reads one image set. Every image must be there, so that a
// job that lacks a release fails instead of running the other one twice.
func selectedPairRelease(getenv func(string) string, prefix string) (PairRelease, error) {
	var images ceph.ImageSet
	release := ""
	for _, role := range []struct {
		name  string
		image *string
	}{{"ESSENTIAL", &images.Essential}, {"CLIENT", &images.Client}, {"CEPHFS", &images.CephFS}, {"RBD_AUX", &images.RBDAux}, {"RGW", &images.RGW}} {
		variable := prefix + role.name + "_IMAGE"
		*role.image = getenv(variable)
		found := releaseTag.FindString(*role.image)
		if found == "" {
			return PairRelease{}, fmt.Errorf("a release pair needs %s with a Ceph release in its tag, got %q", variable, *role.image)
		}
		if release != "" && found != release {
			return PairRelease{}, fmt.Errorf("%s holds Ceph %s and the other roles %s", variable, found, release)
		}
		release = found
	}
	return pairRelease(release, images), nil
}
