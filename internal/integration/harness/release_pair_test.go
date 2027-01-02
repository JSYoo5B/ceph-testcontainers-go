package harness

import (
	"strings"
	"testing"
)

func pairVariables(older, newer string) map[string]string {
	variables := map[string]string{}
	for prefix, release := range map[string]string{"CEPH_TEST_": older, "CEPH_TEST_OTHER_": newer} {
		for _, role := range []string{"ESSENTIAL", "CLIENT", "CEPHFS", "RBD_AUX", "RGW"} {
			if release != "" {
				variables[prefix+role+"_IMAGE"] = "example.invalid/" + strings.ToLower(role) + ":v" + release
			}
		}
	}
	return variables
}

func TestReleasePairReadsBothImageSets(t *testing.T) {
	variables := pairVariables("19.2.9", "20.2.7")
	older, newer, err := releasePair(func(name string) string { return variables[name] }, []string{"20+21", "19+20"})
	if err != nil {
		t.Fatal(err)
	}
	if older.Release != "19.2.9" || older.Name != "squid" || older.Images.Client != "example.invalid/client:v19.2.9" {
		t.Fatalf("older release: %+v", older)
	}
	if newer.Release != "20.2.7" || newer.Name != "tentacle" || newer.Images.RGW != "example.invalid/rgw:v20.2.7" {
		t.Fatalf("newer release: %+v", newer)
	}
}

func TestReleasePairWithoutVariablesIsTheFirstPair(t *testing.T) {
	older, newer, err := releasePair(func(string) string { return "" }, []string{"20.2.3+20", "19+20"})
	if err != nil || older.Release != "20.2.3" || newer.Release != supportedReleases["20"] {
		t.Fatalf("%+v, %+v, %v", older, newer, err)
	}
	if want := "ghcr.io/jsyoo5b/ceph-testcontainers-cephfs:official-20.2.3"; older.Images.CephFS != want {
		t.Fatalf("CephFS image %s, want %s", older.Images.CephFS, want)
	}
}

// A job without the second release must fail. Running one release twice, or
// skipping, would look like a passed mixed test.
func TestReleasePairRefusesAnIncompleteSelection(t *testing.T) {
	differing := pairVariables("19.2.8", "20.2.6")
	differing["CEPH_TEST_OTHER_RGW_IMAGE"] = "example.invalid/rgw:v21.2.2"
	for name, test := range map[string]struct {
		variables map[string]string
		pairs     []string
		want      string
	}{
		"no second release": {pairVariables("20.2.6", ""), []string{"19+20"}, "CEPH_TEST_OTHER_ESSENTIAL_IMAGE"},
		"no first release":  {pairVariables("", "20.2.6"), []string{"19+20"}, "CEPH_TEST_ESSENTIAL_IMAGE"},
		"two releases":      {differing, []string{"19+20"}, "CEPH_TEST_OTHER_RGW_IMAGE holds Ceph 21.2.2"},
		"another pair":      {pairVariables("19.2.8", "20.2.6"), []string{"20+21", "19.2.9+20"}, "not on 19.2.8+20.2.6"},
		"no pair named":     {pairVariables("19.2.8", "20.2.6"), nil, "names the pairs"},
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := releasePair(func(name string) string { return test.variables[name] }, test.pairs)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error %v, want %q", err, test.want)
			}
		})
	}
}
