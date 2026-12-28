package harness

import "testing"

func TestReleaseHas(t *testing.T) {
	first := []string{"17.2.8", "18.2.4"}
	for release, want := range map[string]bool{
		"17.2.7": false, "17.2.8": true,
		"18.2.2": false, "18.2.4": true, "18.2.8": true,
		"16.2.15": false, "19.2.0": true, "21.2.2": true,
	} {
		if got := releaseHas(release, first); got != want {
			t.Errorf("releaseHas(%s, %v) = %v, want %v", release, first, got, want)
		}
	}
}
