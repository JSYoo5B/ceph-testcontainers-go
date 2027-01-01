package harness

import (
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/qualified"
)

func TestTimingProfileSkipSaysWhy(t *testing.T) {
	profile := qualified.TimingProfile{Name: "Polling", Accepted: []string{"20.2.6"}, Refused: map[string]string{"21.2.2": "the daemon ignores it"}}
	if reason := timingProfileSkip(profile, "20.2.6"); reason != "" {
		t.Errorf("accepted patch skipped: %q", reason)
	}
	for release, want := range map[string]string{"21.2.2": "the daemon ignores it", "20.2.5": "accepted patches are 20.2.6"} {
		if reason := timingProfileSkip(profile, release); !strings.HasPrefix(reason, "not applicable: ") || !strings.Contains(reason, release) || !strings.Contains(reason, want) {
			t.Errorf("Ceph %s: %q", release, reason)
		}
	}
}
