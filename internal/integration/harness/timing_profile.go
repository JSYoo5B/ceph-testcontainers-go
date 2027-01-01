package harness

import (
	"context"
	"os"
	"strings"
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/qualified"
	"github.com/testcontainers/testcontainers-go"
)

// NeedsTimingProfile skips a test of a timing profile on a daemon patch that
// the profile does not accept, and returns the patch otherwise. The patch is
// the one that binary reports in the image named by variable, because the
// profile judges that binary and a role image can differ from the cluster's.
// Nothing but a container without a daemon has started by then. That a profile
// refuses such a patch without a change is checked by the unit tests beside it.
func NeedsTimingProfile(t *testing.T, ctx context.Context, profile qualified.TimingProfile, variable, binary string) string {
	t.Helper()
	image, err := IntegrationImage(os.Getenv, variable)
	if err != nil {
		t.Fatal(err)
	}
	ctr, err := testcontainers.Run(ctx, image, ceph.WithIdleEntrypoint())
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatalf("start a container of %s: %v", image, err)
	}
	release := NativeBinaryRelease(t, ctx, ctr, binary)
	if err := ctr.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	if reason := timingProfileSkip(profile, release); reason != "" {
		t.Skip(reason)
	}
	return release
}

func timingProfileSkip(profile qualified.TimingProfile, release string) string {
	if profile.Accepts(release) {
		return ""
	}
	reason := profile.Refused[release]
	if reason == "" {
		reason = "accepted patches are " + strings.Join(profile.Accepted, ", ")
	}
	return "not applicable: the " + profile.Name + " timing profile refuses Ceph " + release + ": " + reason
}
