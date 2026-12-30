package integration_test

import (
	"context"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/preflight"
)

func assertRoleImageVerdict(t *testing.T, ctx context.Context, request preflight.ImageRequest, missing preflight.CheckKey, want preflight.State) *preflight.ImageReport {
	t.Helper()
	report, err := preflight.ObserveImages(ctx, request)
	if err != nil {
		t.Fatalf("image check %s: %v", request.Contract, err)
	}
	if report == nil || len(report.Images) != 1 || report.Images[0].Verdict() != want {
		t.Fatalf("image %s verdict: %#v", request.Contract, report)
	}
	if report.Images[0].Image != request.Image || report.Images[0].ImageID == "" {
		t.Fatal("image reference/identity was not recorded")
	}
	for _, check := range report.Images[0].Checks {
		state := preflight.StateObserved
		if check.Key == missing {
			state = preflight.StateUnavailable
		}
		if check.State != state || state == preflight.StateUnavailable && check.Kind != preflight.KindImage {
			t.Fatalf("requirement %s: state=%s kind=%s, want %s", check.Key, check.State, check.Kind, state)
		}
	}
	for _, helper := range report.Helpers {
		if !helper.Released || helper.Cleanup != "" {
			t.Fatalf("probe cleanup unconfirmed: %#v", helper)
		}
	}
	t.Logf("role image contract=%s expected=%s missing=%s helpers=%d", request.Contract, want, missing, len(report.Helpers))
	return report
}
