package finalize_test

import (
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/finalize"
)

// Evaluate alone would leave warm-up open across the restart. Finish it
// before the old daemon generation disappears. The interval between the
// two observations is outside both log windows.
func ExampleVerification_Finish() {
	testRestart := func(t *testing.T, f *finalize.Finalization, warmUp, restartAndWait, exercise func()) {
		ctx := t.Context()
		early, err := f.Verify(ctx, finalize.VerificationConfig{Name: "warm-up", ArchiveLogs: true})
		if err != nil {
			t.Fatal(err)
		}
		warmUp()
		report, err := early.Finish(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if report.Outcome != finalize.VerificationClean {
			t.Fatalf("warm-up: %s", report.Outcome)
		}
		restartAndWait()
		if _, err := f.Verify(ctx, finalize.VerificationConfig{Name: "recovery", ArchiveLogs: true}); err != nil {
			t.Fatal(err)
		}
		exercise()
		// The registered check evaluates recovery and reuses warm-up.
	}
	_ = testRestart
}
