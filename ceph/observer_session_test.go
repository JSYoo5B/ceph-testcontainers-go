package ceph

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

const observationSessionForeignFSID = "1d2e3f40-5a6b-4c7d-8e9f-a0b1c2d3e4f5"

// Usage, PGs and HealthDetails read through one observation session, so a
// valid FSID of another cluster ends each of them the same way: the internal
// read is marked as the end of the observation with the foreign-FSID cause,
// the one-shot error is the static text of the session and no error names
// the native FSID.
func TestObservationsEndTheSameWayOnAForeignFSID(t *testing.T) {
	reads := map[string]func(t *testing.T) (oneShot, internal error){
		"Usage": func(t *testing.T) (error, error) {
			cluster, ctr := newPoolUsageFixture()
			ctr.Output["fsid"] = observationSessionForeignFSID + "\n"
			_, oneShot := poolHandle(t, t.Context(), cluster, "fixture").Usage(t.Context())
			_, internal := poolHandle(t, t.Context(), cluster, "fixture").observeUsage(t.Context(), cluster)
			return oneShot, internal
		},
		"PGs": func(t *testing.T) (error, error) {
			cluster, ctr := newPoolPGFixture()
			ctr.outputs[0] = observationSessionForeignFSID + "\n"
			_, oneShot := poolHandle(t, t.Context(), cluster, "fixture").PGs(t.Context())
			ctr.calls = nil
			_, internal := poolHandle(t, t.Context(), cluster, "fixture").observePGs(t.Context(), cluster)
			return oneShot, internal
		},
		"HealthDetails": func(t *testing.T) (error, error) {
			cluster, ctr := newHealthDetailsFixture()
			ctr.outputs[0] = observationSessionForeignFSID + "\n"
			_, oneShot := (&Observer{target: cluster}).HealthDetails(t.Context())
			ctr.calls = nil
			_, internal := cluster.healthDetails(t.Context())
			return oneShot, internal
		},
	}
	for name, read := range reads {
		t.Run(name, func(t *testing.T) {
			oneShot, internal := read(t)
			if oneShot == nil || !strings.HasPrefix(oneShot.Error(), "native ") || !strings.Contains(oneShot.Error(), " FSID differs from the original cluster") {
				t.Fatalf("one-shot error = %v", oneShot)
			}
			if cause := observationEndCause(oneShot); cause != nil {
				t.Fatalf("the one-shot error keeps the end mark: %v", cause)
			}
			if cause := observationEndCause(internal); !errors.Is(cause, errForeignFSID) || !errors.Is(cause, ErrInvalidRequest) {
				t.Fatalf("the internal read is not ended by the foreign FSID: %v", internal)
			}
			for _, err := range []error{oneShot, internal} {
				if strings.Contains(err.Error(), observationSessionForeignFSID) {
					t.Fatalf("an error names the native FSID: %v", err)
				}
			}
		})
	}
}

// A failed native query is reported with the session's static text, without
// the native output, by every observation.
func TestObservationsOmitNativeOutputFromQueryErrors(t *testing.T) {
	const secret = "AQBsecretnativeoutput=="
	native := errors.New("native output " + secret)
	usage, usageCtr := newPoolUsageFixture()
	usageCtr.hook = func(_ context.Context, _ string, _ int) error { return native }
	_, usageErr := poolHandle(t, t.Context(), usage, "fixture").Usage(t.Context())
	pgs, pgsCtr := newPoolPGFixture()
	pgsCtr.hook = func(_ context.Context, _ int) error { return native }
	_, pgsErr := poolHandle(t, t.Context(), pgs, "fixture").PGs(t.Context())
	health, healthCtr := newHealthDetailsFixture()
	healthCtr.hook = func(_ context.Context, _ int) error { return native }
	_, healthErr := (&Observer{target: health}).HealthDetails(t.Context())
	for name, err := range map[string]error{"Usage": usageErr, "PGs": pgsErr, "HealthDetails": healthErr} {
		if err == nil || strings.Contains(err.Error(), secret) || !strings.HasSuffix(err.Error(), ": native query failed") {
			t.Fatalf("%s query error = %v", name, err)
		}
	}
}

// failingObservationControl answers the identity reads of the pool PG fixture
// and fails the native command that starts with fail.
type failingObservationControl struct {
	testcontainers.Container
	fail, reason string
}

func (ctr *failingObservationControl) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	command := strings.Join(args[3:], " ")
	switch {
	case strings.HasPrefix(command, ctr.fail):
		return 7, healthDetailsFixtureChannelStream(2, ctr.reason), nil
	case command == "fsid":
		return 0, healthDetailsFixtureStream(poolPGFixtureFSID + "\n"), nil
	case command == "osd dump --format json":
		return 0, healthDetailsFixtureStream(poolPGFixtureMap(poolPGFixturePool, 20)), nil
	}
	return 0, nil, errors.New("unexpected observation command")
}

// Every subject names its failed command and the exit code, without the
// arguments or the native reason, and keeps the native error's kind.
func TestObservationQueryErrorsNameTheCommandAndExitCode(t *testing.T) {
	const reason = "private-native-reason"
	for _, tc := range []struct {
		subject, command string
		read             func(context.Context, *Container) error
	}{
		{"CRUSH hierarchy", "osd crush dump", func(ctx context.Context, c *Container) error {
			_, err := (&Observer{target: c}).CRUSHHierarchy(ctx)
			return err
		}},
		{"full ratios", "osd dump", func(ctx context.Context, c *Container) error {
			_, err := (&Observer{target: c}).FullRatios(ctx)
			return err
		}},
		{"object placement", "osd map", func(ctx context.Context, c *Container) error {
			_, err := poolHandle(t, ctx, c, "fixture").ObjectPlacement(ctx, "private-namespace", "private-object")
			return err
		}},
		{"Ceph health", "health detail", func(ctx context.Context, c *Container) error {
			_, err := (&Observer{target: c}).HealthDetails(ctx)
			return err
		}},
		{"OSD capacity", "osd dump", func(ctx context.Context, c *Container) error {
			_, err := osdHandle(t, ctx, c, 0).Capacity(ctx)
			return err
		}},
		{"pool usage", "osd pool ls detail", func(ctx context.Context, c *Container) error {
			_, err := poolHandle(t, ctx, c, "fixture").Usage(ctx)
			return err
		}},
		{"pool PGs", "pg ls-by-pool", func(ctx context.Context, c *Container) error {
			_, err := poolHandle(t, ctx, c, "fixture").PGs(ctx)
			return err
		}},
		{"individual noout", "osd dump", func(ctx context.Context, c *Container) error {
			c.mu.Lock()
			defer c.mu.Unlock()
			_, _, _, err := overrideHooks{}.IndividualNoOut(ctx, c, 0)
			return err
		}},
	} {
		t.Run(tc.subject, func(t *testing.T) {
			c, _ := newPoolPGFixture()
			c.Container = &failingObservationControl{fail: tc.command, reason: reason}
			c.fleet.osdHandles.register(0, &OSDContainer{Container: newMonitorConfigArchive("osd-0", ""), ID: 0})
			err := tc.read(t.Context(), c)
			var failure *NativeFailure
			if err == nil || err.Error() != "observe "+tc.subject+" ("+tc.command+") exit 7: native query failed" || !errors.As(err, &failure) || failure.ExitCode != 7 {
				t.Fatalf("query error = %v", err)
			}
		})
	}
}
