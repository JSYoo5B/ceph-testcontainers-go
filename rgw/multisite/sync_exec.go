package multisite

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mutation"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/testcontainers/testcontainers-go"
)

// settleSyncWrite runs before policy readback: observing the desired value does
// not prove that a dispatched writer has finished. topologyMu guards the fence.
func (f *Fixture) settleSyncWrite(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	return f.syncWrites.Wait(ctx)
}

// syncPolicyWrite runs a radosgw-admin write in zone's CLI client in
// zonegroup group, as gwbase.RunAdmin does, under its own bound after the
// caller cancels: only a reply of the supervisor establishes completion.
func (f *Fixture) syncPolicyWrite(ctx context.Context, zone *rgwZoneState, group string, args ...string) ([]byte, error) {
	if err := f.settleSyncWrite(ctx); err != nil {
		return nil, err
	}
	scope := f.zoneScope(zone, group)
	// Quincy uses the configured zonegroup ID even when resolving each
	// listed group by name during period update. Pin only the realm and
	// zone for this realm-wide scan so secondary groups are retained.
	if slices.Equal(args, []string{"period", "update"}) {
		release, err := f.clientRelease(ctx, zone)
		if err != nil {
			return nil, err
		}
		if release.Before(18) {
			scope.GroupID = ""
		}
	}
	argv := adminArgv(gwbase.CommandArgs(scope, args...))
	target := zone.client
	var output []byte
	err := mutation.Run(ctx, 2*time.Minute, func(runCtx context.Context) (bool, error) {
		report, limit, err := gwbase.RunAdmin(runCtx, nil, target, 0, argv)
		if err != nil {
			// The runner's errors carry no native output.
			return false, err
		}
		if report.TimedOut {
			return false, gwbase.AdminReportStderrFailure(report, limit)
		}
		if report.ExitCode != 0 {
			return true, fmt.Errorf("RGW sync policy command (%s): %w", nativeCommandName(args), gwbase.AdminReportStderrFailure(report, limit))
		}
		output = report.Stdout
		return true, nil
	})
	if err = f.syncWrites.Record(err); err != nil {
		return nil, err
	}
	return output, nil
}

func (f *Fixture) syncPolicyAdmin(ctx context.Context, zone *rgwZoneState, group string, args ...string) ([]byte, error) {
	if err := f.settleSyncWrite(ctx); err != nil {
		return nil, err
	}
	status := (len(args) >= 2 && args[0] == "sync" && args[1] == "status") || (len(args) >= 3 && args[0] == "bucket" && args[1] == "sync" && args[2] == "status")
	data, err := syncNativeExecMode(ctx, zone.client, status, adminArgv(gwbase.CommandArgs(f.zoneScope(zone, group), args...)))
	if err != nil {
		return nil, fmt.Errorf("RGW native command (%s): %w", nativeCommandName(args), err)
	}
	return data, nil
}

// nativeCommandName names the radosgw-admin command of args by its leading
// command words, such as "bucket sync status", so that a failure says which
// of a method's several commands failed. Options and their values, bucket
// names and metadata keys are left out.
func nativeCommandName(args []string) string {
	var words []string
	for _, arg := range args {
		if arg == "" || strings.IndexFunc(arg, func(r rune) bool { return (r < 'a' || r > 'z') && r != '-' }) >= 0 || arg[0] == '-' {
			break
		}
		words = append(words, arg)
	}
	return strings.Join(words, " ")
}

// rgwNoSuchBucket is the whole stderr of radosgw-admin for a bucket the zone
// does not know: RGW's ERR_NO_SUCH_BUCKET (2002), which libc does not name,
// with no stdout. Quincy 17.2.8 exits with the low byte of 2002 (210).
// Reef through Umbrella return 2 for the same bucket stats diagnostic.
var rgwNoSuchBucket = regexp.MustCompile(`\Afailure: \(2002\) Unknown error 2002: ?\n?\z`)

// rgwNoSuchBucketAnswer reports whether a failed command's exit status and
// output are that answer. Any other failure, including exit 2 with another
// diagnostic such as a missing keyring or configuration, is not.
func rgwNoSuchBucketAnswer(code int, stdout, stderr []byte) bool {
	return (code == 2 || code == 210) && len(stdout) == 0 && rgwNoSuchBucket.Match(stderr)
}

// noSuchBucketError is the redacted failure of a command that answered
// ERR_NO_SUCH_BUCKET. It carries only that decision, never the output, so no
// formatting of the error chain can recover what the command printed.
type noSuchBucketError struct{ error }

func (e noSuchBucketError) Unwrap() error { return e.error }

// syncNativeExecMode runs the scoped radosgw-admin command line argv in ctr,
// a zone's CLI client, as gwbase.RunAdmin does, and returns its standard
// output. A nonzero exit is reported as gwbase.AdminReportStderrFailure
// reports it: its *ceph.NativeFailure, whose errno comes from standard error
// alone, and, for a command that died of a signal, the signal, thread and
// frames, never its output. A status comparison that
// reported an error on standard error fails.
func syncNativeExecMode(ctx context.Context, ctr testcontainers.Container, status bool, argv []string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if ctr == nil {
		return nil, servicehook.Invalid(errors.New("RGW native CLI container is unavailable"))
	}
	report, limit, err := gwbase.RunAdmin(ctx, nil, ctr, 0, argv)
	if err != nil {
		return nil, err
	}
	if report.TimedOut {
		return nil, gwbase.AdminReportStderrFailure(report, limit)
	}
	if code := report.ExitCode; code != 0 {
		err := gwbase.AdminReportStderrFailure(report, limit)
		if rgwNoSuchBucketAnswer(code, report.Stdout, report.Stderr) {
			return nil, noSuchBucketError{err}
		}
		return nil, err
	}
	if status {
		warnings := strings.ToLower(string(report.Stderr))
		if strings.Contains(warnings, "error") || strings.Contains(warnings, "failed") {
			return nil, errors.New("RGW native sync comparison reported an error; output is redacted")
		}
	}
	return report.Stdout, nil
}
