package multisite

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/mutation"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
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
