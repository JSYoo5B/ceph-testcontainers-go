package expect_test

import (
	"context"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/expect"
	cephfsmirror "github.com/JSYoo5B/ceph-testcontainers-go/cephfs/mirror"
)

// After daemon a is lost, daemon b alone must serve both directories. The
// evaluation of a takeover that is still in progress names what is missing,
// and keeps the stopped member in view.
func ExampleMirrorOwners_Evaluate() {
	a := cephfsmirror.DaemonIdentity{DaemonName: "a", ContainerID: "4f1c"}
	b := cephfsmirror.DaemonIdentity{DaemonName: "b", ContainerID: "9d02"}
	selection := cephfsmirror.DirectorySelection{ // from mirror.SelectDirectories
		SourceFilesystem: "tc-cephfs", DestinationFilesystem: "tc-cephfs", SourceFilesystemID: 1, DestinationFilesystemID: 1,
		PeerID: "02117353-8cd1-44db-976b-eb20609aa160", PeerGeneration: 1,
		Directories: []cephfsmirror.DirectoryRegistration{{Directory: "/logs", Generation: 1}, {Directory: "/media", Generation: 1}},
	}
	want := expect.MirrorOwners{Selection: selection, Owners: []cephfsmirror.DaemonIdentity{b}}
	observed := cephfsmirror.DirectoryAssignments{ // from mirror.DirectoryAssignments
		Selection: selection,
		Assignments: []cephfsmirror.DirectoryAssignment{
			{Directory: "/logs", MappingState: "mapped", InstanceID: "4266", Owner: b},
			{Directory: "/media", MappingState: "mapping"},
		},
		Daemons: []cephfsmirror.DaemonObservation{
			{DaemonIdentity: a, Problem: "not running"},
			{DaemonIdentity: b, InstanceID: "4266"},
		},
	}
	result, err := want.Evaluate(observed)
	if err != nil {
		panic(err) // invalid expectation or malformed observation: no verdict
	}
	fmt.Println(result.Matched)
	fmt.Println(result)
	// Output:
	// false
	// mirror owners want 2 directories on [b], daemon a unavailable (not running): /media unmapped: want daemon b, observed mapping
}

// A rebalance registers every directory again, so the test selects them after
// it. The assignments move one by one. The test polls until both daemons serve
// at least one directory and a failed query stays apart from the last
// mismatch. This example is compiled, not run.
func ExampleMirrorOwners_Evaluate_rebalance() {
	rebalance := func(ctx context.Context, mirror *cephfsmirror.Container) error {
		added, err := mirror.AddDaemon(ctx, "b")
		if err != nil {
			return err
		}
		if err := mirror.RebalanceDirectories(ctx); err != nil {
			return err
		}
		selection, err := mirror.SelectDirectories(ctx, "/logs", "/media")
		if err != nil {
			return err
		}
		want := expect.MirrorOwners{
			Selection: selection,
			Owners:    []cephfsmirror.DaemonIdentity{mirror.Daemons()[0].Identity(), added.Identity()},
		}
		ctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
		defer cancel()
		var last expect.MirrorOwnersEvaluation
		var queryErr error
		for {
			observed, err := mirror.DirectoryAssignments(ctx, selection)
			switch {
			case cephfsmirror.IsObservationGuard(err):
				return err // the selection no longer applies
			case err != nil:
				queryErr = err
			default:
				if last, err = want.Evaluate(observed); err != nil || last.Matched {
					return err
				}
			}
			select {
			case <-ctx.Done():
				return fmt.Errorf("directories not on both daemons: %v, last query error %v: %w", last, queryErr, ctx.Err())
			case <-time.After(time.Second):
			}
		}
	}
	_ = rebalance
}
