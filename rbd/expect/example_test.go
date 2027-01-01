package expect_test

import (
	"context"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
)

// After the leader stops, the survivor must lead while the stopped member
// stays in the cohort. The evaluation names what the observation lacks.
func ExampleReceivers_Evaluate() {
	observed := mirror.ReceiverStatus{
		Pool: "volumes", ExpectedDaemons: []string{"a", "b"},
		Daemons: map[string]mirror.ReceiverDaemonStatus{
			"a": {ContainerID: "cid-a", InstanceID: "4101", PoolState: "running", Running: true, NamespaceDiscovered: true, Leader: true},
			"b": {ContainerID: "cid-b"},
		},
		LeaderDaemonName: "a", LeaderInstanceID: "4101", Instances: []string{"4101", "4102"},
		DaemonProblems: map[string]string{"a": "receiver-membership-converging", "b": "receiver-not-running"},
	}
	result, err := expect.Receivers{Select: []expect.ReceiverDaemon{{Name: "a"}, {Name: "b", Running: true}}, Leader: "b"}.Evaluate(observed)
	if err != nil {
		panic(err) // invalid expectation or malformed observation: no verdict
	}
	fmt.Println(result.Matched)
	fmt.Println(result)
	// Output:
	// false
	// receivers [a(stopped) b] leader=b in cohort [a b]: a running: want stopped, observed running; b running: want running, observed stopped; cohort leader: want b, observed a
}

// A receiver restart must leave the image pair in place and replay it
// through a new receiving instance.
func ExampleMirrorImage_Evaluate() {
	baseline := mirror.ImageStatus{
		Pool: "volumes", Name: "volume", Mode: mirror.ModeJournal,
		GlobalID: "6c1b8f9e-0000-4000-8000-000000000001", SourceImageID: "1a2b", DestinationImageID: "3c4d",
		SourcePrimary: true, SourceMirrorState: "enabled", DestinationMirrorState: "enabled",
		State: "up+replaying", DaemonName: "a", InstanceID: "4101", ReplayReady: true,
	}
	restarted := baseline
	restarted.State, restarted.ReplayReady = "up+starting_replay", false
	result, err := expect.MirrorImage{Select: baseline, Replaying: true, NewInstance: true}.Evaluate(restarted)
	if err != nil {
		panic(err)
	}
	fmt.Println(result)
	// Output:
	// image volumes/:/volume want replaying=true new instance: replay: want true, observed false; state: want up+replaying, observed up+starting_replay; instance: want other than 4101, observed 4101
}

// After a lock handoff the new owner must hold the exclusive lock and watch
// the image, and the former owner's watch must be gone. The two native reads
// behind the observation can disagree during the handoff, so the test decides
// whether to read again.
func ExampleImageClients_Evaluate() {
	observed := rbd.ImageClientStatus{
		Watchers: []rbd.ImageWatcher{{Address: "10.0.0.1:0/1001", ClientID: 4101, Cookie: 91}},
		Locks:    []rbd.ImageLock{{ID: "auto 92", Locker: "client.4102", Address: "10.0.0.2:0/2001", Managed: true}},
	}
	result, err := expect.ImageClients{
		Lock: expect.ExclusiveLockHeld, Owner: "client.4102", OwnerWatches: true, Departed: []string{"10.0.0.1:0/1001"},
	}.Evaluate(observed)
	if err != nil {
		panic(err)
	}
	fmt.Println(result)
	// Output:
	// image clients want lock=held owner=client.4102 owner-watches departed=[10.0.0.1:0/1001]: owner-watch: want 10.0.0.2:0/2001 among watchers [10.0.0.1:0/1001]; departed: 10.0.0.1:0/1001 still watches
}

// Two handles of one client connection watch an image at one address. After
// the first handle released the lock to the second, a read of the watchers
// from before the handoff and one of the locks from after it still agree on
// the address. Only the watch cookie shows that the old watch is not the new
// owner's. Check the read error first: a failed lock read returns the watchers
// it already has, which are not an observation to evaluate.
func ExampleImageClients_Evaluate_watchInstance() {
	read := func() (*rbd.ImageClientStatus, error) { // rbd.ImageClients in a test
		return &rbd.ImageClientStatus{
			Watchers: []rbd.ImageWatcher{{Address: "10.0.0.1:0/1001", ClientID: 4101, Cookie: 91}},
			Locks:    []rbd.ImageLock{{ID: "auto 92", Locker: "client.4101", Address: "10.0.0.1:0/1001", Managed: true}},
		}, nil
	}
	observed, err := read()
	if err != nil {
		panic(err)
	}
	for _, want := range []expect.ImageClients{
		{Lock: expect.ExclusiveLockHeld, OwnerWatches: true},
		{Lock: expect.ExclusiveLockHeld, OwnerWatchInstance: true},
	} {
		result, err := want.Evaluate(*observed)
		if err != nil {
			panic(err)
		}
		fmt.Println(result)
	}
	// Even a match proves neither fencing nor write access.

	// Output:
	// image clients want lock=held owner-watches: match
	// image clients want lock=held owner-watch-instance: owner-watch-instance: want 10.0.0.1:0/1001 client.4101 cookie=92 among watchers [10.0.0.1:0/1001 client.4101 cookie=91]
}

// The receiver restarted while it copied source snapshot 7. The same
// destination snapshot must finish; a newer one says nothing about it.
func ExampleMirrorSnapshot_Evaluate() {
	checkpoint := mirror.SnapshotCheckpoint{
		Pool: "volumes", Name: "volume", GlobalID: "6c1b8f9e-0000-4000-8000-000000000001",
		SourceImageID: "1a2b", DestinationImageID: "3c4d",
		SourceMirrorUUID: "0d5e7c11-0000-4000-8000-000000000002", SnapshotID: 7,
	}
	unfinished := false
	observed := mirror.SnapshotCopy{Checkpoint: checkpoint, LocalID: 4, Complete: &unfinished}
	result, err := expect.MirrorSnapshot{Checkpoint: checkpoint, Complete: true, LocalID: 4}.Evaluate(observed)
	if err != nil {
		panic(err)
	}
	fmt.Println(result)
	// Output:
	// mirror snapshot volumes/:/volume@7 want complete copy=4: incomplete of source snapshot 7: want complete, observed incomplete
}

// Take the checkpoint once, before the outage, and ask every retry about that
// same value. Choosing the newest snapshot again on each poll would accept a
// later one that completed. Supply a snapshot-mode link and a client that
// compares the destination's bytes. This example is compiled, not run.
func ExampleMirrorSnapshot() {
	exercise := func(ctx context.Context, link *mirror.Container, outage, verify func(context.Context) error) error {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
		defer cancel()
		out, err := link.SourceRBD(ctx, "mirror", "image", "snapshot", "volumes/volume")
		if err != nil {
			return err
		}
		var id uint64
		if _, err := fmt.Sscanf(string(out), "Snapshot ID: %d", &id); err != nil {
			return err
		}
		checkpoint, err := link.SnapshotCheckpoint(ctx, "volume", id)
		if err != nil {
			return err
		}
		if err := outage(ctx); err != nil {
			return err
		}
		want := expect.MirrorSnapshot{Checkpoint: checkpoint, Complete: true}
		for {
			observed, err := link.SnapshotCopy(ctx, checkpoint)
			if err != nil {
				return err // a failed read is never a missing copy
			}
			result, err := want.Evaluate(observed)
			if err != nil {
				return err
			}
			if result.Matched {
				break
			}
			select {
			case <-ctx.Done():
				return fmt.Errorf("%v: %w", result, ctx.Err())
			case <-time.After(time.Second):
			}
		}
		// Completion proves neither the bytes nor a safe promotion.
		return verify(ctx)
	}
	_ = exercise
}
