package mirror_test

import (
	"context"
	"fmt"
	"time"

	rbdmirror "github.com/JSYoo5B/ceph-testcontainers-go/rbd/mirror"
)

// A journal receiver restart invalidates the baseline even if the same
// container comes back. Supply a single-receiver link with a replay-ready
// volume, a source write and an independent destination read that waits for
// the expected contents. This example is compiled, not run.
func ExampleContainer_ImageCounters() {
	exercise := func(ctx context.Context, link *rbdmirror.Container, write, verify func(context.Context) error) error {
		ctx, cancel := context.WithTimeout(ctx, 6*time.Minute)
		defer cancel()
		before, err := link.ImageCounters(ctx, "volume")
		if err != nil {
			return err
		}
		if before.Entries == nil {
			return fmt.Errorf("expected journal mode")
		}
		grace := 5 * time.Second
		if err := link.Stop(ctx, &grace); err != nil {
			return err
		}
		if err := write(ctx); err != nil {
			return err
		}
		if err := link.Start(ctx); err != nil {
			return err
		}
		if _, err := link.WaitReplayReady(ctx, "volume"); err != nil {
			return err
		}
		if err := verify(ctx); err != nil {
			return err
		}
		after, err := link.ImageCounters(ctx, "volume")
		if err != nil {
			return err
		}
		if before.Image.GlobalID != after.Image.GlobalID || before.Image.SourceImageID != after.Image.SourceImageID || before.Image.DestinationImageID != after.Image.DestinationImageID || after.Entries == nil {
			return fmt.Errorf("journal image changed")
		}
		// The new process starts its own totals. Never subtract the old count.
		if before.ContainerID == after.ContainerID && before.StartedAt == after.StartedAt {
			return fmt.Errorf("receiver restart not observed")
		}
		fmt.Println("entries on restarted receiver", *after.Entries)
		return nil
	}
	_ = exercise
}
