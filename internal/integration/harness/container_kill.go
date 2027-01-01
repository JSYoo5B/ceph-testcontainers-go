package harness

import (
	"context"
	"fmt"
	"testing"
	"time"

	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// KillContainer ends the main process of ctr with SIGKILL and returns once
// Docker reports its exit by that signal. A Stop with a zero timeout is no
// replacement: Docker sends the stop signal first, and a Ceph daemon that
// handles it begins an orderly shutdown.
func KillContainer(t testing.TB, parent context.Context, name string, ctr testcontainers.Container) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 20*time.Second)
	defer cancel()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = docker.Close() }()
	if _, err := docker.ContainerKill(ctx, ctr.GetContainerID(), mobycl.ContainerKillOptions{Signal: "KILL"}); err != nil {
		t.Fatalf("kill %s: %v", name, err)
	}
	if err := waitKilled(ctx, ctr); err != nil {
		t.Fatalf("killed %s: %v", name, err)
	}
}

// sigkillExit is the exit code of a container whose process SIGKILL ended.
const sigkillExit = 137

func waitKilled(ctx context.Context, ctr testcontainers.Container) error {
	for {
		state, err := ctr.State(ctx)
		if err != nil {
			return err
		}
		if !state.Running {
			if state.ExitCode != sigkillExit {
				return fmt.Errorf("exit code %d, want %d: the process did not end by SIGKILL", state.ExitCode, sigkillExit)
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("still running: %w", ctx.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}
