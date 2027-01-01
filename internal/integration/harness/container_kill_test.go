package harness

import (
	"context"
	"strings"
	"testing"

	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

// exitingContainer runs for the first state read and then has exited.
type exitingContainer struct {
	testcontainers.Container
	exit, reads int
}

func (c *exitingContainer) State(context.Context) (*container.State, error) {
	c.reads++
	return &container.State{Running: c.reads == 1, ExitCode: c.exit}, nil
}

func TestWaitKilledRequiresTheSignalExit(t *testing.T) {
	if err := waitKilled(t.Context(), &exitingContainer{exit: 137}); err != nil {
		t.Fatal(err)
	}
	for _, exit := range []int{0, 1, 143} {
		if err := waitKilled(t.Context(), &exitingContainer{exit: exit}); err == nil || !strings.Contains(err.Error(), "did not end by SIGKILL") {
			t.Errorf("exit code %d: %v", exit, err)
		}
	}
}
