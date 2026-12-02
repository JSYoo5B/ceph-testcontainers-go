// Package imageexec recognizes an explicit runtime refusal to execute an
// image's entrypoint. Registry and engine errors are not image evidence.
package imageexec

import (
	"context"
	"io"
	"regexp"
	"strings"
	"time"

	"github.com/moby/moby/api/types/container"
)

// ContainerSource reads the state and logs of an owned helper.
//
//testdouble:dependency-port
type ContainerSource interface {
	Inspect(context.Context) (*container.InspectResponse, error)
	Logs(context.Context) (io.ReadCloser, error)
}

// MissingExecutable reports the runtime's explicit missing-executable forms.
// It does not infer a missing binary from an arbitrary missing path or image.
func MissingExecutable(err error) bool {
	if err == nil {
		return false
	}
	text := strings.ToLower(err.Error())
	if strings.Contains(text, "exec: \"") && strings.Contains(text, "\": executable file not found in $path") {
		return true
	}
	return strings.Contains(text, "unable to start container process: exec:") &&
		strings.Contains(text, "no such file or directory")
}

// missingInitExecutable is init's complete fatal line, not a combination of
// unrelated log fragments. ContainerFailure also requires its stopped127 state.
var missingInitExecutable = regexp.MustCompile(`(?m)^\[FATAL tini \([0-9]+\)\] exec [^\r\n]+ failed: No such file or directory\r?$`)

// ContainerFailure recognizes init's explicit missing-entrypoint failure after
// Docker successfully started init itself. It observes only the supplied owned
// helper, allowing the start-to-exit transition and delayed log publication
// within one two-second budget. A verdict requires stopped127 plus init's
// complete fatal line. Other exits and inspection/read/transport errors remain
// inconclusive, as does cancellation or a transition that never finishes.
func ContainerFailure(ctx context.Context, ctr ContainerSource) bool {
	if ctx.Err() != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	retry := time.NewTicker(25 * time.Millisecond)
	defer retry.Stop()
	for {
		if ctx.Err() != nil {
			return false
		}
		inspected, err := ctr.Inspect(ctx)
		if err != nil || ctx.Err() != nil || inspected == nil || inspected.State == nil {
			return false
		}
		state := inspected.State
		if state.Error != "" {
			return false
		}
		pending := state.Running || state.Status == container.StateCreated || state.Status == container.StateRestarting || state.Restarting
		if !pending {
			if state.ExitCode != 127 {
				return false
			}
			logs, err := ctr.Logs(ctx)
			if err != nil {
				return false
			}
			raw, readErr := io.ReadAll(io.LimitReader(logs, 16<<10))
			_ = logs.Close()
			if readErr != nil || ctx.Err() != nil {
				return false
			}
			if missingInitExecutable.Match(raw) {
				return true
			}
		}
		select {
		case <-ctx.Done():
			return false
		case <-retry.C:
		}
	}
}
