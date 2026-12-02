// Package imageexec recognizes an explicit runtime refusal to execute an
// image's entrypoint. Registry and engine errors are not image evidence.
package imageexec

import (
	"context"
	"io"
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

// ContainerFailure recognizes init's explicit missing-entrypoint failure after
// Docker successfully started init itself. It reads only the supplied owned
// helper, requires a stopped exit-127 state and bounds both inspection and logs.
// Other startup, read, transport and permission failures remain inconclusive.
func ContainerFailure(ctx context.Context, ctr ContainerSource) bool {
	if ctx.Err() != nil {
		return false
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	inspected, err := ctr.Inspect(ctx)
	if err != nil || inspected == nil || inspected.State == nil || inspected.State.Running || inspected.State.ExitCode != 127 {
		return false
	}
	logs, err := ctr.Logs(ctx)
	if err != nil {
		return false
	}
	defer func() { _ = logs.Close() }()
	raw, err := io.ReadAll(io.LimitReader(logs, 16<<10))
	if err != nil || ctx.Err() != nil {
		return false
	}
	text := strings.ToLower(string(raw))
	return strings.Contains(text, "[fatal tini (") && strings.Contains(text, ")] exec ") && strings.Contains(text, " failed: no such file or directory")
}
