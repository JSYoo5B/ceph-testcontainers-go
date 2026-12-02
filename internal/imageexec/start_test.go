package imageexec

import (
	"context"
	"errors"
	"github.com/moby/moby/api/types/container"
	"io"
	"strings"
	"testing"
)

func TestMissingExecutableRequiresRuntimeExecEvidence(t *testing.T) {
	for _, text := range []string{`exec: "sleep": executable file not found in $PATH`, `unable to start container process: exec: "/bin/sleep": stat /bin/sleep: no such file or directory`} {
		if !MissingExecutable(errors.New(text)) {
			t.Fatalf("missing entrypoint unrecognized: %s", text)
		}
	}
	for _, text := range []string{"manifest unknown", "no such file or directory", "volume mount: no such file or directory", "registry unauthorized", "OCI runtime create failed: operation not permitted"} {
		if MissingExecutable(errors.New(text)) {
			t.Fatalf("unrelated failure judged as a missing executable: %s", text)
		}
	}
	if MissingExecutable(nil) {
		t.Fatal("nil error judged missing")
	}
}

// initContainer supplies recorded container state/logs to check that an
// init failure is conclusive only with the corresponding stopped exit state.
//
//testdouble:unit-substitute
type initContainer struct {
	state   *container.State
	text    string
	failure error
}

func (c initContainer) Inspect(context.Context) (*container.InspectResponse, error) {
	return &container.InspectResponse{State: c.state}, c.failure
}
func (c initContainer) Logs(context.Context) (io.ReadCloser, error) {
	return io.NopCloser(strings.NewReader(c.text)), c.failure
}

func TestContainerFailureRequiresStoppedInitExecEvidence(t *testing.T) {
	fatal := "[FATAL tini (7)] exec sleep failed: No such file or directory"
	for _, test := range []struct {
		state *container.State
		text  string
		want  bool
	}{
		{&container.State{ExitCode: 127}, fatal, true},
		{&container.State{Running: true, ExitCode: 127}, fatal, false},
		{&container.State{ExitCode: 1}, fatal, false},
		{&container.State{ExitCode: 127}, "No such file or directory", false},
		{&container.State{ExitCode: 127}, "[FATAL tini (7)] exec sleep failed: Permission denied", false},
		{nil, fatal, false},
	} {
		if got := ContainerFailure(t.Context(), initContainer{state: test.state, text: test.text}); got != test.want {
			t.Fatalf("state=%+v text=%q got=%t", test.state, test.text, got)
		}
	}
	if ContainerFailure(t.Context(), initContainer{state: &container.State{ExitCode: 127}, text: fatal, failure: errors.New("transport unavailable")}) {
		t.Fatal("transport failure proved missing entrypoint")
	}
}
