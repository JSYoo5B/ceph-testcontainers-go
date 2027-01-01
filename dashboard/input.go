package dashboard

import (
	"context"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
)

// runInputCommand owns its writer even when command admission fails before
// RunNativeCommand takes the input. Returning never leaves that writer waiting
// for the caller's longer-lived context. The admission result distinguishes a
// confirmed refusal from a command that might already have run.
func runInputCommand(ctx context.Context, c *ceph.Container, command ceph.NativeCommand, data []byte) (result ceph.NativeCommandResult, admitted bool, err error) {
	input := ceph.NewNativeInput()
	command.Input, command.MaxInput = input, len(data)
	writerCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer func() { _ = input.Close() }()
		_ = input.Write(writerCtx, data)
	}()
	defer func() {
		cancel()
		<-done
	}()
	result, err = c.RunNativeCommand(ctx, servicehook.CLI(c), command)
	return result, servicehook.NativeInputClaimed(input), err
}

// inputCommand runs a native Ceph command with a secret on standard input.
//
//testdouble:dependency-port
type inputCommand func(context.Context, *ceph.Container, string, []byte, ...string) error

// runWithInput runs a ceph CLI command in the control container with input as
// its standard input, so that secrets stay out of its arguments. The command
// runs once: unlike ceph.Container.Ceph, a native command is not run again
// when no MON answered within --connect-timeout, so it gets twice the 5
// seconds that the ceph package's own commands allow for each connection.
func runWithInput(ctx context.Context, c *ceph.Container, label string, input []byte, args ...string) error {
	result, _, err := runInputCommand(ctx, c, ceph.NativeCommand{
		Argv: append([]string{"ceph", "--connect-timeout", "10"}, args...), Timeout: time.Minute,
		MaxStdout: 64 << 10, MaxStderr: 64 << 10, Label: label,
	}, input)
	if err != nil {
		return err
	}
	if result.ExitCode != 0 {
		return servicehook.NativeFailure("ceph", result.ExitCode, nil, result.Stderr)
	}
	return nil
}
