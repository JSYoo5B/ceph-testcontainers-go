package supervised

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/moby/moby/api/pkg/stdcopy"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// ErrInputLimit refuses a write that would take the input past its limit;
// nothing of it is written, and the input stays open.
var ErrInputLimit = errors.New("the write would exceed the input limit")

// ErrInputEnded reports a write that the command's input did not take: the
// command ended, or its input stream failed. Part of the data may have been
// written before.
var ErrInputEnded = errors.New("the command's input has ended")

// Input is the standard input of one RunInputWithExecCushion call.
type Input struct {
	// Limit bounds the bytes written to the command in all.
	Limit int64
	// Writes carries the data to write, in order. Each write is taken whole
	// or refused whole with ErrInputLimit.
	Writes <-chan InputWrite
	// Closed ends the input when it is closed: the command gets the end of
	// input after everything written before.
	Closed <-chan struct{}
	// Finished is closed once RunInputWithExecCushion takes no more writes.
	Finished chan<- struct{}
}

// InputWrite is one write to an Input. RunInputWithExecCushion owns Data once it took the
// write, and sends its outcome to Done, which must have room for it.
type InputWrite struct {
	Data []byte
	Done chan<- error
}

// Attachment is one started exec whose standard streams the caller holds.
type Attachment struct {
	// Input writes to the exec's standard input; CloseWrite ends it, and
	// Close closes the whole connection, which unblocks Input and Output.
	Input interface {
		io.Writer
		CloseWrite() error
		Close() error
	}
	// Output is the exec's stdout and stderr in Docker's multiplexed stream
	// format. EOF can also come from a closed transport.
	Output io.Reader
	// ExitCode returns a terminal exit code or an error if the exec's
	// completion cannot be confirmed.
	ExitCode func(context.Context) (int, error)
	// Release frees what the attachment holds, after Close.
	Release func()
}

// Attacher starts an exec with its standard input attached. A container that
// implements it runs RunInputWithExecCushion's supervisor itself; for any other the Docker
// engine runs it, in the container with the same ID.
type Attacher interface {
	AttachExec(ctx context.Context, cmd, env []string) (Attachment, error)
}

// dockerAttacher attaches to an exec through the Docker engine.
type dockerAttacher struct{ id string }

// hijacked is the attached connection of a Docker exec.
type hijacked struct{ *mobycl.HijackedResponse }

func (h hijacked) Write(p []byte) (int, error) { return h.Conn.Write(p) }

func (h hijacked) Close() error { return h.Conn.Close() }

func (a dockerAttacher) AttachExec(ctx context.Context, cmd, env []string) (Attachment, error) {
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		return Attachment{}, err
	}
	created, err := docker.ExecCreate(ctx, a.id, mobycl.ExecCreateOptions{
		AttachStdin: true, AttachStdout: true, AttachStderr: true, Env: env, Cmd: cmd})
	if err != nil {
		_ = docker.Close()
		return Attachment{}, fmt.Errorf("container exec create: %w", err)
	}
	attached, err := docker.ExecAttach(ctx, created.ID, mobycl.ExecAttachOptions{})
	if err != nil {
		_ = docker.Close()
		return Attachment{}, fmt.Errorf("container exec attach: %w", err)
	}
	return Attachment{
		Input:  hijacked{&attached.HijackedResponse},
		Output: attached.Reader,
		ExitCode: func(ctx context.Context) (int, error) {
			return inspectAttachedExit(ctx, docker.Client, created.ID)
		},
		Release: func() { _ = docker.Close() },
	}, nil
}

var errAttachedExecRunning = errors.New("attached exec is still running")

func inspectAttachedExit(ctx context.Context, docker *mobycl.Client, id string) (int, error) {
	inspected, err := docker.ExecInspect(ctx, id, mobycl.ExecInspectOptions{})
	if err != nil {
		return 0, fmt.Errorf("container exec inspect: %w", err)
	}
	if !inspected.Running {
		return inspected.ExitCode, nil
	}

	// Docker can close the stream before publishing the terminal exec state.
	// Allow that state to settle briefly before the caller cancels the marker.
	settle, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	retry := time.NewTicker(100 * time.Millisecond)
	defer retry.Stop()
	for {
		select {
		case <-settle.Done():
			return 0, errAttachedExecRunning
		case <-retry.C:
		}
		inspected, err = docker.ExecInspect(settle, id, mobycl.ExecInspectOptions{})
		switch {
		case settle.Err() != nil:
			return 0, errAttachedExecRunning
		case err != nil:
			return 0, fmt.Errorf("container exec inspect: %w", err)
		case !inspected.Running:
			return inspected.ExitCode, nil
		}
	}
}

// cappedBuffer keeps up to limit bytes and fails a write past it.
type cappedBuffer struct {
	data  []byte
	limit int
}

var errOversized = errors.New("supervisor output exceeds its envelope limit")

func (b *cappedBuffer) Write(p []byte) (int, error) {
	if len(b.data)+len(p) > b.limit {
		return 0, errOversized
	}
	b.data = append(b.data, p...)
	return len(p), nil
}

// RunInputWithExecCushion runs argv like RunWithExecCushion, with input as
// its standard input. The supervisor reads what is written at once, up to
// input.Limit, and passes it on as the command reads; see Script. Writes end
// when the command ends or the call returns, and it returns only after it
// stopped taking writes and its input and output work ended. The caller's
// deadline still bounds the whole attempt. Zero duration expires immediately,
// signals give negative exits, and cancellation through decoding wins even
// when the complete envelope has arrived.
//
// The exec runs through the target's Attacher, or the Docker engine. When the
// run ends before the supervisor does, the call closes the connection and
// Cancel stops the invocation inside the container, as in Run. A supervisor
// that a signal killed, or whose cleanup failed, leaves its invocation
// unconfirmed (see Unconfirmed) also when the run ended meanwhile.
func RunInputWithExecCushion(ctx context.Context, ctr testcontainers.Container, label string, processLimit, execCushion time.Duration, stdoutLimit, stderrLimit int, input Input, argv ...string) (Report, error) {
	// An incomplete input is refused below; it may have no Finished channel
	// to close.
	var finish sync.Once
	finished := func() {
		finish.Do(func() {
			if input.Finished != nil {
				close(input.Finished)
			}
		})
	}
	defer finished()
	return runBounded(ctx, ctr, label, processLimit, execCushion, stdoutLimit, stderrLimit, &inputDelivery{Input: input, finished: finished}, argv...)
}

type inputDelivery struct {
	Input
	finished func()
}

func (input *inputDelivery) attach(attempt context.Context, ctr testcontainers.Container, label, marker string, command, env []string, stdoutLimit, stderrLimit int) (int, io.Reader, *inputOutcome, error) {
	attacher, ok := ctr.(Attacher)
	if !ok {
		attacher = dockerAttacher{id: ctr.GetContainerID()}
	}
	attachment, err := attacher.AttachExec(attempt, command, env)
	if err != nil {
		return 0, nil, nil, &BackendError{Op: "exec " + label + " supervisor", Err: err}
	}
	defer attachment.Release()

	// The pump owns every write it took until it answered it. It stops at
	// the end of input, at a failed write, or when stop is closed; closing
	// the connection unblocks a write in progress.
	stop := make(chan struct{})
	pumped := make(chan struct{})
	outcome := &inputOutcome{}
	go func() {
		defer close(pumped)
		defer input.finished()
		for {
			select {
			case <-stop:
				return
			case <-input.Closed:
				outcome.closed = attachment.Input.CloseWrite() == nil
				return
			case write := <-input.Writes:
				if outcome.written+int64(len(write.Data)) > input.Limit {
					write.Done <- ErrInputLimit
					continue
				}
				written, err := attachment.Input.Write(write.Data)
				outcome.written += int64(written)
				if err != nil {
					write.Done <- ErrInputEnded
					return
				}
				write.Done <- nil
			}
		}
	}()
	read := make(chan error, 1)
	output := &cappedBuffer{limit: envelopeLimit(stdoutLimit, stderrLimit)}
	go func() {
		_, err := stdcopy.StdCopy(output, output, attachment.Output)
		read <- err
	}()
	// The output reader sends one result; it is received exactly once. The
	// run can end before the output, or just after it, as the connection
	// closes.
	var readErr error
	outputEnded := false
	select {
	case readErr = <-read:
		outputEnded = true
	case <-attempt.Done():
	}
	close(stop)
	_ = attachment.Input.Close()
	if !outputEnded {
		// The closed connection ends the reader, so its error carries
		// nothing; the supervisor may still run, so it is stopped inside the
		// container.
		_ = <-read
		<-pumped
		return 0, nil, nil, &BackendError{Op: "exec " + label + " supervisor", Err: attempt.Err()}
	}
	<-pumped
	// EOF alone cannot establish that the supervisor exited or cleaned up.
	// Inspect its exit under a separate bound because attempt may have ended
	// as the output did.
	const attachedExitInspectTimeout = 10 * time.Second
	inspectCtx, inspectCancel := context.WithTimeout(context.WithoutCancel(attempt), attachedExitInspectTimeout)
	defer inspectCancel()
	code, inspectErr := attachment.ExitCode(inspectCtx)
	if readErr != nil {
		// A container that could not run python3 answers with its own
		// message instead of the multiplexed stream.
		if inspectErr == nil && interpreterMissing(code) {
			return code, nil, nil, nil
		}
		var err error = &BackendError{Op: "read " + label + " supervisor", Err: readErr}
		if errors.Is(readErr, errOversized) {
			err = &ExitError{Label: label, Oversized: true, Marker: marker}
		}
		return 0, nil, nil, err
	}
	if inspectErr != nil {
		return 0, nil, nil, errors.Join(&BackendError{Op: "inspect " + label + " supervisor", Err: inspectErr}, attempt.Err())
	}
	return code, bytes.NewReader(output.data), outcome, nil
}
