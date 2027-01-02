package ceph

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

// ErrNativeInputClosed reports a write to a NativeInput that was closed, or
// whose command no longer takes input.
var ErrNativeInputClosed = errors.New("native command input is closed")

// NativeInput is the standard input of one NativeCommand while it runs.
// Write sends data in order, and Close ends the input. The command gets
// exactly the bytes written, without a shell, an encoding or a terminal in
// between. Nothing that is written appears in arguments, the environment,
// files, errors, labels or diagnostics; the command's own output is returned
// as it wrote it, so a command that must not reveal its input must not echo
// it.
//
// Inside the container the supervisor reads what arrives at once, up to
// MaxInput, and passes it on as the command reads, so a command that reads
// slowly or not at all does not hold up Write. Its methods are safe for
// concurrent use.
type NativeInput struct {
	writes   chan supervised.InputWrite
	closed   chan struct{}
	finished chan struct{}
	close    sync.Once
	claimed  atomic.Bool
}

// NewNativeInput returns an open input for one NativeCommand.
//
//purpose:native
func NewNativeInput() *NativeInput {
	return &NativeInput{writes: make(chan supervised.InputWrite), closed: make(chan struct{}), finished: make(chan struct{})}
}

// Write sends data to the command's standard input after the data of earlier
// writes, and returns once the input stream to the container took all of it.
// A write before RunNativeCommand starts the command waits for it. ctx bounds
// that wait; when ctx ends after the stream took the data, Write returns ctx's
// error, and the command may still get the data, as
// NativeCommandResult.InputWritten tells. Write copies data before it returns.
//
// A write that would take the input past MaxInput is refused whole with an
// error that matches ErrInvalidRequest, and the input stays open. Once the
// input is closed, or the command ended or its input stream failed, Write
// returns an error that matches ErrNativeInputClosed. An empty write sends
// nothing.
//
//purpose:native
func (in *NativeInput) Write(ctx context.Context, data []byte) error {
	select {
	case <-in.closed:
		return ErrNativeInputClosed
	case <-in.finished:
		return ErrNativeInputClosed
	default:
	}
	if len(data) == 0 {
		return nil
	}
	done := make(chan error, 1)
	select {
	case in.writes <- supervised.InputWrite{Data: bytes.Clone(data), Done: done}:
	case <-in.closed:
		return ErrNativeInputClosed
	case <-in.finished:
		return ErrNativeInputClosed
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-done:
		switch {
		case errors.Is(err, supervised.ErrInputLimit):
			return invalidRequest("native command input: the write would exceed MaxInput")
		case err != nil:
			return fmt.Errorf("%w: %w", ErrNativeInputClosed, err)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Close ends the input: the command gets the end of input after every byte
// written before. Close is idempotent and never fails; a command that ended
// before is not affected.
//
//purpose:native
func (in *NativeInput) Close() error {
	in.close.Do(func() { close(in.closed) })
	return nil
}
