package blockio

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	control "github.com/JSYoo5B/ceph-testcontainers-go/internal/blockio"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

var errPending = failure(nil, "owned kernel operation has not settled; backend retained")

func (b *Container) command(ctx context.Context, args ...string) ([]byte, error) {
	if b.nativeCommand != nil {
		raw, err := b.nativeCommand(ctx, args...)
		return raw, commandError(ctx, err)
	}
	result, err := supervised.Command(ctx, b.Container, "block I/O keeper", 5*time.Second, 64<<10, 8<<10, args...)
	if err != nil {
		return nil, commandError(ctx, err)
	}
	if result.ExitCode != 0 {
		return nil, fmt.Errorf("block I/O keeper: %w", faulthook.NativeFailure(args[0], result.ExitCode, nil, result.Stderr))
	}
	return result.Stdout, nil
}

func commandError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return errors.Join(ctx.Err(), err)
	}
	if supervised.MissingPython(err) {
		return failure(ceph.ErrImageCapability, "keeper cannot execute the Python supervisor: %w", err)
	}
	if errors.As(err, new(*supervised.BackendError)) {
		return servicehook.ClassifyExec(ctx, err)
	}
	return err
}

func (b *Container) control(ctx context.Context, action string, args ...string) (control.View, error) {
	// The instance check and UUID selector run in the same invocation as the
	// control, so a restarted keeper or reused mapper name is not adopted.
	argv := []string{"python3", "-I", "-c", control.Script, action, b.name}
	argv = append(argv, args...)
	wrapped := []string{"python3", "-I", ownerProgram, "exec", b.name, strconv.FormatInt(b.size, 10), b.instance}
	wrapped = append(wrapped, argv...)
	raw, err := b.command(ctx, wrapped...)
	if err != nil {
		return control.View{}, err
	}
	view, err := control.Parse(raw, action)
	if err == nil && view.Name != b.name {
		err = failure(nil, "keeper observation belongs to another mapping")
	}
	return view, err
}

func (b *Container) observe(ctx context.Context) (control.View, error) {
	return b.control(ctx, "observe")
}

func (b *Container) settle(ctx context.Context) error {
	if b.record.Unsettled == "" {
		return nil
	}
	id, op := b.record.UnsettledID, b.record.Unsettled
	view, err := b.control(ctx, "settled", id)
	if err != nil {
		return err
	}
	if view.ID != id {
		return failure(nil, "step completion belongs to another invocation")
	}
	b.record.Settle(view)
	if !view.Done {
		if id != b.stoppedStep || view.Started {
			return errPending
		}
		// The dispatching invocation is confirmed stopped and never claimed
		// the step, so no kernel operation ran or can run under this id.
		b.record.Begin("", "", "")
		b.stoppedStep = ""
		if op == "remove" {
			b.removeSent = false
		}
		return nil
	}
	if view.RC != 0 {
		return failure(ceph.ErrNativeFailure, "%s was refused: %s", op, view.Error)
	}
	return nil
}

func (b *Container) step(ctx context.Context, op, table string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if b.record.Unsettled != "" {
		return errPending
	}
	id := randomID()
	b.record.Begin(op, table, id)
	args := []string{op, "0.1", id}
	if op == "load" {
		args = append(args, table)
	}
	view, err := b.control(ctx, "step", args...)
	if err != nil {
		if stopped(err) {
			b.stoppedStep = id
		}
		return err
	}
	if view.ID != id || view.Op != op {
		return failure(nil, "step reply does not identify the dispatched operation")
	}
	b.record.Settle(view)
	if view.Done {
		if view.RC != 0 {
			return failure(ceph.ErrNativeFailure, "%s was refused: %s", op, view.Error)
		}
		return nil
	}
	// Poll only the recorded operation. Never resend an unconfirmed mutation.
	for {
		if err := b.settle(ctx); !errors.Is(err, errPending) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// stopped reports whether a failed keeper command can no longer run: every
// supervised failure except one that leaves its end unconfirmed. The exec
// cushion cancels an invocation whose exec ended early, and its claim keeps a
// late supervisor from starting. Whether a stopped dispatch began is told only
// by the started marker its owner claims before launching detached work.
func stopped(err error) bool {
	_, unconfirmed := supervised.Unconfirmed(err)
	return err != nil && !unconfirmed
}

func (b *Container) transition(ctx context.Context, want string) error {
	if err := b.settle(ctx); err != nil {
		return err
	}
	for range 4 {
		view, err := b.observe(ctx)
		if err != nil {
			return err
		}
		state := control.Classify(b.record, want, view)
		if state == control.Applied {
			b.record.Live = want
			return nil
		}
		op := control.Forward(state)
		if op == "" {
			return failure(ceph.ErrInvalidRequest, "mapping is %s; no mutation dispatched", state)
		}
		if op == "load" {
			probe, err := b.owner(ctx, "probe")
			if err != nil {
				return err
			}
			if !slices.Contains(probe.Targets, strings.Fields(want)[2]) {
				return failure(ceph.ErrEnvironmentUnavailable, "requested device-mapper target is no longer registered")
			}
		}
		if err := b.step(ctx, op, want); err != nil {
			return err
		}
	}
	return failure(nil, "mapping did not reach the requested active table")
}

func (b *Container) prepare(ctx context.Context) (bool, error) {
	if b.ready {
		return true, nil
	}
	state, err := b.owner(ctx, "inspect")
	if err != nil {
		return false, err
	}
	if state.Done == nil || !*state.Done {
		return false, nil
	}
	if state.Error != "" {
		return false, failure(ceph.ErrNativeFailure, "backing preparation: %s", state.Error)
	}
	if err := b.acceptOwner(state); err != nil {
		return false, err
	}
	view, err := b.observe(ctx)
	if err != nil {
		return false, err
	}
	if !b.adoptLinear(view) {
		return false, failure(nil, "created mapping identity or linear table was not confirmed")
	}
	return true, nil
}

// adoptLinear makes view the backend's ready mapping when it is this
// backend's active mapping with exactly the linear table over its loop
// device, and reports whether it was.
func (b *Container) adoptLinear(view control.View) bool {
	want := fmt.Sprintf("0 %d linear %s 0", b.size/512, b.loop.Dev)
	if !view.Exists || view.UUID != "TC-BLK-"+b.name || view.Live == nil || control.Normalize(*view.Live) != want || view.Inactive != nil || view.State != "ACTIVE" {
		return false
	}
	b.record = control.Record{Name: b.name, UUID: view.UUID, Major: view.Major, Minor: view.Minor, Live: want}
	b.device = faulthook.BlockDevice{HostPath: "/dev/mapper/" + b.name, Major: view.Major, Minor: view.Minor, SizeBytes: b.size}
	b.linear, b.ready = want, true
	return true
}
