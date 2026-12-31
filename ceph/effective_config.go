package ceph

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"unicode/utf8"

	"github.com/testcontainers/testcontainers-go"
)

// EffectiveConfig is one option reported by the local admin socket of a running
// OSD or RGW gateway. Daemon is the Ceph name, or rgw. and the fixture's name
// for a gateway, ContainerID and StartedAt (the container start time
// that Docker reports) identify the daemon process, as in CounterSnapshot, and
// Name is the requested option. Compare ContainerID and StartedAt before
// combining samples. The potentially sensitive value requires explicit access.
type EffectiveConfig struct {
	Daemon, ContainerID, StartedAt, Name string
	value                                *string
}

// Value returns the daemon's exact option text, which may contain secrets.
// A successful read can report an empty string. Check the observation error
// first, as the zero observation also returns an empty string.
//
//purpose:observation
func (s EffectiveConfig) Value() string {
	if s.value == nil {
		return ""
	}
	return *s.value
}

// daemonProcess identifies one daemon process: its container and the
// container's start time.
type daemonProcess struct{ containerID, startedAt string }

// runningDaemonIdentity is runningDaemonProcess as one text,
// containerID@startedAt.
func (c *Container) runningDaemonIdentity(ctx context.Context, h interface {
	daemonHandle
	testcontainers.Container
}) (string, error) {
	p, err := c.runningDaemonProcess(ctx, h)
	if err != nil {
		return "", err
	}
	return p.containerID + "@" + p.startedAt, nil
}

// runningDaemonProcess checks the registered handle under the topology lock
// and returns its running process. A daemon that is not running is refused as
// runningStartTime refuses it. Use for daemons whose lifetime follows the
// container's main process.
func (c *Container) runningDaemonProcess(ctx context.Context, h interface {
	daemonHandle
	testcontainers.Container
}) (daemonProcess, error) {
	if err := c.lockTopology(ctx); err != nil {
		return daemonProcess{}, err
	}
	defer c.mu.Unlock()
	if c.closed {
		return daemonProcess{}, errClusterTerminated
	}
	if !h.ownedBy(c) || h.GetContainerID() == "" {
		return daemonProcess{}, invalidRequest("stale or unowned daemon")
	}
	return runningContainerProcess(ctx, h)
}

// runningContainerProcess returns the running process of ctr, or the refusal
// of runningStartTime. Its errors hold no engine text.
func runningContainerProcess(ctx context.Context, ctr testcontainers.Container) (daemonProcess, error) {
	state, err := ctr.State(ctx)
	if ctx.Err() != nil {
		return daemonProcess{}, ctx.Err()
	}
	if err != nil {
		return daemonProcess{}, quiet(errors.New("running daemon state unavailable"), classifyDocker(ctx, err))
	}
	startedAt, err := runningStartTime(state)
	if err != nil {
		return daemonProcess{}, err
	}
	return daemonProcess{containerID: ctr.GetContainerID(), startedAt: startedAt}, nil
}

// EffectiveConfig reads one OSD option with config get on this handle's
// local admin socket. Use a canonical option name with underscores. Module
// paths and other daemon roles are outside this observation. Unlike
// Observer.Configuration, it includes local and runtime overrides and never
// substitutes a stored setting for a failed read. It neither waits for
// propagation nor identifies which source supplied the value.
//
// The cluster startup timeout bounds the whole read unless ctx ends earlier.
// Both sides of the command must identify the same daemon process. A daemon
// that is not running when the read starts is refused with ErrInvalidRequest,
// and a restart, stop or replacement of the process during the read returns
// ErrSampleChanged, as Counters does. A missing option fails the read. The sample cannot guarantee that the setting remains in effect.
// If the error contains a NativeCommandUnstoppedError, use its Stop
// method with a fresh context to retry cleanup.
//
//purpose:observation
func (o *OSDContainer) EffectiveConfig(ctx context.Context, name string) (EffectiveConfig, error) {
	c, err := o.cluster("OSDContainer.EffectiveConfig")
	if err != nil {
		return EffectiveConfig{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	return readEffectiveConfig(ctx, "osd."+strconv.Itoa(o.ID), name,
		func(ctx context.Context) (daemonProcess, error) { return c.runningDaemonProcess(ctx, o) },
		func(ctx context.Context) ([]byte, error) { return o.AdminSocket(ctx, "config", "get", name) })
}

// readEffectiveConfig brackets run, one config get of name on daemon's admin
// socket, with two process observations.
func readEffectiveConfig(ctx context.Context, daemon, name string, process func(context.Context) (daemonProcess, error), run func(context.Context) ([]byte, error)) (EffectiveConfig, error) {
	if !configNamePart.MatchString(name) {
		return EffectiveConfig{}, invalidRequest("expected one canonical configuration option")
	}
	before, err := process(ctx)
	if err != nil {
		return EffectiveConfig{}, err
	}
	out, runErr := run(ctx)
	if runErr != nil {
		runErr = errors.Join(safeNativeError(runErr), ctx.Err())
	}
	if ctx.Err() != nil {
		return EffectiveConfig{}, errors.Join(runErr, ctx.Err())
	}
	// A daemon that stops can also fail the command, so a failed read is
	// checked for a changed process too.
	after, err := process(ctx)
	if errors.Is(err, errDaemonNotRunning) || err == nil && before != after {
		return EffectiveConfig{}, fmt.Errorf("%s process changed during config get: %w", daemon, errors.Join(ErrSampleChanged, runErr))
	}
	if runErr != nil {
		return EffectiveConfig{}, runErr
	}
	if err != nil {
		return EffectiveConfig{}, err
	}
	value, err := decodeEffectiveConfig(out, name)
	if err != nil {
		return EffectiveConfig{}, err
	}
	if ctx.Err() != nil {
		return EffectiveConfig{}, ctx.Err()
	}
	return EffectiveConfig{Daemon: daemon, ContainerID: before.containerID, StartedAt: before.startedAt, Name: name, value: &value}, nil
}

// Require exactly one key, including when a malformed reply repeats a name.
// Neither decoder errors nor native text are safe to return to callers.
func decodeEffectiveConfig(raw []byte, name string) (string, error) {
	bad := errors.New("config get returned no unique string for the requested option")
	if !utf8.Valid(raw) {
		return "", bad
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	if token, err := d.Token(); err != nil || token != json.Delim('{') {
		return "", bad
	}
	if key, err := d.Token(); err != nil || key != name {
		return "", bad
	}
	var value *string
	if err := d.Decode(&value); err != nil || value == nil {
		return "", bad
	}
	if end, err := d.Token(); err != nil || end != json.Delim('}') {
		return "", bad
	}
	if _, err := d.Token(); err != io.EOF {
		return "", bad
	}
	return *value, nil
}
