package ceph

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"unicode/utf8"

	"github.com/testcontainers/testcontainers-go"
)

// EffectiveConfig is one option reported by a running OSD's local admin socket.
// Daemon is the Ceph name, Generation identifies the container and its start
// time, and Name is the requested option. Compare generations before combining
// samples. The potentially sensitive value requires explicit access.
type EffectiveConfig struct {
	Daemon, Generation, Name string
	value                    *string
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

// runningDaemonIdentity checks the registered handle under the topology lock.
// Use for daemons whose lifetime follows the container's main process.
func (c *Container) runningDaemonIdentity(ctx context.Context, h interface {
	daemonHandle
	testcontainers.Container
}) (string, error) {
	if err := c.lockTopology(ctx); err != nil {
		return "", err
	}
	defer c.mu.Unlock()
	if c.closed {
		return "", errClusterTerminated
	}
	if !h.ownedBy(c) || h.GetContainerID() == "" {
		return "", invalidRequest("stale or unowned daemon")
	}
	state, err := h.State(ctx)
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	if err != nil || state == nil || !state.Running || state.Paused || state.Restarting || state.StartedAt == "" {
		return "", errors.New("running daemon generation unavailable")
	}
	return daemonIdentity(h, state), nil
}

// EffectiveConfig reads one OSD option with config get on this handle's
// local admin socket. Use a canonical option name with underscores. Module
// paths and other daemon roles are outside this observation. Unlike
// Observer.Configuration, it includes local and runtime overrides and never
// substitutes a stored setting for a failed read. It neither waits for
// propagation nor identifies which source supplied the value.
//
// The cluster startup timeout bounds the whole read unless ctx ends earlier.
// Both sides of the command must identify the same running container generation.
// A missing option, an unavailable daemon or an observed replacement fails the
// read. The sample cannot guarantee that the setting remains in effect.
// If the error contains a NativeCommandUnstoppedError, use its Stop
// method with a fresh context to retry cleanup.
//
//purpose:observation
func (o *OSDContainer) EffectiveConfig(ctx context.Context, name string) (EffectiveConfig, error) {
	c, err := o.cluster("OSDContainer.EffectiveConfig")
	if err != nil {
		return EffectiveConfig{}, err
	}
	if !configNamePart.MatchString(name) {
		return EffectiveConfig{}, invalidRequest("expected one canonical OSD configuration option")
	}
	ctx, cancel := context.WithTimeout(ctx, c.settings.startupTimeout)
	defer cancel()
	before, err := c.runningDaemonIdentity(ctx, o)
	if err != nil {
		return EffectiveConfig{}, err
	}
	out, err := o.AdminSocket(ctx, "config", "get", name)
	if err != nil {
		return EffectiveConfig{}, errors.Join(safeNativeError(err), ctx.Err())
	}
	if ctx.Err() != nil {
		return EffectiveConfig{}, ctx.Err()
	}
	after, err := c.runningDaemonIdentity(ctx, o)
	if err != nil {
		return EffectiveConfig{}, err
	}
	if before != after {
		return EffectiveConfig{}, errors.New("OSD generation changed during config get")
	}
	value, err := decodeEffectiveConfig(out, name)
	if err != nil {
		return EffectiveConfig{}, err
	}
	if ctx.Err() != nil {
		return EffectiveConfig{}, ctx.Err()
	}
	return EffectiveConfig{Daemon: "osd." + strconv.Itoa(o.ID), Generation: before, Name: name, value: &value}, nil
}

// Require exactly one key, including when a malformed reply repeats a name.
// Neither decoder errors nor native text are safe to return to callers.
func decodeEffectiveConfig(raw []byte, name string) (string, error) {
	bad := errors.New("OSD config get returned no unique string for the requested option")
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
