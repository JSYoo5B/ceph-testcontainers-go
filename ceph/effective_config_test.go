package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/moby/moby/api/types/container"
)

func TestEffectiveConfigDecode(t *testing.T) {
	for _, bad := range []string{
		"", "ENOENT secret", "{}", "null",
		`{"other":"secret"}`, `{"key":null}`, `{"key":3}`,
		`{"key":"secret","key":"secret"}`, `{"key":"secret","other":"secret"}`,
		`{"key":"secret"} {}`, `{"key":"secret"`, "{\"key\":\"\xff\"}",
	} {
		if value, err := decodeEffectiveConfig([]byte(bad), "key"); err == nil || value != "" || strings.Contains(err.Error(), "secret") {
			t.Errorf("accepted or disclosed %q: %q %v", bad, value, err)
		}
	}
	if v, err := decodeEffectiveConfig([]byte(`{"key":""}`), "key"); err != nil || v != "" {
		t.Fatalf("empty option: %q %v", v, err)
	}
}

func TestEffectiveConfig(t *testing.T) {
	c, _ := adminSocketCluster()
	ctl := &adminLifetimeModel{id: "control", stdout: `{"key":"secret"}`}
	c.Container = ctl
	daemon := &debugLevelOSD{id: "instance", state: container.State{Running: true, StartedAt: "first"}}
	osd := c.fleet.osdHandles.get(0)
	osd.Container, osd.owner = daemon, c
	dispatched := false
	ctl.during = func() { dispatched = true }
	var nilOSD *OSDContainer
	if _, err := nilOSD.EffectiveConfig(t.Context(), "key"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "--help", "key secret", "mgr/volumes/secret", "secret\x00"} {
		if _, err := osd.EffectiveConfig(t.Context(), bad); !errors.Is(err, ErrInvalidRequest) || strings.Contains(err.Error(), "secret") || dispatched {
			t.Fatalf("invalid key %q: %v", bad, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := osd.EffectiveConfig(ctx, "key"); !errors.Is(err, context.Canceled) || dispatched {
		t.Fatalf("canceled: %v", err)
	}
	got, err := osd.EffectiveConfig(t.Context(), "key")
	if err != nil || !dispatched || got.Daemon != "osd.0" || got.Name != "key" || got.ContainerID != "instance" || got.StartedAt != "first" || got.Value() != "secret" {
		t.Fatalf("local read: %+v %v", got, err)
	}
	data, err := json.Marshal(got)
	if err != nil || strings.Contains(string(data)+fmt.Sprintf("%v %+v %#v", got, got, got), "secret") {
		t.Fatal("implicit disclosure")
	}
	ctl.fail = true
	if got, err := osd.EffectiveConfig(t.Context(), "key"); err == nil || got.Value() != "" || strings.Contains(err.Error(), "transport unavailable") {
		t.Fatalf("transport failure: %+v %v", got, err)
	}
	ctl.fail = false
	for _, test := range []struct {
		name    string
		change  func()
		changed bool
	}{
		{"restart", func() { daemon.state.StartedAt = "second" }, true},
		{"pause", func() { daemon.state.Paused = true }, true},
		{"stop", func() { daemon.state.Running = false }, true},
		{"no start", func() { daemon.state.StartedAt = "" }, true},
		{"replace", func() { c.fleet.osdHandles.replace(map[int]*OSDContainer{0: {ID: 0, owner: c, Container: daemon}}) }, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			c.fleet.osdHandles.replace(map[int]*OSDContainer{0: osd})
			daemon.state = container.State{Running: true, StartedAt: "first"}
			dispatched = false
			ctl.during = func() { dispatched = true; test.change() }
			got, err := osd.EffectiveConfig(t.Context(), "key")
			if err == nil || !dispatched || got.Value() != "" || strings.Contains(err.Error(), "secret") {
				t.Fatalf("untrusted result: %+v %v", got, err)
			}
			if test.changed != errors.Is(err, ErrSampleChanged) {
				t.Fatalf("change sentinel: %v", err)
			}
		})
	}
	// A daemon that is not running when the read starts is refused as
	// Counters refuses it, not reported as a change.
	c.fleet.osdHandles.replace(map[int]*OSDContainer{0: osd})
	daemon.state = container.State{StartedAt: "first"}
	dispatched = false
	ctl.during = func() { dispatched = true }
	if _, err := osd.EffectiveConfig(t.Context(), "key"); !errors.Is(err, ErrInvalidRequest) || errors.Is(err, ErrSampleChanged) || dispatched {
		t.Fatalf("stopped daemon: dispatched %t, %v", dispatched, err)
	}
}

func TestEffectiveConfigKeepsAdminErrors(t *testing.T) {
	c, _ := adminSocketCluster()
	ctl := &adminLifetimeModel{id: "control", fail: true, refuseCancel: true}
	c.Container = ctl
	osd := c.fleet.osdHandles.get(0)
	osd.owner = c
	osd.Container = &debugLevelOSD{id: "instance", state: container.State{Running: true, StartedAt: "first"}}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ctl.during = cancel
	_, err := osd.EffectiveConfig(ctx, "key")
	var pending *NativeCommandUnstoppedError
	if !errors.As(err, &pending) || !errors.Is(err, context.Canceled) || strings.Contains(err.Error(), "transport unavailable") {
		t.Errorf("lost cleanup or cancellation, or exposed transport details: %v", err)
	}
	ctl.refuseCancel = false
	if pending != nil {
		if err := pending.Stop(t.Context()); err != nil || c.native.calls.registered() != 0 {
			t.Fatalf("cannot release pending command: %v", err)
		}
	}
	if err := c.native.fence(t.Context(), osd.GetContainerID()); err != nil {
		t.Fatal(err)
	}
	if _, err := osd.EffectiveConfig(t.Context(), "key"); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("lost admission refusal: %v", err)
	}
}
