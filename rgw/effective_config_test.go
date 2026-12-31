package rgw

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/moby/moby/api/types/container"
)

// configGateway is a gateway container that answers config get with canned
// replies and reports the process state that a test sets.
type configGateway struct {
	*rgwAdminTestContainer
	state container.State
}

func (c *configGateway) State(context.Context) (*container.State, error) {
	state := c.state
	return &state, nil
}

func newConfigGateway(responses ...rgwAdminResponse) (*Gateway, *configGateway) {
	g, base := newRGWAdminTestGateway(Config{}, responses...)
	f := &configGateway{base, container.State{Running: true, StartedAt: "first"}}
	g.Container = f
	testhelper.TestRecordService(g.base().Cluster(), rgwServiceName(g.config), f)
	return g, f
}

func TestGatewayEffectiveConfig(t *testing.T) {
	for _, value := range []string{"PRIVATE", ""} {
		reply, _ := json.Marshal(map[string]string{"key": value})
		g, f := newConfigGateway(rgwAdminResponse{data: string(reply)})
		got, err := g.EffectiveConfig(t.Context(), "key")
		if err != nil || got.Daemon != "rgw.default" || got.Name != "key" || got.ContainerID != f.id || got.StartedAt != "first" || got.Value() != value {
			t.Fatalf("local read: %+v %v", got, err)
		}
		if len(f.calls) != 1 || !slices.Contains(f.calls[0], effectiveConfigScript) || f.calls[0][len(f.calls[0])-1] != "key" {
			t.Fatalf("native calls: %d", len(f.calls))
		}
		data, err := json.Marshal(got)
		if err != nil || strings.Contains(string(data)+fmt.Sprintf("%v %+v %#v", got, got, got), "PRIVATE") {
			t.Fatal("implicit disclosure")
		}
	}
}

func TestGatewayEffectiveConfigRefusals(t *testing.T) {
	var none *Gateway
	if _, err := none.EffectiveConfig(t.Context(), "key"); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	for name, c := range map[string]struct {
		ctx    context.Context
		option string
		change func(*Gateway, *configGateway)
		want   error
	}{
		"flag":      {t.Context(), "--PRIVATE", nil, ceph.ErrInvalidRequest},
		"path":      {t.Context(), "mgr/PRIVATE", nil, ceph.ErrInvalidRequest},
		"empty":     {t.Context(), "", nil, ceph.ErrInvalidRequest},
		"canceled":  {canceled, "key", nil, context.Canceled},
		"stopped":   {t.Context(), "key", func(_ *Gateway, f *configGateway) { f.state.Running = false }, ceph.ErrInvalidRequest},
		"unmanaged": {t.Context(), "key", replaceConfigGateway, ceph.ErrInvalidRequest},
	} {
		t.Run(name, func(t *testing.T) {
			g, f := newConfigGateway()
			if c.change != nil {
				c.change(g, f)
			}
			got, err := g.EffectiveConfig(c.ctx, c.option)
			if !errors.Is(err, c.want) || errors.Is(err, ceph.ErrSampleChanged) || got != (ceph.EffectiveConfig{}) || len(f.calls) != 0 || strings.Contains(err.Error(), "PRIVATE") {
				t.Fatalf("refusal: %+v %v, %d calls", got, err, len(f.calls))
			}
		})
	}
}

func replaceConfigGateway(g *Gateway, _ *configGateway) {
	testhelper.TestRecordService(g.base().Cluster(), rgwServiceName(g.config), &rgwAdminTestContainer{id: "replacement"})
}

func TestGatewayEffectiveConfigFailures(t *testing.T) {
	good := rgwAdminResponse{data: `{"key":"PRIVATE"}`}
	restart := func(_ *Gateway, f *configGateway) { f.state.StartedAt = "second" }
	for name, c := range map[string]struct {
		reply  rgwAdminResponse
		during func(*Gateway, *configGateway)
		want   error
	}{
		"restart":           {good, restart, ceph.ErrSampleChanged},
		"failed by restart": {rgwAdminResponse{code: 1, data: "PRIVATE"}, restart, ceph.ErrSampleChanged},
		"stop":              {good, func(_ *Gateway, f *configGateway) { f.state.Running = false }, ceph.ErrSampleChanged},
		"listener changed":  {rgwAdminResponse{code: configSocketChanged, data: "PRIVATE"}, nil, ceph.ErrSampleChanged},
		"replaced":          {good, replaceConfigGateway, ceph.ErrInvalidRequest},
		"no single socket":  {rgwAdminResponse{code: configSocketAmbiguous, data: "PRIVATE"}, nil, nil},
		"native failure":    {rgwAdminResponse{code: 22, data: "PRIVATE"}, nil, ceph.ErrNativeFailure},
		"timeout":           {rgwAdminResponse{stopped: true}, nil, ceph.ErrNativeCommandIncomplete},
		"missing option":    {rgwAdminResponse{data: `{"error":"PRIVATE"}`}, nil, nil},
		"repeated option":   {rgwAdminResponse{data: `{"key":"PRIVATE","key":"PRIVATE"}`}, nil, nil},
		"null":              {rgwAdminResponse{data: `{"key":null}`}, nil, nil},
		"truncated":         {rgwAdminResponse{data: `{"key":"PRIVATE`}, nil, nil},
		"trailing":          {rgwAdminResponse{data: `{"key":"PRIVATE"}{}`}, nil, nil},
	} {
		t.Run(name, func(t *testing.T) {
			g, f := newConfigGateway(c.reply)
			f.onExec = func() {
				if c.during != nil {
					c.during(g, f)
				}
			}
			got, err := g.EffectiveConfig(t.Context(), "key")
			if err == nil || got != (ceph.EffectiveConfig{}) || len(f.calls) != 1 || strings.Contains(fmt.Sprintf("%v %+v %#v", err, err, err), "PRIVATE") {
				t.Fatalf("untrusted result: %+v %v, %d calls", got, err, len(f.calls))
			}
			if c.want != nil && !errors.Is(err, c.want) || errors.Is(err, ceph.ErrSampleChanged) != (c.want == ceph.ErrSampleChanged) {
				t.Fatalf("classification: %v", err)
			}
		})
	}
}
