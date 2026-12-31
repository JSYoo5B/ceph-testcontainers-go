package ceph

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
)

const (
	stretchMonReply = `{"stretch_mode":true,"tiebreaker_mon":"c","election_strategy":3,"mons":[{"name":"a","crush_location":[{"key":"zone","val":"a"}]},{"name":"b","crush_location":[{"key":"zone","val":"b"}]},{"name":"c","crush_location":[{"key":"zone","val":"c"}]}]}`
	// stretchMonTextReply is the same map as older patches print it.
	stretchMonTextReply = `{"stretch_mode":true,"tiebreaker_mon":"c","election_strategy":3,"mons":[{"name":"a","crush_location":"{zone=a}"},{"name":"b","crush_location":"{zone=b}"},{"name":"c","crush_location":"{zone=c}"}]}`
	stretchOSDReply     = `{"epoch":2,"stretch_mode":{"stretch_mode_enabled":true,"stretch_bucket_count":2,"degraded_stretch_mode":0,"recovering_stretch_mode":0},"pools":[{"pool_name":".mgr","size":4,"min_size":2,"crush_rule":1,"is_stretch_pool":true,"peering_crush_bucket_count":2}]}`
	stretchEnable       = "mon enable_stretch_mode c tc-stretch zone"
	engagedReply        = "Error EINVAL: stretch mode is already engaged"
)

func TestStretchObservation(t *testing.T) {
	ctl := &poolFixtureContainer{Output: map[string]string{"mon dump --format json": stretchMonReply, "osd dump --format json": stretchOSDReply}}
	o := observeWaitCluster(poolFixtureCluster(ctl, 4))
	ctx := t.Context()
	if err := o.WaitForStretchHealthy(ctx); err != nil {
		t.Fatal(err)
	}
	degraded := strings.Replace(stretchOSDReply, `"degraded_stretch_mode":0`, `"degraded_stretch_mode":1`, 1)
	ctl.Output["osd dump --format json"] = degraded
	if err := o.WaitForStretchDegraded(ctx); err != nil {
		t.Fatal(err)
	}
	ctl.Output["osd dump --format json"] = strings.Replace(degraded, `"recovering_stretch_mode":0`, `"recovering_stretch_mode":1`, 1)
	if got, err := o.StretchModeStatus(ctx); err != nil || got != (StretchModeStatus{Enabled: true, Degraded: true, Recovering: true, Tiebreaker: "c"}) {
		t.Fatalf("%+v %v", got, err)
	}
	for _, wait := range []func(context.Context) error{o.WaitForStretchHealthy, o.WaitForStretchDegraded} {
		deadline, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
		err := wait(deadline)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("recovering passed wait: %v", err)
		}
	}
	ctl.Output["osd dump --format json"] = `{"epoch":2}`
	if _, err := o.StretchModeStatus(ctx); err == nil {
		t.Fatal("missing stretch section accepted")
	}
	ctl.Output["mon dump --format json"] = `{"stretch_mode":false}`
	ctl.Output["osd dump --format json"] = strings.ReplaceAll(stretchOSDReply, "true", "false")
	if got, err := o.StretchModeStatus(ctx); err != nil || got != (StretchModeStatus{}) {
		t.Fatalf("%+v %v", got, err)
	}
	for _, wait := range []func(context.Context) error{o.WaitForStretchHealthy, o.WaitForStretchDegraded} {
		if err := wait(ctx); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("disabled: %v", err)
		}
	}
}

func TestStretchMonLocationForms(t *testing.T) {
	ctx := t.Context()
	read := func(reply string) (stretchMonMap, error) {
		ctl := &poolFixtureContainer{Output: map[string]string{"mon dump --format json": reply}}
		return readStretchMonMap(ctx, (&Container{Container: ctl}).conn())
	}
	array, err := read(stretchMonReply)
	if err != nil {
		t.Fatal(err)
	}
	text, err := read(stretchMonTextReply)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(array, text) {
		t.Fatalf("string form %+v, array form %+v", text, array)
	}
	ctl := &poolFixtureContainer{Output: map[string]string{"mon dump --format json": stretchMonTextReply, "osd dump --format json": stretchOSDReply}}
	o := observeWaitCluster(poolFixtureCluster(ctl, 4))
	if got, err := o.StretchModeStatus(ctx); err != nil || got != (StretchModeStatus{Enabled: true, Tiebreaker: "c"}) {
		t.Fatalf("%+v %v", got, err)
	}
	for location, want := range map[string]monCRUSHLocation{
		`"{}"`:                          nil,
		`"{host=h,zone=a}"`:             {{"host", "h"}, {"zone", "a"}},
		`""`:                            nil,
		`"zone=a"`:                      nil,
		`"{zone=a"`:                     nil,
		`"{zone}"`:                      nil,
		`"{=a}"`:                        nil,
		`"{zone=}"`:                     nil,
		`"{zone=a,}"`:                   nil,
		`{"zone":"a"}`:                  nil,
		`1`:                             nil,
		`null`:                          nil,
		`["zone=a"]`:                    nil,
		`[{"key":1,"val":"a"}]`:         nil,
		`[]`:                            {},
		`[{}]`:                          nil,
		`[{"key":"zone"}]`:              nil,
		`[{"val":"a"}]`:                 nil,
		`[{"key":"zone","val":""}]`:     nil,
		`[{"key":"","val":"a"}]`:        nil,
		`[{"key":"zone","val":"a"},{}]`: nil,
	} {
		mon, err := read(strings.Replace(stretchMonTextReply, `"{zone=a}"`, location, 1))
		if valid := want != nil || location == `"{}"`; valid != (err == nil) {
			t.Errorf("%s: %v", location, err)
		} else if valid && !slices.Equal(mon.Mons[0].Location, want) {
			t.Errorf("%s: %+v", location, mon.Mons[0].Location)
		}
	}
}

func TestStretchEnable(t *testing.T) {
	z, layout := stretchTestLayout()
	s, err := resolveOptions("img", []testcontainers.ContainerCustomizer{WithZoneConfig(z), WithClusterConfig(layout)})
	if err != nil {
		t.Fatal(err)
	}
	const dump = "osd crush rule dump --format json"
	for _, tc := range []struct {
		name, version, reason, old, newValue string
		ok                                   bool
	}{
		{"success", "20.2.5", "", "", "", true},
		{"committed", "21.2.1", engagedReply, "", "", true},
		{"other release", "20.2.5", engagedReply, "", "", false},
		{"other reason", "21.2.1", "Error EINVAL: invalid layout", "", "", false},
		{"wrong tie", "21.2.1", engagedReply, `"tiebreaker_mon":"c"`, `"tiebreaker_mon":"a"`, false},
		{"wrong strategy", "21.2.1", engagedReply, `"election_strategy":3`, `"election_strategy":1`, false},
		{"wrong location", "21.2.1", engagedReply, `"val":"a"`, `"val":"b"`, false},
		{"wrong policy", "21.2.1", engagedReply, `"min_size":2`, `"min_size":1`, false},
		{"wrong rule", "21.2.1", engagedReply, `"crush_rule":1`, `"crush_rule":0`, false},
		{"disabled", "21.2.1", engagedReply, `"stretch_mode_enabled":true`, `"stretch_mode_enabled":false`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctl := &poolFixtureContainer{Output: map[string]string{
				"osd pool ls --format json": `[".mgr"]`,
				"status --format json":      `{"mgrmap":{"available":true},"pgmap":{"num_pgs":1,"pgs_by_state":[{"state_name":"active+clean","count":1}]}}`,
				dump:                        `[{"rule_id":0,"rule_name":"default"}]`,
				"mon dump --format json":    strings.Replace(stretchMonReply, tc.old, tc.newValue, 1),
				"osd dump --format json":    strings.Replace(stretchOSDReply, tc.old, tc.newValue, 1),
			}}
			if tc.reason != "" {
				ctl.Fail, ctl.FailReason = stretchEnable, tc.reason
			}
			control := &waitContextControl{Container: ctl, after: func(args []string) {
				if args[0] == "sh" {
					ctl.Output[dump] = `[{"rule_id":1,"rule_name":"tc-stretch","steps":[{"op":"take","item_name":"default"},{"op":"choose_firstn","num":0,"type":"zone"},{"op":"chooseleaf_firstn","num":2,"type":"host"},{"op":"emit"}]}]`
				}
			}}
			cluster := &Container{Container: control, settings: s}
			cluster.bootstrap.recordVersion(tc.version)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			err := cluster.enableStretchMode(ctx)
			var failure *NativeFailure
			if tc.ok && err != nil || !tc.ok && !errors.As(err, &failure) {
				t.Fatalf("enable: %v", err)
			}
			var calls []string
			for _, args := range ctl.Calls {
				calls = append(calls, strings.Join(args, " "))
			}
			want := []string{"osd pool ls --format json", "status --format json", dump, "sh tc-stretch 1 default", dump, "mon set election_strategy connectivity", "mon set_location a zone=a", "mon set_location b zone=b", "mon set_location c zone=c", stretchEnable}
			if tc.reason == engagedReply && tc.version == "21.2.1" {
				want = append(want, "mon dump --format json", "osd dump --format json")
			}
			if tc.ok {
				want = append(want, "mon dump --format json", "osd dump --format json")
			}
			if !slices.Equal(calls, want) {
				t.Fatalf("calls %v, want %v", calls, want)
			}
		})
	}
}

// A manager with mgr_pool=false never creates .mgr, so stretch mode must not
// wait for it. A manager that may still create it must be waited for.
func TestStretchEnableWithoutManagerPool(t *testing.T) {
	z, layout := stretchTestLayout()
	s, err := resolveOptions("img", []testcontainers.ContainerCustomizer{WithZoneConfig(z), WithClusterConfig(layout)})
	if err != nil {
		t.Fatal(err)
	}
	const dump = "osd crush rule dump --format json"
	for _, tc := range []struct {
		name, setting, version, reason string
		ok                             bool
	}{
		{"disabled", "false\n", "17.2.2", "", true},
		{"disabled and committed", "false\n", "21.2.1", engagedReply, true},
		{"enabled", "true\n", "17.2.2", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctl := &poolFixtureContainer{Output: map[string]string{
				"osd pool ls --format json":  `[]`,
				"mgr dump --format json":     `{"epoch":3,"available":true,"active_gid":4100,"active_name":"b","active_addr":"10.0.0.2:6800/1","standbys":[],"modules":[],"services":{}}`,
				"config show mgr.b mgr_pool": tc.setting,
				"status --format json":       `{"mgrmap":{"available":true},"pgmap":{"num_pgs":0}}`,
				dump:                         `[{"rule_id":0,"rule_name":"default"}]`,
				"mon dump --format json":     stretchMonReply,
				"osd dump --format json":     `{"epoch":2,"stretch_mode":{"stretch_mode_enabled":true,"stretch_bucket_count":2,"degraded_stretch_mode":0,"recovering_stretch_mode":0},"pools":[]}`,
			}}
			if tc.reason != "" {
				ctl.Fail, ctl.FailReason = stretchEnable, tc.reason
			}
			control := &waitContextControl{Container: ctl, after: func(args []string) {
				if args[0] == "sh" {
					ctl.Output[dump] = `[{"rule_id":1,"rule_name":"tc-stretch","steps":[{"op":"take","item_name":"default"},{"op":"choose_firstn","num":0,"type":"zone"},{"op":"chooseleaf_firstn","num":2,"type":"host"},{"op":"emit"}]}]`
				}
			}}
			cluster := &Container{Container: control, settings: s}
			cluster.bootstrap.recordVersion(tc.version)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			err := cluster.enableStretchMode(ctx)
			enabled := slices.ContainsFunc(ctl.Calls, func(args []string) bool { return strings.Join(args, " ") == stretchEnable })
			if tc.ok != enabled {
				t.Fatalf("enablement sent=%t, want %t: %v", enabled, tc.ok, err)
			}
			if tc.ok && err != nil || !tc.ok && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("enable: %v", err)
			}
		})
	}
}
