package ceph

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/testcontainers/testcontainers-go"
)

func stretchChangeOptions(t *testing.T) options {
	t.Helper()
	z, layout := stretchTestLayout()
	s, err := resolveOptions("img", []testcontainers.ContainerCustomizer{WithZoneConfig(z), WithClusterConfig(layout)})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func expectStretchRefusal(t *testing.T, err error) {
	t.Helper()
	if !errors.Is(err, ErrInvalidRequest) || !strings.Contains(err.Error(), "stretch mode") {
		t.Fatalf("want stretch mode refusal, got %v", err)
	}
}

func TestStretchJoinPlacement(t *testing.T) {
	s := stretchChangeOptions(t)
	s.zones.monitors = append(s.zones.monitors, DaemonZone{"d", "b"}, DaemonZone{"e", "c"})
	for name, want := range map[string]string{"d": "zone=b", "c": "zone=c"} {
		if got := s.monitorJoinEnvironment(name)["CEPH_MON_LOCATION"]; got != want {
			t.Fatalf("%s location %q, want %q", name, got, want)
		}
	}
	if _, ok := (options{}).monitorJoinEnvironment("d")["CEPH_MON_LOCATION"]; ok {
		t.Fatal("ordinary MON received a location")
	}
	ctl := &poolFixtureContainer{}
	c := &Container{Container: ctl, settings: s}
	for _, name := range []string{"e", "undeclared"} {
		_, err := c.AddMonitor(t.Context(), name)
		expectStretchRefusal(t, err)
	}
	// A default in a data site must not admit an undeclared later MON.
	c.settings.zones.monitors = append(c.settings.zones.monitors, DaemonZone{"c", "c"})
	c.settings.zones.quorum = "a"
	_, err := c.AddMonitor(t.Context(), "undeclared")
	expectStretchRefusal(t, err)
	for _, zone := range []string{"", "c", "other"} {
		_, err := c.AddOSD(t.Context(), OSDOptions{}.WithPlacement(OSDConfig{Zone: zone}))
		expectStretchRefusal(t, err)
	}
	if len(ctl.Calls) != 0 {
		t.Fatalf("refusal sent commands: %v", ctl.Calls)
	}
	if err := s.zones.checkOSDZone("a"); err != nil {
		t.Fatal(err)
	}
	s.zones.set &^= zoneStretch
	if err := s.zones.checkOSDZone("c"); err != nil {
		t.Fatal(err)
	}
}

func TestStretchRemovalBeforeFence(t *testing.T) {
	for form, reply := range map[string]string{"array": stretchMonReply, "string": stretchMonTextReply} {
		t.Run(form, func(t *testing.T) {
			ctl := &poolFixtureContainer{Output: map[string]string{
				"quorum_status --format json": `{"quorum_names":["a","b","c"],"monmap":{"epoch":3,"fsid":"` + clientMonitorFSID + `","mons":[{"name":"a"},{"name":"b"},{"name":"c"}]}}`,
				"mon dump --format json":      reply,
			}}
			c := &Container{Container: ctl, settings: stretchChangeOptions(t)}
			topology := c.monitorTopology()
			topology.fenceNative = func(context.Context, string) error { t.Fatal("fenced a protected MON"); return nil }
			topology.killMonitor = func(context.Context, testcontainers.Container) error { t.Fatal("killed a protected MON"); return nil }
			for _, name := range []string{"b", "c"} {
				m := &MonitorContainer{Container: &monitorLifecycleDaemon{}, DaemonName: name, owner: c}
				c.members.roster.addMonitor(name, m)
				expectStretchRefusal(t, topology.retireMonitor(t.Context(), m))
				if c.members.roster.monitor(name) != m {
					t.Fatal("lost owned MON")
				}
			}
		})
	}
}

// Neither the target nor its successor may count with conflicting zones,
// whatever their order.
func TestStretchRemovalConflictingZones(t *testing.T) {
	array := func(zones ...string) string {
		levels := make([]string, len(zones))
		for i, zone := range zones {
			levels[i] = `{"key":"zone","val":"` + zone + `"}`
		}
		return "[" + strings.Join(levels, ",") + "]"
	}
	text := func(zones ...string) string { return `"{zone=` + strings.Join(zones, ",zone=") + `}"` }
	for form, location := range map[string]func(...string) string{"array": array, "string": text} {
		for _, conflict := range [][]string{{"b", "a"}, {"a", "b"}, {"a", "b", "a"}} {
			for _, zones := range [][2]string{{location("a"), location(conflict...)}, {location(conflict...), location("a")}} {
				t.Run(form+"/"+zones[0]+zones[1], func(t *testing.T) {
					ctl := &poolFixtureContainer{Output: map[string]string{
						"quorum_status --format json": `{"quorum_names":["a","b","c"],"monmap":{"epoch":3,"fsid":"` + clientMonitorFSID + `","mons":[{"name":"a"},{"name":"b"},{"name":"c"}]}}`,
						"mon dump --format json":      `{"stretch_mode":true,"tiebreaker_mon":"c","election_strategy":3,"mons":[{"name":"a","crush_location":` + zones[0] + `},{"name":"b","crush_location":` + zones[1] + `},{"name":"c","crush_location":` + location("c") + `}]}`,
					}}
					c := &Container{Container: ctl, settings: stretchChangeOptions(t)}
					topology := c.monitorTopology()
					topology.fenceNative = func(context.Context, string) error { t.Fatal("fenced a protected MON"); return nil }
					m := &MonitorContainer{Container: &monitorLifecycleDaemon{}, DaemonName: "a", owner: c}
					c.members.roster.addMonitor("a", m)
					expectStretchRefusal(t, topology.retireMonitor(t.Context(), m))
				})
			}
		}
	}
}

// A successor in the same zone must pass the membership check and reach the
// fence. The fence fails here so that nothing after it runs.
func TestStretchRemovalWithSuccessorReachesFence(t *testing.T) {
	for form, successor := range map[string]string{"array": `[{"key":"zone","val":"a"}]`, "string": `"{zone=a}"`} {
		t.Run(form, func(t *testing.T) {
			reply := stretchMonReply
			if form == "string" {
				reply = stretchMonTextReply
			}
			ctl := &poolFixtureContainer{Output: map[string]string{
				"quorum_status --format json": `{"quorum_names":["a","b","c","d"],"monmap":{"epoch":3,"fsid":"` + clientMonitorFSID + `","mons":[{"name":"a"},{"name":"b"},{"name":"c"},{"name":"d"}]}}`,
				"mon dump --format json":      strings.Replace(reply, `"mons":[`, `"mons":[{"name":"d","crush_location":`+successor+`},`, 1),
			}}
			c := &Container{Container: ctl, settings: stretchChangeOptions(t)}
			topology := c.monitorTopology()
			fenced := errors.New("fenced")
			topology.fenceNative = func(context.Context, string) error { return fenced }
			m := &MonitorContainer{Container: &monitorLifecycleDaemon{}, DaemonName: "a", owner: c}
			c.members.roster.addMonitor("a", m)
			if err := topology.retireMonitor(t.Context(), m); !errors.Is(err, fenced) {
				t.Fatalf("removal with a successor: %v", err)
			}
		})
	}
}

func TestStretchCreationRequiresHealthyMode(t *testing.T) {
	degraded := strings.Replace(stretchOSDReply, `"degraded_stretch_mode":0`, `"degraded_stretch_mode":1`, 1)
	for _, dump := range []string{degraded, strings.Replace(degraded, `"recovering_stretch_mode":0`, `"recovering_stretch_mode":1`, 1)} {
		ctl := &poolFixtureContainer{Output: map[string]string{"mon dump --format json": stretchMonReply, "osd dump --format json": dump}}
		c := poolFixtureCluster(ctl, 4)
		c.settings = stretchChangeOptions(t)
		_, err := c.CreatePool(t.Context(), PoolConfig{Name: "data"})
		expectStretchRefusal(t, err)
		if len(ctl.Calls) != 2 || strings.Join(ctl.Calls[0], " ") != "mon dump --format json" || strings.Join(ctl.Calls[1], " ") != "osd dump --format json" {
			t.Fatalf("expected only map reads, got %v", ctl.Calls)
		}
	}
}

func TestStretchPoolRemovalChecksNativeIdentity(t *testing.T) {
	f := newCephStateFake()
	f.AddFixturePool("data", false)
	f.Rules[0] = stretchRuleName
	f.Pools[1].Rule = 0
	c := removalCluster(f)
	c.settings = stretchChangeOptions(t)
	c.stretchPools = stretchPoolOwners{"data": {bound: true, id: int64(f.Pools[1].ID) + 1}}
	for _, name := range []string{".mgr", "data"} {
		lookup, err := c.Pool(t.Context(), name)
		if err != nil {
			t.Fatal(err)
		}
		expectStretchRefusal(t, lookup.Remove(t.Context()))
		if !f.HasPool(name) || f.AllowDelete != nil {
			t.Fatalf("refusal changed %s", f)
		}
	}
	c.stretchPools["data"].id = int64(f.Pools[1].ID)
	lookup, err := c.Pool(t.Context(), "data")
	if err != nil {
		t.Fatal(err)
	}
	if err := lookup.Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	if f.HasPool("data") || !f.HasPool(".mgr") || !f.HasRule(stretchRuleName) || !f.HasRule("tc-data-replicated") || len(c.stretchPools) != 0 {
		t.Fatalf("unexpected removal: %s", f)
	}
}

func TestStretchPoolBindsBeforeApplicationFailure(t *testing.T) {
	ctl := &poolFixtureContainer{Output: createdPoolOutput(), Fail: "osd pool application enable fixture rados"}
	ctl.Output["mon dump --format json"] = stretchMonReply
	ctl.Output["osd dump --format json"] = stretchOSDReply
	c := poolFixtureCluster(ctl, 4)
	c.settings = stretchChangeOptions(t)
	for id := range 4 {
		c.fleet.osdHandles.get(id).placement.Host = daemonName(id)
	}
	p, err := c.CreatePool(t.Context(), PoolConfig{Name: "fixture", Application: "rados"})
	if err == nil || p == nil || !p.ident.bound || p.ident.id != 9 || !c.stretchPools.matches(p.Name, 9) || strings.Join(ctl.Calls[len(ctl.Calls)-1], " ") != ctl.Fail {
		t.Fatalf("partial pool lost its identity: %v %v %v", p, err, ctl.Calls)
	}
}
