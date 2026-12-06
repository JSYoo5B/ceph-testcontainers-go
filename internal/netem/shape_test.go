package netem

import (
	"encoding/json"
	"net/netip"
	"strings"
	"testing"
	"time"
)

// ownedNetemReport is a dump with the shape c7e1:'s own root netem, whose
// options are options, and an unrelated ingress qdisc whose members are
// named like netem's but are not netem's.
func ownedNetemReport(options string) Report {
	return Report{Qdiscs: json.RawMessage(`[{"kind":"netem","handle":"c7e1:","root":true,"options":` + options + `},` +
		`{"kind":"ingress","handle":"ffff:","parent":"ffff:fff1","options":{"rate":3,"corrupt":true,"reorder":"x","gap":"none"}}]`),
		Filters: json.RawMessage(`[]`)}
}

// A present netem member that cannot be read is not an absent fault, gap or
// rate: the owned qdisc is not applied and the profile does not match.
func TestInspectRefusesMalformedOwnedNetemMembers(t *testing.T) {
	shape := Shape{Handle: "c7e1:", Child: "c7e2:"}
	delay := Params{Delay: time.Millisecond}
	for name, member := range map[string]string{
		"corrupt":          `"corrupt":true`,
		"reorder":          `"reorder":"broken"`,
		"duplicate":        `"duplicate":{"duplicate":"broken"}`,
		"gap":              `"gap":"broken"`,
		"fractional gap":   `"gap":1.5`,
		"rate":             `"rate":"broken"`,
		"null corrupt":     `"corrupt":{"corrupt":null}`,
		"null duplicate":   `"duplicate":{"duplicate":null}`,
		"null reorder":     `"reorder":{"reorder":null}`,
		"null correlation": `"corrupt":{"corrupt":0.1,"correlation":null}`,
		"null gap":         `"gap":null`,
		"null member":      `"corrupt":null`,
		"null rate":        `"rate":null`,
		"null rate value":  `"rate":{"rate":null}`,
	} {
		t.Run(name, func(t *testing.T) {
			state, err := shape.Inspect(ownedNetemReport(`{"delay":{"delay":0.001},` + member + `}`))
			if err != nil {
				t.Fatal(err)
			}
			key, _, _ := strings.Cut(strings.Trim(member, `"`), `"`)
			if state.Applied || state.Mismatch == nil || !strings.Contains(state.Mismatch.Error(), "netem member "+key) {
				t.Fatalf("malformed %s read as applied: %+v", key, state)
			}
			if err := delay.Verify(state); err == nil {
				t.Fatal("a malformed member matched the requested profile")
			}
		})
	}
}

// Absent members and valid zero members of the owned netem read as no fault,
// no gap and no rate.
func TestInspectReadsAbsentAndZeroOwnedNetemMembers(t *testing.T) {
	shape := Shape{Handle: "c7e1:", Child: "c7e2:"}
	delay := Params{Delay: time.Millisecond}
	for name, options := range map[string]string{
		"absent": `{"limit":1000,"delay":{"delay":0.001,"jitter":0,"correlation":0},"ecn":false}`,
		"zero": `{"limit":1000,"delay":{"delay":0.001,"jitter":0,"correlation":0},"reorder":{"reorder":0,"correlation":0},` +
			`"duplicate":{"duplicate":0,"correlation":0},"corrupt":{"corrupt":0,"correlation":0},"gap":0,"ecn":false}`,
	} {
		t.Run(name, func(t *testing.T) {
			state, err := shape.Inspect(ownedNetemReport(options))
			if err != nil || !state.Applied {
				t.Fatalf("state %+v, %v", state, err)
			}
			if err := delay.Verify(state); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A selective profile's netem child is checked like a root netem.
func TestInspectRefusesAMalformedNetemChild(t *testing.T) {
	shape := Shape{Handle: "7e00:", Child: "c7e2:", Peers: []Peer{{netip.MustParseAddr("172.19.0.3"), 7000}}}
	prio := `{"kind":"prio","handle":"7e00:","root":true,"options":{"bands":3,"priomap":[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0]}}`
	report := func(child string) Report {
		return Report{Qdiscs: json.RawMessage(`[` + prio + `,{"kind":"netem","handle":"c7e2:","parent":"7e00:3","options":` + child + `}]`),
			Filters: json.RawMessage(nativeIPv4PeerFilter)}
	}
	delay := Params{Delay: time.Millisecond}
	state, err := shape.Inspect(report(`{"delay":{"delay":0.001}}`))
	if err != nil || delay.Verify(state) != nil {
		t.Fatalf("valid child: %+v, %v", state, err)
	}
	state, err = shape.Inspect(report(`{"delay":{"delay":0.001},"rate":"broken"}`))
	if err != nil || state.Applied || delay.Verify(state) == nil {
		t.Fatalf("malformed child: %+v, %v", state, err)
	}
}
