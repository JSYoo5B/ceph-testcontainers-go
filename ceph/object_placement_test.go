package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
)

const scopedMapping = `{"epoch":20,"pool":"fixture","pool_id":7,"objname":"scope/held","raw_pgid":"7.a84b718c","pgid":"7.4","up":[1,2147483647,2147483647,2],"up_primary":2,"acting":[],"acting_primary":-1}`

func TestObjectPlacementSelectors(t *testing.T) {
	for _, tc := range []struct {
		namespace, object string
		args              []string
	}{
		{"scope", "held", []string{"held", "scope"}},
		{"", "scope/held", []string{"scope/held"}},
	} {
		cluster, ctr := newPoolPGFixture()
		ctr.outputs[2] = scopedMapping
		got, err := poolHandle(t, t.Context(), cluster, "fixture").ObjectPlacement(t.Context(), tc.namespace, tc.object)
		want := ObjectPlacement{FSID: poolPGFixtureFSID, PoolID: 7, PoolName: "fixture", Namespace: tc.namespace, Object: tc.object, OSDMapEpoch: 20, PGID: "7.4", RawPGID: "7.a84b718c", Up: []int{1, 2147483647, 2147483647, 2}, UpPrimary: 2, Acting: []int{}, ActingPrimary: -1}
		args := append([]string{"osd", "map", "fixture"}, tc.args...)
		if err != nil || !reflect.DeepEqual(got, want) || len(ctr.calls) != 5 || !slices.Equal(ctr.calls[2][3:], append(args, "--format", "json")) {
			t.Fatalf("mapping %+v, error %v, calls %v", got, err, ctr.calls)
		}
	}
}

func TestObjectPlacementRefusesInconsistentEvidence(t *testing.T) {
	for _, change := range [][2]string{
		{"fixture", "private"}, {"scope/held", "private"}, {`"pool_id":7`, `"pool_id":9`}, {"7.4", "8.4"}, {"7.a84b718c", "9.1"},
		{`"epoch":20`, `"epoch":1,"epoch":2`}, {`"up_primary":2`, `"up_primary":3`},
		{`"acting":[]`, `"acting":[null]`}, {`"up":`, `"UP":`}, {"2147483647", "-1"},
	} {
		cluster, ctr := newPoolPGFixture()
		ctr.outputs[2] = strings.Replace(scopedMapping, change[0], change[1], 1)
		got, err := poolHandle(t, t.Context(), cluster, "fixture").ObjectPlacement(t.Context(), "scope", "held")
		if err == nil || strings.Contains(err.Error(), "private") || !reflect.DeepEqual(got, ObjectPlacement{}) {
			t.Fatalf("change %v: got %+v, %v", change, got, err)
		}
	}
}

func TestObjectPlacementIdentityAndCancellation(t *testing.T) {
	for _, phase := range []string{"before", "after", "foreign", "late"} {
		cluster, ctr := newPoolPGFixture()
		ctr.outputs[2] = scopedMapping
		pool := cluster.poolOf(PoolState{Name: "fixture", ID: 7})
		ctx, cancel := context.WithCancel(t.Context())
		switch phase {
		case "before":
			ctr.outputs[1] = strings.Replace(ctr.outputs[1], `"pool":7`, `"pool":9`, 1)
		case "after":
			ctr.outputs[3] = strings.Replace(ctr.outputs[3], `"pool":7`, `"pool":9`, 1)
		case "foreign":
			ctr.outputs[4] = "12345678-aaaa-bbbb-cccc-123456789012"
		case "late":
			ctr.hook = func(_ context.Context, n int) error {
				if n == 5 {
					cancel()
				}
				return nil
			}
		}
		got, err := pool.ObjectPlacement(ctx, "scope", "held")
		cancel()
		if err == nil || !reflect.DeepEqual(got, ObjectPlacement{}) || phase == "late" && !errors.Is(err, context.Canceled) || phase == "before" && len(ctr.calls) != 2 {
			t.Fatalf("%s: got %+v, %v, calls %v", phase, got, err, ctr.calls)
		}
	}
}

func TestObjectPlacementRejectsInvalidArguments(t *testing.T) {
	cluster, ctr := newPoolPGFixture()
	pool := poolHandle(t, t.Context(), cluster, "fixture")
	for _, args := range [][2]string{{"", ""}, {"", "--help"}, {"-f", "a"}, {"a\x00b", "a"}, {"", "\xff"}} {
		if _, err := pool.ObjectPlacement(t.Context(), args[0], args[1]); err == nil || len(ctr.calls) != 0 {
			t.Fatalf("%q: %v, calls %v", args, err, ctr.calls)
		}
	}
}

func TestPlacementKeepsJSONNameAcceptance(t *testing.T) {
	for _, name := range []string{"a\tb", "a\nb", "a\x7fb", "a\u0085b", strings.Repeat("x", 1025), strings.Repeat("x", 2048)} {
		cluster, ctr := newPoolPGFixture()
		encoded, err := json.Marshal(name)
		if err != nil {
			t.Fatal(err)
		}
		ctr.outputs[2] = strings.Replace(scopedMapping, `"scope/held"`, string(encoded), 1)
		got, err := poolHandle(t, t.Context(), cluster, "fixture").ObjectPlacement(t.Context(), "", name)
		if err != nil || got.Object != name {
			t.Fatalf("placement rejected a released name: %v", err)
		}
		if validateRADOSArgument("object", name, false, radosLines) == nil {
			t.Fatal("watcher accepted a restricted name")
		}
	}
}
