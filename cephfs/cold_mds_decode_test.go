package cephfs

import (
	"encoding/json"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/mdsmap"
)

// coldMDSDecode runs the real cold-start decoder over the constructed
// fixture's native map after edit changed a copy of it.
func coldMDSDecode(t *testing.T, edit func(native map[string]any, m map[string]any)) error {
	t.Helper()
	fs, n := coldMDSTestConstruct(t, false)
	var native map[string]any
	if err := json.Unmarshal([]byte(coldMDSTestJSON(n.native)), &native); err != nil {
		t.Fatal(err)
	}
	if edit != nil {
		edit(native, native["filesystems"].([]any)[0].(map[string]any)["mdsmap"].(map[string]any))
	}
	return mdsmap.DecodeCold([]byte(coldMDSTestJSON(native)), mdsmap.ColdExpectation{Filesystem: fs.config.Name, ReservedName: "cold-target-0", Native: mdsMapNative(fs.mds.coldMDS.identity), DataPools: fs.mds.coldMDS.dataPools})
}

func TestColdMDSDecodeAcceptsTheSettledBaseline(t *testing.T) {
	if err := coldMDSDecode(t, nil); err != nil {
		t.Fatalf("baseline cold map refused: %v", err)
	}
}

// TestColdMDSDecodeKeepsEveryGuardAndItsClassification pins, for the cold-start
// native-map decoder, the exact refusal text of each guard group. It
// characterizes the decoder as it is, including that up:oneshot-replay is
// refused. It is a Docker-free control, not native evidence.
func TestColdMDSDecodeKeepsEveryGuardAndItsClassification(t *testing.T) {
	const (
		decode     = "decode cold MDS map"
		entries    = "cold filesystem map entries are incomplete or duplicated"
		foreign    = "foreign MDS map is incomplete or conflicts with initial identity"
		policy     = "original cold filesystem policy or identity changed"
		workers    = "cold filesystem already has MDS rank or worker state"
		absent     = "original cold filesystem map is absent"
		standbyBad = "native standby map is incomplete or conflicting"
		foreignSb  = "foreign standby can join the cold filesystem"
	)
	type edit = func(native map[string]any, m map[string]any)
	field := func(name string, value any) edit { return func(_, m map[string]any) { m[name] = value } }
	missing := func(name string) edit { return func(_, m map[string]any) { delete(m, name) } }
	flag := func(name string, value any) edit {
		return func(_, m map[string]any) { m["flags_state"].(map[string]any)[name] = value }
	}
	add := func(id any, m map[string]any) edit {
		return func(native, _ map[string]any) {
			native["filesystems"] = append(native["filesystems"].([]any), map[string]any{"id": id, "mdsmap": m})
		}
	}
	sibling := func(mod func(m map[string]any)) edit {
		m := coldMDSTestMap("sibling", 5, 6)
		mod(m)
		return add(9, m)
	}
	siblingRow := func(name, state string, gid uint64, rank int) edit {
		return sibling(func(m map[string]any) {
			m["info"] = map[string]any{"gid_44": coldMDSTestRow(name, state, gid, rank, 9)}
		})
	}
	standby := func(row map[string]any) edit {
		return func(native, _ map[string]any) { native["standbys"] = []any{row} }
	}
	withSibling := func(e edit) edit {
		return func(native, m map[string]any) {
			add(9, coldMDSTestMap("sibling", 5, 6))(native, m)
			e(native, m)
		}
	}
	raw := func(f func(native map[string]any, m map[string]any)) edit { return f }
	cases := []struct {
		name string
		edit edit
		want string
		// refused is a complete map or container state that forbids the step.
		refused bool
	}{
		{"standbys-null", raw(func(native, _ map[string]any) { native["standbys"] = nil }), decode, false},
		{"standbys-missing", raw(func(native, _ map[string]any) { delete(native, "standbys") }), decode, false},
		{"filesystems-null", raw(func(native, _ map[string]any) { native["filesystems"] = nil }), decode, false},
		{"filesystems-missing", raw(func(native, _ map[string]any) { delete(native, "filesystems") }), decode, false},

		{"filesystem-negative-id", add(-1, coldMDSTestMap("sibling", 5, 6)), entries, false},
		{"filesystem-id-null", add(nil, coldMDSTestMap("sibling", 5, 6)), entries, false},
		{"filesystem-duplicate-id", add(coldMDSFixtureTargetID(), coldMDSTestMap("sibling", 5, 6)), entries, false},
		{"filesystem-mdsmap-null", add(9, nil), entries, false},
		{"filesystem-name-empty", add(9, coldMDSTestMap("", 5, 6)), entries, false},
		{"filesystem-duplicate-name", add(9, coldMDSTestMap("cold-target", 5, 6)), entries, false},
		{"filesystem-info-null", sibling(func(m map[string]any) { m["info"] = nil }), entries, false},

		{"foreign-row-reserved-name", siblingRow("cold-target-0", "up:active", 44, 0), foreign, true},
		{"foreign-row-name-invalid", siblingRow("bad name", "up:active", 44, 0), foreign, false},
		{"foreign-row-gid-zero", siblingRow("sibling-0", "up:active", 0, 0), foreign, false},
		{"foreign-row-negative-rank", siblingRow("sibling-0", "up:active", 44, -1), foreign, false},
		{"foreign-row-state-oneshot-replay", siblingRow("sibling-0", "up:oneshot-replay", 44, 0), foreign, false},
		{"foreign-row-state-down", siblingRow("sibling-0", "down:stopped", 44, 0), foreign, false},
		{"foreign-row-state-unknown-name", siblingRow("sibling-0", "???", 44, 0), foreign, false},
		{"foreign-row-state-empty", siblingRow("sibling-0", "", 44, 0), foreign, false},
		{"foreign-row-state-boot", siblingRow("sibling-0", "up:boot", 44, 0), foreign, false},
		{"foreign-row-state-standby", siblingRow("sibling-0", "up:standby", 44, 0), foreign, false},
		{"foreign-row-join-below-minus-one", sibling(func(m map[string]any) {
			m["info"] = map[string]any{"gid_44": coldMDSTestRow("sibling-0", "up:active", 44, 0, -2)}
		}), foreign, false},
		{"foreign-row-duplicate-name", sibling(func(m map[string]any) {
			m["info"] = map[string]any{"gid_44": coldMDSTestRow("sibling-0", "up:active", 44, 0, 9), "gid_45": coldMDSTestRow("sibling-0", "up:active", 45, 1, 9)}
		}), foreign, false},
		{"foreign-row-key-not-its-gid", sibling(func(m map[string]any) {
			m["info"] = map[string]any{"gid_45": coldMDSTestRow("sibling-0", "up:active", 44, 0, 9)}
			m["up"] = map[string]any{"mds_0": uint64(44)}
		}), foreign, false},
		{"foreign-up-null", sibling(func(m map[string]any) { m["up"] = nil }), foreign, false},
		{"foreign-row-without-up-slot", siblingRow("sibling-0", "up:active", 44, 0), foreign, false},
		{"foreign-up-slot-without-row", sibling(func(m map[string]any) { m["up"] = map[string]any{"mds_0": uint64(44)} }), foreign, false},
		{"foreign-up-slot-other-rank", sibling(func(m map[string]any) {
			m["info"] = map[string]any{"gid_44": coldMDSTestRow("sibling-0", "up:active", 44, 0, 9)}
			m["up"] = map[string]any{"mds_1": uint64(44)}
		}), foreign, false},
		{"foreign-up-slot-standby-replay", sibling(func(m map[string]any) {
			m["info"] = map[string]any{"gid_44": coldMDSTestRow("sibling-0", "up:standby-replay", 44, 0, 9)}
			m["up"] = map[string]any{"mds_0": uint64(44)}
		}), foreign, false},
		{"foreign-row-duplicate-gid", sibling(func(m map[string]any) {
			m["info"] = map[string]any{"gid_44": coldMDSTestRow("sibling-0", "up:active", 44, 0, 9), "gid_45": coldMDSTestRow("sibling-1", "up:active", 44, 1, 9)}
		}), foreign, false},

		{"policy-filesystem-id", raw(func(native, _ map[string]any) {
			native["filesystems"].([]any)[0].(map[string]any)["id"] = 99
		}), policy, true},
		{"policy-metadata-pool", field("metadata_pool", 99), policy, true},
		{"policy-metadata-pool-null", field("metadata_pool", nil), policy, false},
		{"policy-data-pools", field("data_pools", []int64{99}), policy, true},
		{"policy-data-pools-null", field("data_pools", nil), policy, false},
		{"policy-max-mds", field("max_mds", 2), policy, true},
		{"policy-max-mds-missing", missing("max_mds"), policy, false},
		{"policy-standby-count", field("standby_count_wanted", 1), policy, true},
		{"policy-standby-count-missing", missing("standby_count_wanted"), policy, false},
		{"policy-flags-null", field("flags_state", nil), policy, false},
		{"policy-not-joinable", flag("joinable", false), policy, true},
		{"policy-joinable-null", flag("joinable", nil), policy, false},
		{"policy-standby-replay", flag("allow_standby_replay", true), policy, true},
		{"policy-standby-replay-null", flag("allow_standby_replay", nil), policy, false},
		{"policy-not-protected", flag("refuse_standby_for_another_fs", false), policy, true},
		{"policy-protected-null", flag("refuse_standby_for_another_fs", nil), policy, false},

		{"worker-up-null", field("up", nil), workers, false},
		{"worker-in-null", field("in", nil), workers, false},
		{"worker-failed-null", field("failed", nil), workers, false},
		{"worker-damaged-null", field("damaged", nil), workers, false},
		{"worker-stopped-null", field("stopped", nil), workers, false},
		{"worker-info-row", field("info", map[string]any{"gid_5": coldMDSTestRow("cold-target-1", "up:active", 5, 0, 7)}), workers, true},
		{"worker-up-entry", field("up", map[string]any{"mds_0": uint64(5)}), workers, true},
		{"worker-in-rank", field("in", []int{0}), workers, true},
		{"worker-failed-rank", field("failed", []int{0}), workers, true},
		{"worker-damaged-rank", field("damaged", []int{0}), workers, true},
		{"worker-stopped-rank", field("stopped", []int{0}), workers, true},

		{"filesystem-absent", raw(func(native, _ map[string]any) { native["filesystems"] = []any{} }), absent, true},
		{"only-a-sibling-present", raw(func(native, _ map[string]any) {
			native["filesystems"] = []any{map[string]any{"id": 9, "mdsmap": coldMDSTestMap("sibling", 5, 6)}}
		}), absent, true},

		{"standby-name-reserved", standby(coldMDSTestRow("cold-target-0", "up:standby", 5, -1, 9)), standbyBad, true},
		{"standby-name-reserved-alone", standby(map[string]any{"name": "cold-target-0"}), standbyBad, false},
		{"standby-name-reserved-with-rank", standby(coldMDSTestRow("cold-target-0", "up:standby", 5, 0, 9)), standbyBad, false},
		{"standby-name-reserved-active", standby(coldMDSTestRow("cold-target-0", "up:active", 5, -1, 9)), standbyBad, false},
		{"foreign-row-reserved-name-alone", sibling(func(m map[string]any) {
			m["info"] = map[string]any{"gid_44": map[string]any{"name": "cold-target-0"}}
		}), foreign, false},
		{"foreign-row-reserved-name-negative-rank", siblingRow("cold-target-0", "up:active", 44, -1), foreign, false},
		{"standby-state-oneshot-replay", withSibling(standby(coldMDSTestRow("other", "up:oneshot-replay", 5, -1, 9))), standbyBad, false},
		{"standby-state-down", withSibling(standby(coldMDSTestRow("other", "down:stopped", 5, -1, 9))), standbyBad, false},
		{"standby-state-empty", withSibling(standby(coldMDSTestRow("other", "", 5, -1, 9))), standbyBad, false},
		{"standby-state-active", withSibling(standby(coldMDSTestRow("other", "up:active", 5, -1, 9))), standbyBad, false},
		{"standby-assigned-rank", withSibling(standby(coldMDSTestRow("other", "up:standby", 5, 0, 9))), standbyBad, false},
		{"standby-gid-zero", withSibling(standby(coldMDSTestRow("other", "up:standby", 0, -1, 9))), standbyBad, false},
		{"standby-join-below-minus-one", withSibling(standby(coldMDSTestRow("other", "up:standby", 5, -1, -2))), standbyBad, false},
		{"standby-name-invalid", withSibling(standby(coldMDSTestRow("bad name", "up:standby", 5, -1, 9))), standbyBad, false},
		{"standby-duplicate-name", withSibling(func(native, _ map[string]any) {
			native["standbys"] = []any{coldMDSTestRow("other", "up:standby", 5, -1, 9), coldMDSTestRow("other", "up:standby", 6, -1, 9)}
		}), standbyBad, false},
		{"standby-duplicate-gid", withSibling(func(native, _ map[string]any) {
			native["standbys"] = []any{coldMDSTestRow("other", "up:standby", 5, -1, 9), coldMDSTestRow("another", "up:standby", 5, -1, 9)}
		}), standbyBad, false},
		{"standby-unqualified", standby(coldMDSTestRow("other", "up:standby", 5, -1, -1)), foreignSb, true},
		{"standby-for-target", standby(coldMDSTestRow("other", "up:standby", 5, -1, coldMDSFixtureTargetID())), foreignSb, true},
		{"standby-for-unknown", standby(coldMDSTestRow("other", "up:standby", 5, -1, 99)), foreignSb, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := coldMDSDecode(t, tc.edit); err == nil || err.Error() != tc.want || mdsmap.IsRefusal(err) != tc.refused {
				t.Fatalf("decoder guard changed: want %q refused=%t, got %v", tc.want, tc.refused, err)
			}
		})
	}
}

func TestColdMDSDecodeAcceptsIndependentSiblingsAndTheirStandbys(t *testing.T) {
	err := coldMDSDecode(t, func(native, _ map[string]any) {
		sibling := coldMDSTestMap("sibling", 5, 6)
		sibling["info"] = map[string]any{"gid_44": coldMDSTestRow("sibling-0", "up:active", 44, 0, 9), "gid_45": coldMDSTestRow("sibling-1", "up:standby-replay", 45, 0, 9)}
		sibling["up"] = map[string]any{"mds_0": uint64(44)}
		native["filesystems"] = append(native["filesystems"].([]any), map[string]any{"id": 9, "mdsmap": sibling})
		native["standbys"] = []any{coldMDSTestRow("sibling-2", "up:standby", 46, -1, 9)}
	})
	if err != nil {
		t.Fatalf("independent sibling refused: %v", err)
	}
}

// coldMDSFixtureTargetID is the native filesystem ID of the constructed cold
// fixture.
func coldMDSFixtureTargetID() int64 {
	return 7
}
