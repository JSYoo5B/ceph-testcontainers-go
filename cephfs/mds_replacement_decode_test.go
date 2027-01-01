package cephfs

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/mdsmap"
)

type replacementDecodeEdit func(n *replacementMDSControl, m map[string]any)

// replacementDecode runs readMDSReplacementScope over the replacement fixture
// after edit changed the native map. withWorker selects the state in which the
// reserved replacement daemon already exists (cephFSMDSReplacement.daemon set).
func replacementDecode(t *testing.T, withWorker bool, edit replacementDecodeEdit) (*mdsmap.Scope, bool, error) {
	t.Helper()
	r := newReplacementMDSFixture(t)
	if edit != nil {
		// The reader takes the native pool identity from one dump and decodes a
		// second one. The edit lands between them so only the decoded document
		// carries it, as the stopped-MDS characterization does.
		dumps := 0
		r.n.hook = func(call string) {
			if call == "fs dump --format json" {
				if dumps++; dumps == 1 {
					edit(r.n, r.n.target())
				}
			}
		}
	}
	rep := &cephFSMDSReplacement{name: "target-1"}
	if withWorker {
		rep.daemon = &MDS{}
	}
	return r.fs.fleet().readMDSReplacementScope(t.Context(), r.old.identity, rep)
}

func replacementDecodeSibling(info, up map[string]any) replacementDecodeEdit {
	return func(n *replacementMDSControl, _ map[string]any) {
		sibling := coldMDSTestMap("sibling", 5, 6)
		sibling["info"], sibling["up"] = info, up
		n.native["filesystems"] = append(n.native["filesystems"].([]any), map[string]any{"id": 8, "mdsmap": sibling})
	}
}

func replacementDecodeStandby(mod func(row map[string]any)) replacementDecodeEdit {
	return func(n *replacementMDSControl, _ map[string]any) {
		row := coldMDSTestRow("foreign", "up:standby", 5, -1, 8)
		mod(row)
		n.native["standbys"] = []any{row}
	}
}

func replacementDecodeMap(field string, value any) replacementDecodeEdit {
	return func(_ *replacementMDSControl, m map[string]any) { m[field] = value }
}

func replacementDecodeFlag(flag string, value any) replacementDecodeEdit {
	return func(_ *replacementMDSControl, m map[string]any) { m["flags_state"].(map[string]any)[flag] = value }
}

func replacementDecodeWorker(state string, mod func(row map[string]any)) replacementDecodeEdit {
	return func(n *replacementMDSControl, m map[string]any) {
		row := coldMDSTestRow("target-1", state, 33, 0, 7)
		if mod != nil {
			mod(row)
		}
		m["info"] = map[string]any{"gid_33": row}
		m["up"], m["failed"] = map[string]any{"mds_0": uint64(33)}, []int{}
	}
}

// TestMDSReplacementDecodeKeepsEveryGuardAndItsClassification pins, for the
// replacement global-map decoder, the exact refusal text of each guard group.
// It characterizes the decoder as it is, including that up:oneshot-replay is
// refused. It is a Docker-free control, not native evidence. The two guards on
// the native pool identity read for this decode (an attached pool that is
// duplicated, negative or absent) are not reachable through this fixture
// because that identity comes from the same document; they are pinned on the
// decoder directly in TestMDSReplacementDecoderRefusesInvalidPoolIdentity.
func TestMDSReplacementDecodeKeepsEveryGuardAndItsClassification(t *testing.T) {
	const (
		malformed  = "MDS replacement map is incomplete or malformed"
		registered = "original stopped MDS name is still registered"
		contradict = "MDS replacement global daemon map is contradictory"
		fsIncomp   = "MDS replacement global filesystem map is incomplete"
		rankMember = "MDS replacement global rank membership is malformed"
		reservedFS = "reserved MDS replacement name belongs to another filesystem"
		upMap      = "MDS replacement global up map has no matching daemon"
		policy     = "original MDS replacement filesystem policy changed"
		noWorker   = "original MDS replacement requires failed rank zero without a worker"
		exact      = "MDS replacement rank is not the exact new member"
		identity   = "MDS replacement native rank identity or recovery state changed"
		absent     = "original MDS replacement filesystem is absent"
		standbyBad = "MDS replacement global standby map is malformed"
		reservedSb = "reserved MDS replacement name is already registered"
		foreignSb  = "foreign standby can replace the failed original MDS rank"
	)
	sibRow := func(name, state string, gid uint64, rank int) map[string]any {
		return coldMDSTestRow(name, state, gid, rank, 8)
	}
	sibUp := map[string]any{"mds_0": uint64(44)}
	sibInfo := func(row map[string]any) map[string]any { return map[string]any{"gid_44": row} }
	fsEdit := func(mod func(entry map[string]any)) replacementDecodeEdit {
		return func(n *replacementMDSControl, _ map[string]any) {
			mod(n.native["filesystems"].([]any)[0].(map[string]any))
		}
	}
	rawEdit := func(raw string) replacementDecodeEdit {
		return func(n *replacementMDSControl, _ map[string]any) { n.raw = raw }
	}
	cases := []struct {
		name   string
		worker bool
		edit   replacementDecodeEdit
		want   string
		// refused is a complete map or container state that forbids the step.
		refused bool
	}{
		{"raw-null", false, rawEdit("null"), malformed, false},
		{"raw-filesystems-null", false, rawEdit(`{"filesystems":null,"standbys":[]}`), malformed, false},
		{"raw-standbys-missing", false, rawEdit(`{"filesystems":[]}`), malformed, false},
		{"raw-trailing", false, func(n *replacementMDSControl, _ map[string]any) { n.raw = coldMDSTestJSON(n.native) + ` {}` }, malformed, false},
		{"raw-duplicate-key", false, rawEdit(`{"standbys":[],"standbys":[],"filesystems":[]}`), malformed, false},
		{"standbys-null", false, func(n *replacementMDSControl, _ map[string]any) { n.native["standbys"] = nil }, malformed, false},

		{"standby-old-name", false, replacementDecodeStandby(func(r map[string]any) { r["name"] = "target-0" }), registered, true},
		{"standby-old-name-without-gid", false, replacementDecodeStandby(func(r map[string]any) { r["name"] = "target-0"; delete(r, "gid") }), contradict, false},
		{"standby-old-name-active", false, replacementDecodeStandby(func(r map[string]any) { r["name"], r["state"] = "target-0", "up:active" }), standbyBad, false},
		{"standby-name-missing", false, replacementDecodeStandby(func(r map[string]any) { delete(r, "name") }), contradict, false},
		{"standby-name-invalid", false, replacementDecodeStandby(func(r map[string]any) { r["name"] = "bad name" }), contradict, false},
		{"standby-gid-missing", false, replacementDecodeStandby(func(r map[string]any) { delete(r, "gid") }), contradict, false},
		{"standby-gid-zero", false, replacementDecodeStandby(func(r map[string]any) { r["gid"] = 0 }), contradict, false},
		{"standby-rank-missing", false, replacementDecodeStandby(func(r map[string]any) { delete(r, "rank") }), contradict, false},
		{"standby-join-missing", false, replacementDecodeStandby(func(r map[string]any) { delete(r, "join_fscid") }), contradict, false},
		{"standby-join-below-minus-one", false, replacementDecodeStandby(func(r map[string]any) { r["join_fscid"] = -2 }), contradict, false},
		{"standby-state-missing", false, replacementDecodeStandby(func(r map[string]any) { delete(r, "state") }), contradict, false},
		{"standby-state-oneshot-replay", false, replacementDecodeStandby(func(r map[string]any) { r["state"] = "up:oneshot-replay" }), contradict, false},
		{"standby-state-down", false, replacementDecodeStandby(func(r map[string]any) { r["state"] = "down:stopped" }), contradict, false},
		{"standby-state-unknown-name", false, replacementDecodeStandby(func(r map[string]any) { r["state"] = "???" }), contradict, false},
		{"standby-state-empty", false, replacementDecodeStandby(func(r map[string]any) { r["state"] = "" }), contradict, false},
		{"standby-duplicate-name", false, func(n *replacementMDSControl, m map[string]any) {
			replacementDecodeSibling(map[string]any{}, map[string]any{})(n, m)
			n.native["standbys"] = []any{coldMDSTestRow("foreign", "up:standby", 5, -1, 8), coldMDSTestRow("foreign", "up:standby", 6, -1, 8)}
		}, contradict, false},
		{"standby-duplicate-gid", false, func(n *replacementMDSControl, m map[string]any) {
			replacementDecodeSibling(map[string]any{}, map[string]any{})(n, m)
			n.native["standbys"] = []any{coldMDSTestRow("foreign", "up:standby", 5, -1, 8), coldMDSTestRow("other", "up:standby", 5, -1, 8)}
		}, contradict, false},

		{"filesystem-negative-id", false, func(n *replacementMDSControl, _ map[string]any) {
			n.native["filesystems"] = append(n.native["filesystems"].([]any), map[string]any{"id": -1, "mdsmap": coldMDSTestMap("sibling", 5, 6)})
		}, fsIncomp, false},
		{"filesystem-id-missing-field", false, func(n *replacementMDSControl, _ map[string]any) {
			n.native["filesystems"] = append(n.native["filesystems"].([]any), map[string]any{"mdsmap": coldMDSTestMap("sibling", 5, 6)})
		}, fsIncomp, false},
		{"filesystem-duplicate-id", false, func(n *replacementMDSControl, _ map[string]any) {
			n.native["filesystems"] = append(n.native["filesystems"].([]any), map[string]any{"id": 7, "mdsmap": coldMDSTestMap("sibling", 5, 6)})
		}, fsIncomp, false},
		{"filesystem-mdsmap-null", false, func(n *replacementMDSControl, _ map[string]any) {
			n.native["filesystems"] = append(n.native["filesystems"].([]any), map[string]any{"id": 8, "mdsmap": nil})
		}, fsIncomp, false},
		{"filesystem-name-empty", false, func(n *replacementMDSControl, _ map[string]any) {
			n.native["filesystems"] = append(n.native["filesystems"].([]any), map[string]any{"id": 8, "mdsmap": coldMDSTestMap("", 5, 6)})
		}, fsIncomp, false},
		{"filesystem-duplicate-name", false, func(n *replacementMDSControl, _ map[string]any) {
			n.native["filesystems"] = append(n.native["filesystems"].([]any), map[string]any{"id": 8, "mdsmap": coldMDSTestMap("target", 5, 6)})
		}, fsIncomp, false},
		{"filesystem-info-null", false, func(n *replacementMDSControl, _ map[string]any) {
			sibling := coldMDSTestMap("sibling", 5, 6)
			sibling["info"] = nil
			n.native["filesystems"] = append(n.native["filesystems"].([]any), map[string]any{"id": 8, "mdsmap": sibling})
		}, fsIncomp, false},
		{"filesystem-up-null", false, func(n *replacementMDSControl, _ map[string]any) {
			sibling := coldMDSTestMap("sibling", 5, 6)
			sibling["up"] = nil
			n.native["filesystems"] = append(n.native["filesystems"].([]any), map[string]any{"id": 8, "mdsmap": sibling})
		}, fsIncomp, false},

		{"sibling-row-old-name", false, replacementDecodeSibling(sibInfo(sibRow("target-0", "up:active", 44, 0)), sibUp), registered, true},
		{"sibling-row-state-oneshot-replay", false, replacementDecodeSibling(sibInfo(sibRow("sibling-0", "up:oneshot-replay", 44, 0)), sibUp), contradict, false},
		{"sibling-row-state-down", false, replacementDecodeSibling(sibInfo(sibRow("sibling-0", "down:stopped", 44, 0)), sibUp), contradict, false},
		{"sibling-row-duplicate-gid-across-filesystems", false, func(n *replacementMDSControl, _ map[string]any) {
			n.native["standbys"] = []any{coldMDSTestRow("foreign", "up:standby", 44, -1, 8)}
			replacementDecodeSibling(sibInfo(sibRow("sibling-0", "up:active", 44, 0)), sibUp)(n, nil)
		}, contradict, false},
		{"sibling-row-key-mismatch", false, replacementDecodeSibling(map[string]any{"gid_45": sibRow("sibling-0", "up:active", 44, 0)}, sibUp), rankMember, false},
		{"sibling-row-negative-rank", false, replacementDecodeSibling(sibInfo(sibRow("sibling-0", "up:active", 44, -1)), sibUp), rankMember, false},
		{"sibling-row-state-boot", false, replacementDecodeSibling(sibInfo(sibRow("sibling-0", "up:boot", 44, 0)), sibUp), rankMember, false},
		{"sibling-row-state-standby", false, replacementDecodeSibling(sibInfo(sibRow("sibling-0", "up:standby", 44, 0)), sibUp), rankMember, false},
		{"sibling-row-assigned-without-up", false, replacementDecodeSibling(sibInfo(sibRow("sibling-0", "up:active", 44, 0)), map[string]any{}), rankMember, false},
		{"sibling-row-reserved-name", false, replacementDecodeSibling(sibInfo(sibRow("target-1", "up:active", 44, 0)), sibUp), reservedFS, true},
		{"sibling-up-without-info", false, replacementDecodeSibling(map[string]any{}, sibUp), upMap, false},
		{"sibling-up-gid-zero", false, replacementDecodeSibling(map[string]any{}, map[string]any{"mds_0": uint64(0)}), upMap, false},
		{"sibling-up-key-mismatch", false, replacementDecodeSibling(sibInfo(sibRow("sibling-0", "up:standby-replay", 44, 0)), map[string]any{"mds_1": uint64(44)}), upMap, false},
		{"sibling-up-standby-replay", false, replacementDecodeSibling(sibInfo(sibRow("sibling-0", "up:standby-replay", 44, 0)), sibUp), upMap, false},

		{"policy-filesystem-id", false, fsEdit(func(e map[string]any) { e["id"] = 99 }), policy, true},
		{"policy-metadata-pool", false, replacementDecodeMap("metadata_pool", 2), policy, true},
		{"policy-metadata-pool-null", false, replacementDecodeMap("metadata_pool", nil), policy, false},
		{"policy-data-pools", false, replacementDecodeMap("data_pools", []int64{2}), policy, true},
		{"policy-data-pools-null", false, replacementDecodeMap("data_pools", nil), policy, false},
		{"policy-max-mds", false, replacementDecodeMap("max_mds", 2), policy, true},
		{"policy-max-mds-null", false, replacementDecodeMap("max_mds", nil), policy, false},
		{"policy-standby-count", false, replacementDecodeMap("standby_count_wanted", 1), policy, true},
		{"policy-standby-count-null", false, replacementDecodeMap("standby_count_wanted", nil), policy, false},
		{"policy-flags-null", false, replacementDecodeMap("flags_state", nil), policy, false},
		{"policy-not-joinable", false, replacementDecodeFlag("joinable", false), policy, true},
		{"policy-joinable-null", false, replacementDecodeFlag("joinable", nil), policy, false},
		{"policy-standby-replay", false, replacementDecodeFlag("allow_standby_replay", true), policy, true},
		{"policy-standby-replay-null", false, replacementDecodeFlag("allow_standby_replay", nil), policy, false},
		{"policy-not-protected", false, replacementDecodeFlag("refuse_standby_for_another_fs", false), policy, true},
		{"policy-protected-null", false, replacementDecodeFlag("refuse_standby_for_another_fs", nil), policy, false},
		{"policy-in-empty", false, replacementDecodeMap("in", []int{}), policy, true},
		{"policy-in-other-rank", false, replacementDecodeMap("in", []int{1}), policy, true},
		{"policy-in-null", false, replacementDecodeMap("in", nil), policy, false},
		{"policy-failed-null", false, replacementDecodeMap("failed", nil), policy, false},
		{"policy-damaged-null", false, replacementDecodeMap("damaged", nil), policy, false},
		{"policy-stopped-null", false, replacementDecodeMap("stopped", nil), policy, false},
		{"policy-damaged-rank", false, replacementDecodeMap("damaged", []int{0}), policy, true},
		{"policy-stopped-rank", false, replacementDecodeMap("stopped", []int{0}), policy, true},
		{"policy-stopped-rank-negative", false, replacementDecodeMap("stopped", []int{-1}), policy, true},
		{"policy-stopped-rank-beside-a-retired-one", false, replacementDecodeMap("stopped", []int{1, 0}), policy, true},
		{"policy-stopped-rank-duplicate", false, replacementDecodeMap("stopped", []int{1, 1}), policy, true},

		{"no-worker-failed-empty", false, replacementDecodeMap("failed", []int{}), noWorker, true},
		{"no-worker-failed-other-rank", false, replacementDecodeMap("failed", []int{1}), noWorker, true},
		{"no-worker-failed-extra-rank", false, replacementDecodeMap("failed", []int{0, 1}), noWorker, true},
		{"no-worker-registered-new-name", false, replacementDecodeWorker("up:active", nil), noWorker, true},

		{"worker-failed-extra-rank", true, replacementDecodeMap("failed", []int{0, 1}), exact, true},
		{"worker-failed-with-member", true, func(n *replacementMDSControl, m map[string]any) {
			replacementDecodeWorker("up:active", nil)(n, m)
			m["failed"] = []int{0}
		}, exact, true},
		{"worker-two-members", true, func(n *replacementMDSControl, m map[string]any) {
			replacementDecodeWorker("up:active", nil)(n, m)
			m["info"].(map[string]any)["gid_34"] = coldMDSTestRow("target-2", "up:standby-replay", 34, 0, 7)
		}, exact, true},
		{"worker-wrong-name", true, replacementDecodeWorker("up:active", func(r map[string]any) { r["name"] = "target-2" }), identity, true},
		{"worker-wrong-join", true, replacementDecodeWorker("up:active", func(r map[string]any) { r["join_fscid"] = 8 }), identity, true},
		{"worker-laggy", true, replacementDecodeWorker("up:active", func(r map[string]any) { r["laggy_since"] = "2026-10-08T01:00:00Z" }), identity, true},
		{"worker-laggy-null", true, replacementDecodeWorker("up:active", func(r map[string]any) { r["laggy_since"] = nil }), identity, false},
		{"worker-state-oneshot-replay", true, replacementDecodeWorker("up:oneshot-replay", nil), contradict, false},
		{"worker-state-creating", true, replacementDecodeWorker("up:creating", nil), identity, true},
		{"worker-state-starting", true, replacementDecodeWorker("up:starting", nil), identity, true},
		{"worker-state-stopping", true, replacementDecodeWorker("up:stopping", nil), identity, true},
		{"worker-state-standby", true, replacementDecodeWorker("up:standby", nil), rankMember, false},
		{"worker-state-boot", true, replacementDecodeWorker("up:boot", nil), rankMember, false},
		{"worker-state-standby-replay", true, replacementDecodeWorker("up:standby-replay", nil), upMap, false},

		{"filesystem-absent", false, func(n *replacementMDSControl, _ map[string]any) { n.native["filesystems"] = []any{} }, absent, true},
		{"only-a-sibling-present", false, func(n *replacementMDSControl, _ map[string]any) {
			n.native["filesystems"] = []any{map[string]any{"id": 8, "mdsmap": coldMDSTestMap("sibling", 5, 6)}}
		}, absent, true},

		{"global-standby-assigned-rank", false, replacementDecodeStandby(func(r map[string]any) { r["rank"] = 0 }), standbyBad, false},
		{"global-standby-state-active", false, replacementDecodeStandby(func(r map[string]any) { r["state"] = "up:active" }), standbyBad, false},
		{"global-standby-state-standby-replay", false, replacementDecodeStandby(func(r map[string]any) { r["state"] = "up:standby-replay" }), standbyBad, false},
		{"reserved-standby-without-worker", false, replacementDecodeStandby(func(r map[string]any) { r["name"], r["join_fscid"] = "target-1", 7 }), reservedSb, true},
		{"reserved-standby-foreign-join", true, replacementDecodeStandby(func(r map[string]any) { r["name"], r["join_fscid"] = "target-1", 8 }), reservedSb, true},
		{"reserved-standby-laggy", true, replacementDecodeStandby(func(r map[string]any) {
			r["name"], r["join_fscid"], r["laggy_since"] = "target-1", 7, "2026-10-08T01:00:00Z"
		}), reservedSb, true},
		{"foreign-standby-unqualified", false, replacementDecodeStandby(func(r map[string]any) { r["join_fscid"] = -1 }), foreignSb, true},
		{"foreign-standby-for-target", false, replacementDecodeStandby(func(r map[string]any) { r["join_fscid"] = 7 }), foreignSb, true},
		{"foreign-standby-for-unknown", false, replacementDecodeStandby(func(r map[string]any) { r["join_fscid"] = 99 }), foreignSb, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scope, ready, err := replacementDecode(t, tc.worker, tc.edit)
			if err == nil || err.Error() != tc.want || scope != nil || ready || errors.Is(err, ceph.ErrInvalidRequest) != tc.refused {
				t.Fatalf("decoder guard changed: want %q refused=%t, got %+v %v %v", tc.want, tc.refused, scope, ready, err)
			}
		})
	}
}

func TestMDSReplacementDecodeAcceptsTheExactStates(t *testing.T) {
	sibling := func(info, up map[string]any) replacementDecodeEdit { return replacementDecodeSibling(info, up) }
	cases := []struct {
		name   string
		worker bool
		edit   replacementDecodeEdit
		ready  bool
	}{
		{"no-worker-failed-rank", false, nil, false},
		{"no-worker-retired-ranks", false, replacementDecodeMap("stopped", []int{2, 1}), false},
		{"worker-active-retired-rank", true, func(n *replacementMDSControl, m map[string]any) {
			replacementDecodeWorker("up:active", nil)(n, m)
			m["stopped"] = []int{1}
		}, true},
		{"worker-not-yet-registered", true, nil, false},
		{"worker-replay", true, replacementDecodeWorker("up:replay", nil), false},
		{"worker-resolve", true, replacementDecodeWorker("up:resolve", nil), false},
		{"worker-reconnect", true, replacementDecodeWorker("up:reconnect", nil), false},
		{"worker-rejoin", true, replacementDecodeWorker("up:rejoin", nil), false},
		{"worker-clientreplay", true, replacementDecodeWorker("up:clientreplay", nil), false},
		{"worker-active", true, replacementDecodeWorker("up:active", nil), true},
		{"worker-standby-for-owned-filesystem", true, replacementDecodeStandby(func(r map[string]any) { r["name"], r["join_fscid"] = "target-1", 7 }), false},
		{"foreign-standby-for-sibling", false, func(n *replacementMDSControl, m map[string]any) {
			replacementDecodeSibling(map[string]any{}, map[string]any{})(n, m)
			replacementDecodeStandby(func(map[string]any) {})(n, m)
		}, false},
		{"sibling-active-member", false, sibling(map[string]any{"gid_44": coldMDSTestRow("sibling-0", "up:active", 44, 0, 8)}, map[string]any{"mds_0": uint64(44)}), false},
		{"sibling-standby-replay-member", false, sibling(map[string]any{"gid_44": coldMDSTestRow("sibling-0", "up:standby-replay", 44, 0, 8)}, map[string]any{}), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scope, ready, err := replacementDecode(t, tc.worker, tc.edit)
			if err != nil || ready != tc.ready || scope == nil || scope.Active != 1 || scope.Standby != 0 || !scope.Joinable || scope.Replay || !scope.Protected || !slices.Equal(scope.DataPools, []int64{1}) || !slices.Equal(scope.PoolNames, []string{"target-data"}) {
				t.Fatalf("accepted state changed: %+v ready=%v %v", scope, ready, err)
			}
		})
	}
}

// TestMDSReplacementDecodeReturnsTheScopeWithAContextError pins the last line
// of the reader: a context that ends after the map was read and accepted is
// reported next to the decoded scope, not instead of a decode refusal.
func TestMDSReplacementDecodeReturnsTheScopeWithAContextError(t *testing.T) {
	r := newReplacementMDSFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	dumps := 0
	r.n.hook = func(call string) {
		if call == "fs dump --format json" {
			if dumps++; dumps == 2 {
				cancel()
			}
		}
	}
	scope, ready, err := r.fs.fleet().readMDSReplacementScope(ctx, r.old.identity, &cephFSMDSReplacement{name: "target-1"})
	if scope == nil || ready || err == nil || err.Error() != "context canceled" {
		t.Fatalf("scope and context error changed: %+v ready=%v %v", scope, ready, err)
	}
}

// TestMDSReplacementDecodeNativeReadFailuresKeepTheirContext pins the two
// native queries of the reader and their failure text: the pool read fails
// first, the map read second, and neither reaches the decoder.
func TestMDSReplacementDecodeNativeReadFailuresKeepTheirContext(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		failOn     int
	}{
		{"pool-read", "read original MDS replacement pools", 1},
		{"map-read", "read original MDS replacement map", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newReplacementMDSFixture(t)
			dumps := 0
			r.n.hook = func(call string) {
				if call == "fs dump --format json" {
					if dumps++; dumps == tc.failOn {
						r.n.fail = call
					}
				}
			}
			scope, ready, err := r.fs.fleet().readMDSReplacementScope(t.Context(), r.old.identity, &cephFSMDSReplacement{name: "target-1"})
			if err == nil || err.Error() != tc.want || scope != nil || ready {
				t.Fatalf("native read failure changed: want %q, got %+v %v %v", tc.want, scope, ready, err)
			}
		})
	}
}

// TestMDSReplacementDecoderRefusesInvalidPoolIdentity pins the two guards on the
// native pool identity that the reader fixture cannot reach, because the
// identity is read from the same document: it calls the decoder directly.
func TestMDSReplacementDecoderRefusesInvalidPoolIdentity(t *testing.T) {
	r := newReplacementMDSFixture(t)
	pools, err := r.fs.base().ReadNativePools(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	data := []byte(coldMDSTestJSON(r.n.native))
	want := func(dataPools []int64) mdsmap.ReplacementExpectation {
		clone := *pools
		clone.DataPools = dataPools
		return mdsmap.ReplacementExpectation{OldName: "target-0", Filesystem: "target", ReservedName: "target-1", Native: mdsMapNative(r.old.identity.native), Pools: mdsMapPools(&clone)}
	}
	// The document attaches pool 1; the identity must agree for the policy
	// guard to pass before the pool guards run.
	if state, err := mdsmap.DecodeReplacement(data, want([]int64{1})); err != nil || state == nil || state.Ready {
		t.Fatalf("baseline decode changed: %+v %v", state, err)
	}
	for _, tc := range []struct {
		name      string
		dataPools []int64
		want      string
	}{
		{"identity-differs-from-document", []int64{2}, "original MDS replacement filesystem policy changed"},
	} {
		if _, err := mdsmap.DecodeReplacement(data, want(tc.dataPools)); err == nil || err.Error() != tc.want {
			t.Fatalf("%s: %v", tc.name, err)
		}
	}
	// Duplicated and negative attachments need the document to attach them too.
	for name, attached := range map[string][]int64{"duplicate": {1, 1}, "negative": {-1}} {
		m := r.n.target()
		m["data_pools"] = attached
		if _, err := mdsmap.DecodeReplacement([]byte(coldMDSTestJSON(r.n.native)), want(attached)); err == nil || err.Error() != "MDS replacement data attachments are invalid or duplicated" {
			t.Fatalf("%s attachment: %v", name, err)
		}
	}
	m := r.n.target()
	m["data_pools"] = []int64{9}
	if _, err := mdsmap.DecodeReplacement([]byte(coldMDSTestJSON(r.n.native)), want([]int64{9})); err == nil || err.Error() != "MDS replacement attached pool is unavailable" {
		t.Fatalf("absent attached pool: %v", err)
	}
}
