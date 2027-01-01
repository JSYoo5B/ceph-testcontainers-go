package cephfs

import (
	"errors"
	"go/ast"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/mdsmap"
)

type stoppedMDSEdit func(n *stoppedMDSControl, m map[string]any, survivor *stoppedMDSDaemon)

// stoppedMDSDecode runs the real stopped-MDS decoder over the fixture map after
// edit changed it, with the fixture's survivor daemon and pool identity.
func stoppedMDSDecode(t *testing.T, edit stoppedMDSEdit) (*mdsmap.Scope, error) {
	t.Helper()
	fs, native, target, _, survivor := stoppedMDSFixture(t)
	// The pool identity comes from the same dump, so it is read from the
	// settled map and only the decoded bytes carry the edit.
	pools, err := fs.base().ReadNativePools(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if edit != nil {
		edit(native, native.target(), survivor)
	}
	data := []byte(coldMDSTestJSON(native.native))
	if native.raw != "" {
		data = []byte(native.raw)
	}
	return fs.fleet().decodeStoppedMDSScope(t.Context(), target.identity, pools, data)
}

func stoppedMDSInfoRow(m map[string]any, key string) map[string]any {
	return m["info"].(map[string]any)[key].(map[string]any)
}

// A reduction of max_mds leaves the retired ranks in the stopped list, where
// the MON keeps them.
func TestStoppedMDSDecodeAcceptsRetiredRanks(t *testing.T) {
	for _, retired := range [][]int{{1}, {2, 1}} {
		scope, err := stoppedMDSDecode(t, func(_ *stoppedMDSControl, m map[string]any, _ *stoppedMDSDaemon) { m["stopped"] = retired })
		if err != nil || scope == nil || scope.Active != 1 {
			t.Fatalf("retired ranks %v: %+v %v", retired, scope, err)
		}
	}
}

func TestStoppedMDSDecodeAcceptsTheSettledBaseline(t *testing.T) {
	scope, err := stoppedMDSDecode(t, nil)
	if err != nil || scope == nil || scope.Active != 1 || scope.Standby != 1 || !scope.Joinable || scope.Replay || !scope.Protected || !slices.Equal(scope.DataPools, []int64{1}) || !slices.Equal(scope.PoolNames, []string{"target-data"}) {
		t.Fatalf("baseline decode changed: %+v %v", scope, err)
	}
}

// TestStoppedMDSDecodeKeepsEveryGuardAndItsClassification pins, for the
// stopped-MDS global-map decoder, the exact refusal text of each guard group.
// It characterizes the decoder: the decode and the survivor verification must
// keep every guard on the same side of the final scope return, and an
// unsupported state such as up:oneshot-replay stays refused. The "no complete
// active survivor set" guard is not listed: the earlier policy and membership
// guards already refuse every map that could reach it, so no fixture isolates
// it, and it stays as defense in depth. It is a Docker-free control, not native
// evidence.
func TestStoppedMDSDecodeKeepsEveryGuardAndItsClassification(t *testing.T) {
	const (
		decode     = "decode stopped MDS global map"
		malformed  = "stopped MDS global daemon identity is present or malformed"
		standbyBad = "stopped MDS global standby identity is present or malformed"
		registered = "original stopped MDS name is still registered"
		entries    = "stopped MDS filesystem entries are incomplete or duplicated"
		assigned   = "global stopped MDS assigned membership is incomplete"
		contradict = "global stopped MDS info membership is contradictory"
		policy     = "original stopped MDS filesystem policy or settled ranks changed"
		ranks      = "stopped MDS active rank set is malformed"
		unsettled  = "stopped MDS target has unsettled or foreign assigned members"
		laggySb    = "owned MDS standby is laggy or has malformed laggy state"
		survivors  = "stopped MDS has an unconfirmed or foreign survivor"
		unowned    = "stopped MDS target includes unowned or missing survivors"
		notRunning = "original MDS survivor is not running normally"
	)
	setState := func(key, state string) stoppedMDSEdit {
		return func(_ *stoppedMDSControl, m map[string]any, _ *stoppedMDSDaemon) {
			stoppedMDSInfoRow(m, key)["state"] = state
		}
	}
	setPolicy := func(field string, value any) stoppedMDSEdit {
		return func(_ *stoppedMDSControl, m map[string]any, _ *stoppedMDSDaemon) { m[field] = value }
	}
	setFlag := func(flag string, value bool) stoppedMDSEdit {
		return func(_ *stoppedMDSControl, m map[string]any, _ *stoppedMDSDaemon) {
			m["flags_state"].(map[string]any)[flag] = value
		}
	}
	standby := func(state string, rank int, extra map[string]any) stoppedMDSEdit {
		return func(n *stoppedMDSControl, _ map[string]any, _ *stoppedMDSDaemon) {
			row := coldMDSTestRow("target-9", state, 19, rank, 7)
			for k, v := range extra {
				row[k] = v
			}
			n.native["standbys"] = []any{row}
		}
	}
	cases := []struct {
		name string
		edit stoppedMDSEdit
		want string
		// refused is a complete map or container state that forbids the step.
		refused bool
	}{
		{"decode-null", func(n *stoppedMDSControl, _ map[string]any, _ *stoppedMDSDaemon) { n.raw = "null" }, decode, false},
		{"decode-trailing", func(n *stoppedMDSControl, _ map[string]any, _ *stoppedMDSDaemon) {
			n.raw = coldMDSTestJSON(n.native) + " {}"
		}, decode, false},
		{"decode-standbys-null", func(n *stoppedMDSControl, _ map[string]any, _ *stoppedMDSDaemon) { n.native["standbys"] = nil }, decode, false},
		{"decode-filesystems-missing", func(n *stoppedMDSControl, _ map[string]any, _ *stoppedMDSDaemon) { delete(n.native, "filesystems") }, decode, false},
		{"target-in-info", func(_ *stoppedMDSControl, m map[string]any, _ *stoppedMDSDaemon) {
			m["info"].(map[string]any)["gid_11"] = coldMDSTestRow("target-0", "up:standby-replay", 11, 0, 7)
		}, registered, true},
		{"target-in-standbys", func(n *stoppedMDSControl, _ map[string]any, _ *stoppedMDSDaemon) {
			n.native["standbys"] = []any{coldMDSTestRow("target-0", "up:standby", 11, -1, 7)}
		}, registered, true},
		{"target-name-alone-in-info", func(_ *stoppedMDSControl, m map[string]any, _ *stoppedMDSDaemon) {
			m["info"].(map[string]any)["gid_11"] = map[string]any{"name": "target-0"}
		}, malformed, false},
		{"target-name-alone-in-standbys", func(n *stoppedMDSControl, _ map[string]any, _ *stoppedMDSDaemon) {
			n.native["standbys"] = []any{map[string]any{"name": "target-0"}}
		}, standbyBad, false},
		{"target-with-rank-in-standbys", func(n *stoppedMDSControl, _ map[string]any, _ *stoppedMDSDaemon) {
			n.native["standbys"] = []any{coldMDSTestRow("target-0", "up:standby", 11, 0, 7)}
		}, standbyBad, false},
		{"info-state-oneshot-replay", setState("gid_12", "up:oneshot-replay"), malformed, false},
		{"info-state-down", setState("gid_12", "down:stopped"), malformed, false},
		{"info-state-unknown-name", setState("gid_12", "???"), malformed, false},
		{"info-state-empty", setState("gid_12", ""), malformed, false},
		{"info-state-standby", setState("gid_12", "up:standby"), malformed, false},
		{"info-state-boot", setState("gid_12", "up:boot"), malformed, false},
		{"info-key-mismatch", func(_ *stoppedMDSControl, m map[string]any, _ *stoppedMDSDaemon) {
			m["info"] = map[string]any{"gid_012": stoppedMDSInfoRow(m, "gid_12")}
		}, malformed, false},
		{"info-row-gid-zero", func(_ *stoppedMDSControl, m map[string]any, _ *stoppedMDSDaemon) {
			stoppedMDSInfoRow(m, "gid_12")["gid"] = 0
		}, malformed, false},
		{"info-row-negative-rank", func(_ *stoppedMDSControl, m map[string]any, _ *stoppedMDSDaemon) {
			stoppedMDSInfoRow(m, "gid_12")["rank"] = -1
		}, malformed, false},
		{"sibling-duplicate-name", func(n *stoppedMDSControl, _ map[string]any, _ *stoppedMDSDaemon) {
			n.native["filesystems"] = append(n.native["filesystems"].([]any), map[string]any{"id": 8, "mdsmap": coldMDSTestMap("target", 9, 10)})
		}, entries, false},
		{"filesystem-negative-id", func(n *stoppedMDSControl, _ map[string]any, _ *stoppedMDSDaemon) {
			n.native["filesystems"] = append(n.native["filesystems"].([]any), map[string]any{"id": -1, "mdsmap": coldMDSTestMap("sibling", 9, 10)})
		}, entries, false},
		{"up-without-info", setPolicy("up", map[string]any{"mds_0": uint64(999)}), assigned, false},
		{"up-bad-key", setPolicy("up", map[string]any{"mds_00": uint64(12)}), assigned, false},
		{"info-contradicts-up", func(_ *stoppedMDSControl, m map[string]any, _ *stoppedMDSDaemon) {
			m["info"].(map[string]any)["gid_14"] = coldMDSTestRow("target-4", "up:active", 14, 0, 7)
		}, contradict, false},
		{"policy-max-mds", setPolicy("max_mds", 2), policy, true},
		{"policy-standby-count", setPolicy("standby_count_wanted", 0), policy, true},
		{"policy-metadata-pool", setPolicy("metadata_pool", 2), policy, true},
		{"policy-data-pools", setPolicy("data_pools", []int64{2}), policy, true},
		{"policy-not-joinable", setFlag("joinable", false), policy, true},
		{"policy-standby-replay", setFlag("allow_standby_replay", true), policy, true},
		{"policy-not-protected", setFlag("refuse_standby_for_another_fs", false), policy, true},
		{"policy-failed-rank", setPolicy("failed", []int{0}), policy, true},
		{"policy-damaged-rank", setPolicy("damaged", []int{0}), policy, true},
		{"policy-stopped-null", setPolicy("stopped", nil), policy, false},
		{"policy-stopped-rank", setPolicy("stopped", []int{0}), policy, true},
		{"policy-stopped-rank-negative", setPolicy("stopped", []int{-1}), policy, true},
		{"policy-stopped-rank-beside-a-retired-one", setPolicy("stopped", []int{1, 0}), policy, true},
		{"policy-stopped-rank-duplicate", setPolicy("stopped", []int{1, 1}), policy, true},
		{"policy-stopped-rank-still-in", func(_ *stoppedMDSControl, m map[string]any, _ *stoppedMDSDaemon) {
			m["stopped"], m["in"] = []int{1}, []int{1}
		}, policy, true},
		{"policy-in-length", setPolicy("in", []int{}), policy, true},
		{"policy-in-null", setPolicy("in", nil), policy, false},
		{"policy-flags-null", setPolicy("flags_state", nil), policy, false},
		{"filesystem-id-drift", func(n *stoppedMDSControl, _ map[string]any, _ *stoppedMDSDaemon) {
			n.native["filesystems"].([]any)[0].(map[string]any)["id"] = 99
		}, policy, true},
		{"in-rank-out-of-range", setPolicy("in", []int{1}), ranks, false},
		{"info-join-foreign", func(_ *stoppedMDSControl, m map[string]any, _ *stoppedMDSDaemon) {
			stoppedMDSInfoRow(m, "gid_12")["join_fscid"] = 99
		}, unsettled, true},
		{"info-laggy", func(_ *stoppedMDSControl, m map[string]any, _ *stoppedMDSDaemon) {
			stoppedMDSInfoRow(m, "gid_12")["laggy_since"] = "2026-10-08T01:00:00Z"
		}, unsettled, true},
		{"info-laggy-null", func(_ *stoppedMDSControl, m map[string]any, _ *stoppedMDSDaemon) {
			stoppedMDSInfoRow(m, "gid_12")["laggy_since"] = nil
		}, unsettled, false},
		{"info-state-starting", setState("gid_12", "up:starting"), unsettled, true},
		{"standby-state-oneshot-replay", standby("up:oneshot-replay", -1, nil), standbyBad, false},
		{"standby-state-down", standby("down:stopped", -1, nil), standbyBad, false},
		{"standby-state-empty", standby("", -1, nil), standbyBad, false},
		{"standby-state-active", standby("up:active", -1, nil), standbyBad, false},
		{"standby-assigned-rank", standby("up:standby", 0, nil), standbyBad, false},
		{"standby-duplicate-gid", func(n *stoppedMDSControl, _ map[string]any, _ *stoppedMDSDaemon) {
			n.native["standbys"] = []any{coldMDSTestRow("target-9", "up:standby", 12, -1, 7)}
		}, standbyBad, false},
		{"standby-laggy", standby("up:standby", -1, map[string]any{"laggy_since": "2026-10-08T01:00:00Z"}), laggySb, true},
		{"survivor-unregistered", func(_ *stoppedMDSControl, m map[string]any, _ *stoppedMDSDaemon) {
			stoppedMDSInfoRow(m, "gid_12")["name"] = "foreign-0"
		}, survivors, true},
		{"survivor-extra-registered", standby("up:standby", -1, nil), unowned, true},
		{"survivor-not-running", func(_ *stoppedMDSControl, _ map[string]any, s *stoppedMDSDaemon) { s.state.Running = false }, notRunning, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			scope, err := stoppedMDSDecode(t, tc.edit)
			if err == nil || err.Error() != tc.want || scope != nil || errors.Is(err, ceph.ErrInvalidRequest) != tc.refused {
				t.Fatalf("decoder guard changed: want %q refused=%t, got %+v %v", tc.want, tc.refused, scope, err)
			}
		})
	}
}

// calleeName returns the called function or method name of call.
func calleeName(call *ast.CallExpr) string {
	switch fun := call.Fun.(type) {
	case *ast.Ident:
		return fun.Name
	case *ast.SelectorExpr:
		return fun.Sel.Name
	}
	return ""
}

// TestStoppedMDSScopeReadHasOneDecodeThenOneSurvivorVerification pins the
// caller table of the scope read: the decoder and the survivor verification are
// called only by decodeStoppedMDSScope, decoding comes first and the verified
// scope is what it returns, and Docker inspection appears only in the pinned
// functions (the stopped target proof, the replacement observation and the
// survivor verification), never in the decoder.
func TestStoppedMDSScopeReadHasOneDecodeThenOneSurvivorVerification(t *testing.T) {
	callers := map[string][]string{}
	var scopeFn *ast.FuncDecl
	inspectIn := map[string]int{}
	for _, parsed := range parseCephFSProductionFiles(t) {
		for _, decl := range parsed.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			if fn.Name.Name == "decodeStoppedMDSScope" {
				scopeFn = fn
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				switch name := calleeName(call); name {
				case "DecodeStopped", "verifyStoppedMDSSurvivors", "decodeStoppedMDSScope":
					callers[name] = append(callers[name], fn.Name.Name)
				case "Inspect":
					inspectIn[fn.Name.Name]++
				}
				return true
			})
		}
	}
	want := map[string][]string{
		"DecodeStopped":             {"decodeStoppedMDSScope"},
		"verifyStoppedMDSSurvivors": {"decodeStoppedMDSScope"},
		"decodeStoppedMDSScope":     {"readStoppedMDSScope"},
	}
	if !reflect.DeepEqual(callers, want) {
		t.Errorf("caller table changed: %v, pinned %v", callers, want)
	}
	if !reflect.DeepEqual(inspectIn, map[string]int{"inspectStoppedMDS": 1, "observeMDSReplacement": 1, "verifyStoppedMDSSurvivors": 1}) {
		t.Errorf("Docker inspection moved: %v", inspectIn)
	}
	if scopeFn == nil {
		t.Fatal("decodeStoppedMDSScope is missing")
	}
	var order []string
	returned := false
	ast.Inspect(scopeFn.Body, func(n ast.Node) bool {
		switch node := n.(type) {
		case *ast.CallExpr:
			if name := calleeName(node); name == "DecodeStopped" || name == "verifyStoppedMDSSurvivors" {
				order = append(order, name)
			}
		case *ast.ReturnStmt:
			if len(node.Results) == 1 {
				if call, ok := node.Results[0].(*ast.CallExpr); ok && calleeName(call) == "verifyStoppedMDSSurvivors" {
					returned = true
				}
			}
		}
		return true
	})
	if !slices.Equal(order, []string{"DecodeStopped", "verifyStoppedMDSSurvivors"}) || !returned {
		t.Errorf("decode must come first and the verified scope must be returned: %v returned=%v", order, returned)
	}
}

// TestMDSRowStateListIsNotCopied guards the shared allowlist from this side:
// no production file of the package writes the daemon state names, which
// mdsmap.StateAccepted holds once.
func TestMDSRowStateListIsNotCopied(t *testing.T) {
	for file, parsed := range parseCephFSProductionFiles(t) {
		ast.Inspect(parsed, func(n ast.Node) bool {
			if lit, ok := n.(*ast.BasicLit); ok && strings.Contains(lit.Value, `"up:creating"`) {
				t.Errorf("%s writes a second copy of the daemon state list", file)
			}
			return true
		})
	}
}
