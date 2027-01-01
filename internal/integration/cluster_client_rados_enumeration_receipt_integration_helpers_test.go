package integration_test

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
)

// radosEnumerationScript is the native oracle of PG object enumeration,
// built from python-rados, the rados and ceph CLIs and the image's librados
// through ctypes. Given a replicated pool with a power-of-two pg_num, it:
//
//   - maps candidate object names with the MON's osd map command until every
//     PG of the pool holds at least seven objects of namespace enum-a, writes
//     them and eight objects of namespace enum-b, and tags some with the xattr
//     tag=blue;
//   - lowers osd_max_pgls on every OSD to 3 with ceph tell and reads it back,
//     so that one PGNLS reply carries at most three entries;
//   - lists namespace enum-a with rados ls under debug_ms=1 and
//     debug_objecter=20 and reads every PGNLS request from the CLI's log: the
//     cursor (pos) the Objecter sent, the PG and namespace of the osd_op, the
//     reply's result, entries and handle. It checks that PGs are visited in
//     hash order, each continued from the previous handle until a result of 1
//     with the handle at the next PG's start, and each PG's entries against
//     the osd map placement and rados --pgid ls;
//   - lists every namespace with rados ls --all;
//   - walks each PG's cursor range from rados_object_list_slice with
//     rados_object_list in chunks of two under a plain xattr filter
//     (PGNLS_FILTER), comparing successive cursors, and an unknown filter
//     type that the OSD refuses.
//
// Capabilities are read from the tools, not inferred from the release: the
// rados CLI's usage text must list --pgid and --all, and librados must
// export the cursor API, or the script fails before it writes anything. The
// osd_max_pgls value read before the change is restored. Both clients are
// shut down; nothing is retried.
//
//go:embed scripts/rados_enumeration.py
var radosEnumerationScript string

// radosEnumerationStep is one PGNLS request of a pool listing as the
// client's log reports it.
type radosEnumerationStep struct {
	PG      string   `json:"pg"`
	Pos     string   `json:"pos"`
	Op      string   `json:"op"`
	Result  int      `json:"result"`
	Entries []string `json:"entries"`
	Handle  string   `json:"handle"`
}

// radosEnumerationReceipt is the receipt radosEnumerationScript prints.
type radosEnumerationReceipt struct {
	Cap       int                            `json:"cap"`
	PGs       []string                       `json:"pgs"`
	PGEnds    map[string]string              `json:"pg_ends"`
	Placement map[string]map[string][]string `json:"placement"`
	Listing   []radosEnumerationStep         `json:"listing"`
	PerPGCLI  map[string][]string            `json:"per_pg_cli"`
	AllNS     []string                       `json:"all_namespaces"`
	Cursor    map[string]struct {
		Calls     [][]string `json:"calls"`
		CursorCmp []int      `json:"cursor_cmp"`
		FinishCmp int        `json:"finish_cmp"`
		IsEnd     int        `json:"is_end"`
		Wire      [][]any    `json:"wire"`
	} `json:"cursor"`
	Filter struct {
		Unknown struct {
			Result int `json:"result"`
		} `json:"unknown"`
	} `json:"filter"`
}

// problem checks the receipt independently of the script and names the
// first condition it breaks, or returns "".
func (r *radosEnumerationReceipt) problem() string {
	const ns = "enum-a/"
	sorted := func(names []string) []string { return slices.Sorted(slices.Values(names)) }
	if r.Cap != 3 || len(r.PGs) != 4 || len(r.Listing) == 0 || r.Listing[0].Pos != "MIN" {
		return "pool, cap or first cursor"
	}
	visited, objects := []string{}, 0
	for i, step := range r.Listing {
		if step.Op != "pgnls" || len(step.Entries) > r.Cap || (i > 0 && step.Pos != r.Listing[i-1].Handle) {
			return fmt.Sprintf("listing step %d", i)
		}
		if len(visited) == 0 || visited[len(visited)-1] != step.PG {
			visited = append(visited, step.PG)
		}
	}
	if !slices.Equal(visited, r.PGs) {
		return "PG order"
	}
	for _, pg := range r.PGs {
		var steps []radosEnumerationStep
		var listed []string
		for _, step := range r.Listing {
			if step.PG == pg {
				steps = append(steps, step)
				for _, entry := range step.Entries {
					listed = append(listed, strings.TrimPrefix(entry, ns))
				}
			}
		}
		placed := r.Placement[pg]["enum-a"]
		objects += len(placed) + len(r.Placement[pg]["enum-b"])
		last := steps[len(steps)-1]
		if len(placed) <= r.Cap || len(steps)*r.Cap < len(placed) || last.Result != 1 || last.Handle != r.PGEnds[pg] ||
			!slices.Equal(sorted(listed), sorted(placed)) || !slices.Equal(r.PerPGCLI[pg], sorted(placed)) {
			return "listing of " + pg
		}
		for _, step := range steps[:len(steps)-1] {
			if step.Result != 0 {
				return "continuation in " + pg
			}
		}
		walk := r.Cursor[pg]
		var filtered, blue []string
		for _, call := range walk.Calls {
			if len(call) > 2 {
				return "cursor chunk in " + pg
			}
			filtered = append(filtered, call...)
		}
		for _, name := range r.Placement[pg]["blue"] {
			blue = append(blue, ns+name)
		}
		if !slices.Equal(sorted(filtered), sorted(blue)) || walk.FinishCmp != 0 || (walk.IsEnd == 1) != (pg == r.PGs[len(r.PGs)-1]) ||
			len(walk.Wire) < len(walk.Calls) || slices.ContainsFunc(walk.CursorCmp, func(c int) bool { return c != -1 }) {
			return "cursor walk of " + pg
		}
		// Every filtered request but the PG's last continues (0); the last
		// ends the PG (1).
		for i, op := range walk.Wire {
			want := 0.0
			if i == len(walk.Wire)-1 {
				want = 1
			}
			if len(op) != 2 || op[0] != "pgnls-filter" || op[1] != want {
				return "filtered PGNLS of " + pg
			}
		}
	}
	if len(r.AllNS) != objects || r.Filter.Unknown.Result != -22 {
		return "all namespaces or unknown filter"
	}
	return ""
}

// radosEnumerationPhase runs radosEnumerationScript against pool and decodes
// its receipt into out.
func radosEnumerationPhase(t *testing.T, ctx context.Context, cluster *ceph.Container, client testcontainers.Container, out any, pool string) json.RawMessage {
	t.Helper()
	result, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
		Argv: []string{"python3", "-c", radosEnumerationScript, pool}, Timeout: 5 * time.Minute,
		MaxStdout: 1 << 20, MaxStderr: 1 << 20, Label: "rados enumeration",
	})
	if err != nil {
		t.Fatalf("enumeration phase: %v", err)
	}
	if !result.Complete() || result.ExitCode != 0 || json.Unmarshal(result.Stdout, out) != nil {
		t.Fatalf("enumeration phase: exit %d, complete %t\nstdout: %s\nstderr: %s", result.ExitCode, result.Complete(), result.Stdout, result.Stderr)
	}
	return result.Stdout
}
