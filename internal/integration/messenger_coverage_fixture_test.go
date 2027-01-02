package integration_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/tools/testreach"
)

// The Messenger coverage manifest maps each environment requirement of the
// ceph-msgr-go SPEC to the native recipes in this package that prove it, and
// to the Ceph declarations (OSD operations, message types, feature bits) it
// concerns. The validator below runs without Docker: it checks the manifest
// against the test sources and the extracted reference inventory, so a
// renamed or removed test or subtest, a receipt marker that the cited test
// no longer emits or an unknown symbol fails here instead of leaving a stale
// claim. It does not run the recipes; whether they passed is the business of
// the native CI runs.
const (
	coverageManifestPath  = "testdata/messenger_coverage.json"
	coverageReferencePath = "testdata/messenger_reference.json"
	coverageGuidePath     = "../../docs/guides/messenger-client-fixtures.md"
)

type coverageManifest struct {
	Spec       coverageSpec  `json:"spec"`
	CephCommit string        `json:"ceph_commit"`
	Rows       []coverageRow `json:"rows"`
}

type coverageSpec struct {
	Repository string `json:"repository"`
	Commit     string `json:"commit"`
}

// coverageRow is one requirement. Status is the availability of a native
// recipe on this branch: covered when its cases assert every condition the
// requirement names, partial when they assert some (gap says which are
// missing), uncovered when no recipe asserts it. Evidence is the strongest
// kind the cases give: native-state when daemons or native clients reported
// the condition itself, outcome when only a result was checked.
type coverageRow struct {
	ID          string         `json:"id"`
	Area        string         `json:"area"`
	Requirement string         `json:"requirement"`
	Symbols     []string       `json:"symbols"`
	Status      string         `json:"status"`
	Evidence    string         `json:"evidence"`
	Cases       []coverageCase `json:"cases"`
	Gap         string         `json:"gap"`
	Owner       string         `json:"owner"`
}

// coverageCase names one test (TestName or TestName/subtest) and the
// assertion it makes for the row, with the log marker of its receipt when it
// prints one.
type coverageCase struct {
	Test    string `json:"test"`
	Receipt string `json:"receipt"`
	Asserts string `json:"asserts"`
}

type coverageReference struct {
	CephCommit string           `json:"ceph_commit"`
	Counts     map[string]int   `json:"counts"`
	Entries    []referenceEntry `json:"entries"`
}

type referenceEntry struct {
	Kind   string `json:"kind"`
	Symbol string `json:"symbol"`
}

var (
	coverageAreas    = []string{"messenger", "client-mon-mgr", "client-osd", "client-mds", "rbd", "targeted-command", "daemon-path", "service-path"}
	coverageEvidence = []string{"native-state", "outcome", "none"}
	coverageIDs      = regexp.MustCompile(`^[a-z0-9]+(?:[-./][a-z0-9]+)*$`)
	coverageOwners   = regexp.MustCompile(`^(?:#[1-9][0-9]*|JSYoo5B/ceph-testcontainers-images#[1-9][0-9]*)$`)
	coverageMarkers  = regexp.MustCompile(`^[A-Z][A-Z0-9_]*[A-Z0-9]$`)
	coverageTestName = regexp.MustCompile(`^Test[A-Z][A-Za-z0-9]*(?:/[^/\s]+)*$`)
	hexCommit        = regexp.MustCompile(`^[0-9a-f]{40}$`)
)

// readCoverageJSON decodes path into value. The manifest is strict, so a
// misspelt field fails; the generated reference carries more fields per
// entry than the validator reads.
func readCoverageJSON(t *testing.T, path string, value any, strict bool) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	if strict {
		decoder.DisallowUnknownFields()
	}
	if err := decoder.Decode(value); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
}

// hasMarker reports whether some reachable string literal contains marker
// as a whole word, such as "HELD_REPLICATION_RECEIPT %s".
func hasMarker(literals map[string]bool, marker string) bool {
	word := func(b byte) bool { return b == '_' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' }
	for literal := range literals {
		for offset := 0; ; {
			index := strings.Index(literal[offset:], marker)
			if index < 0 {
				break
			}
			start, end := offset+index, offset+index+len(marker)
			if (start == 0 || !word(literal[start-1])) && (end == len(literal) || !word(literal[end])) {
				return true
			}
			offset = start + 1
		}
	}
	return false
}

// validateCoverage returns one problem per violated rule.
func validateCoverage(manifest coverageManifest, reference coverageReference, sources map[string]*testreach.Test) []string {
	var problems []string
	add := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }
	if manifest.Spec.Repository == "" || !hexCommit.MatchString(manifest.Spec.Commit) {
		add("spec must name the repository and a full commit: %+v", manifest.Spec)
	}
	if !hexCommit.MatchString(manifest.CephCommit) || manifest.CephCommit != reference.CephCommit {
		add("ceph_commit %q is not the reference inventory's %q", manifest.CephCommit, reference.CephCommit)
	}
	symbols := map[string]bool{}
	for _, entry := range reference.Entries {
		symbols[entry.Symbol] = true
	}
	ids := map[string]bool{}
	for _, row := range manifest.Rows {
		where := "row " + strconv.Quote(row.ID)
		if !coverageIDs.MatchString(row.ID) {
			add("%s: malformed id", where)
		}
		if ids[row.ID] {
			add("%s: duplicate id", where)
		}
		ids[row.ID] = true
		if !slices.Contains(coverageAreas, row.Area) {
			add("%s: unknown area %q", where, row.Area)
		}
		if strings.TrimSpace(row.Requirement) == "" {
			add("%s: no requirement", where)
		}
		seen := map[string]bool{}
		for _, symbol := range row.Symbols {
			if !symbols[symbol] {
				add("%s: symbol %s is not in the reference inventory of %s", where, symbol, reference.CephCommit)
			}
			if seen[symbol] {
				add("%s: symbol %s listed twice", where, symbol)
			}
			seen[symbol] = true
		}
		switch row.Status {
		case "covered":
			if len(row.Cases) == 0 {
				add("%s: covered without a case", where)
			}
			if row.Evidence == "none" {
				add("%s: covered with evidence none", where)
			}
		case "partial":
			if len(row.Cases) == 0 {
				add("%s: partial without a case", where)
			}
			if row.Evidence == "none" {
				add("%s: partial with evidence none", where)
			}
		case "uncovered":
			if len(row.Cases) != 0 {
				add("%s: uncovered but lists cases; use partial", where)
			}
			if row.Evidence != "none" {
				add("%s: uncovered with evidence %q", where, row.Evidence)
			}
		default:
			add("%s: unknown status %q", where, row.Status)
		}
		if !slices.Contains(coverageEvidence, row.Evidence) {
			add("%s: unknown evidence %q", where, row.Evidence)
		}
		if row.Status != "covered" && strings.TrimSpace(row.Gap) == "" {
			add("%s: %s without a gap", where, row.Status)
		}
		// An owner is optional: a row without one is better than a row
		// that names an issue which does not track it.
		if row.Owner != "" && !coverageOwners.MatchString(row.Owner) {
			add("%s: malformed owner %q", where, row.Owner)
		}
		for _, c := range row.Cases {
			if !coverageTestName.MatchString(c.Test) {
				add("%s: malformed test %q", where, c.Test)
				continue
			}
			if strings.TrimSpace(c.Asserts) == "" {
				add("%s: case %s does not say what it asserts", where, c.Test)
			}
			if c.Receipt != "" && !coverageMarkers.MatchString(c.Receipt) {
				add("%s: malformed receipt marker %q", where, c.Receipt)
			}
			parent, path, _ := strings.Cut(c.Test, "/")
			test := sources[parent]
			if test == nil {
				add("%s: test %s does not exist", where, parent)
				continue
			}
			if path != "" && !test.Subtests[path] {
				add("%s: subtest %q is not one that %s runs as far as its sources can be followed; cite %s", where, path, parent, parent)
			}
			// A suite case's receipt must come from that method, not from a
			// sibling of the same suite.
			reach, owner := test.Literals, parent
			if path != "" {
				method := path[strings.LastIndex(path, "/")+1:]
				if literals, ok := test.SuiteCases[method]; ok {
					reach, owner = literals, parent+"/"+path
				}
			}
			if c.Receipt != "" && coverageMarkers.MatchString(c.Receipt) && !hasMarker(reach, c.Receipt) {
				add("%s: receipt marker %s is not emitted by code that %s reaches", where, c.Receipt, owner)
			}
		}
	}
	return problems
}

// guideDaemonPathTests returns the tests that the guide's daemon-to-daemon
// path table names as proof.
func guideDaemonPathTests(guide string) ([]string, error) {
	start := strings.Index(guide, "\n## Daemon-to-daemon paths\n")
	if start < 0 {
		return nil, fmt.Errorf("the guide has no daemon-to-daemon path section")
	}
	section := guide[start+1:]
	if end := strings.Index(section[3:], "\n## "); end >= 0 {
		section = section[:end+3]
	}
	names := map[string]bool{}
	rows := 0
	for _, line := range strings.Split(section, "\n") {
		if !strings.HasPrefix(line, "| ") || strings.HasPrefix(line, "| Path ") || strings.HasPrefix(line, "| ---") {
			continue
		}
		cells := strings.Split(strings.TrimSuffix(line, "|"), "|")
		rows++
		for _, name := range regexp.MustCompile("`(Test[A-Za-z0-9]+)").FindAllStringSubmatch(cells[len(cells)-1], -1) {
			names[name[1]] = true
		}
	}
	if rows == 0 || len(names) == 0 {
		return nil, fmt.Errorf("the daemon-to-daemon path table names no tests")
	}
	return slices.Sorted(maps.Keys(names)), nil
}

func TestMessengerCoverageManifest(t *testing.T) {
	var manifest coverageManifest
	var reference coverageReference
	readCoverageJSON(t, coverageManifestPath, &manifest, true)
	readCoverageJSON(t, coverageReferencePath, &reference, false)
	// The test packages beside this one and the harness they share, too: the
	// manifest cites tests of any of them.
	sources, err := testreach.ParseDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, problem := range validateCoverage(manifest, reference, sources) {
		t.Error(problem)
	}

	// Every test the guide's daemon-path table cites is mapped, so the
	// guide and the manifest cannot drift apart silently.
	guide, err := os.ReadFile(coverageGuidePath)
	if err != nil {
		t.Fatal(err)
	}
	cited, err := guideDaemonPathTests(string(guide))
	if err != nil {
		t.Fatal(err)
	}
	mapped := map[string]bool{}
	for _, row := range manifest.Rows {
		if row.Area != "daemon-path" && row.Area != "service-path" {
			continue
		}
		for _, c := range row.Cases {
			mapped[strings.SplitN(c.Test, "/", 2)[0]] = true
		}
	}
	for _, name := range cited {
		if !mapped[name] {
			t.Errorf("the guide's daemon-to-daemon paths cite %s, which no daemon-path or service-path row maps", name)
		}
	}

	// Report what is not covered, so a reader of the test log sees the gaps
	// rather than a percentage.
	byStatus := map[string][]string{}
	used := map[string]bool{}
	for _, row := range manifest.Rows {
		byStatus[row.Status] = append(byStatus[row.Status], row.ID+" ("+row.Owner+")")
		for _, symbol := range row.Symbols {
			used[symbol] = true
		}
	}
	t.Logf("MESSENGER_COVERAGE rows=%d covered=%d partial=%d uncovered=%d", len(manifest.Rows),
		len(byStatus["covered"]), len(byStatus["partial"]), len(byStatus["uncovered"]))
	for _, status := range []string{"partial", "uncovered"} {
		for _, row := range byStatus[status] {
			t.Logf("MESSENGER_COVERAGE %s %s", status, row)
		}
	}
	unmapped := map[string][]string{}
	for _, entry := range reference.Entries {
		if !used[entry.Symbol] {
			unmapped[entry.Kind] = append(unmapped[entry.Kind], entry.Symbol)
		}
	}
	for _, kind := range slices.Sorted(maps.Keys(reference.Counts)) {
		t.Logf("MESSENGER_COVERAGE unmapped %s %d of %d: %s", kind, len(unmapped[kind]), reference.Counts[kind],
			strings.Join(unmapped[kind], " "))
	}
}

// TestMessengerCoverageValidator proves that each rule rejects what it is
// for, on a manifest that is valid apart from the one change.
func TestMessengerCoverageValidator(t *testing.T) {
	const commit = "7f793731f1b39eb4f465e960113d2363c311b964"
	reference := coverageReference{CephCommit: commit, Entries: []referenceEntry{
		{Kind: "osd_op", Symbol: "CEPH_OSD_OP_WRITE"}, {Kind: "message", Symbol: "CEPH_MSG_OSD_OP"},
	}}
	set := func(names ...string) map[string]bool {
		result := map[string]bool{}
		for _, name := range names {
			result[name] = true
		}
		return result
	}
	sources := map[string]*testreach.Test{
		"TestWrites":     {Subtests: set("bridge", "host", "nested", "nested/crc", "nested/v1", "nested/v2"), Literals: set("WRITE_RECEIPT host=%t")},
		"TestNoSubtests": {},
		"TestOther":      {Subtests: set("foreign"), Literals: set("OTHER_RECEIPT")},
		"TestComputed":   {Literals: set("n%d", "inner")},
		"TestPools": {
			Subtests:   set("bridge", "bridge/TestCreate", "bridge/TestRemove", "host", "host/TestCreate", "host/TestRemove"),
			Literals:   set("CREATE_RECEIPT", "REMOVE_RECEIPT"),
			SuiteCases: map[string]map[string]bool{"TestCreate": set("CREATE_RECEIPT"), "TestRemove": set("REMOVE_RECEIPT")},
		},
	}
	valid := func() coverageManifest {
		return coverageManifest{
			Spec:       coverageSpec{Repository: "JSYoo5B/ceph-msgr-go", Commit: strings.Repeat("a", 40)},
			CephCommit: commit,
			Rows: []coverageRow{
				{ID: "client-osd/write", Area: "client-osd", Requirement: "write", Symbols: []string{"CEPH_OSD_OP_WRITE"},
					Status: "covered", Evidence: "outcome",
					Cases: []coverageCase{{Test: "TestWrites/bridge", Receipt: "WRITE_RECEIPT", Asserts: "readback"}}},
				{ID: "client-osd/backoff", Area: "client-osd", Requirement: "backoff", Status: "uncovered",
					Evidence: "none", Gap: "no recipe", Owner: "#50"},
			},
		}
	}
	if problems := validateCoverage(valid(), reference, sources); len(problems) != 0 {
		t.Fatalf("valid manifest: %v", problems)
	}
	unowned := valid()
	unowned.Rows[1].Owner = ""
	if problems := validateCoverage(unowned, reference, sources); len(problems) != 0 {
		t.Fatalf("an uncovered row without an owner: %v", problems)
	}
	for _, c := range []coverageCase{
		{Test: "TestWrites", Receipt: "WRITE_RECEIPT"}, {Test: "TestWrites/host", Receipt: "WRITE_RECEIPT"},
		{Test: "TestWrites/nested/v2"}, {Test: "TestWrites/nested/crc"}, {Test: "TestNoSubtests"},
		{Test: "TestOther/foreign", Receipt: "OTHER_RECEIPT"}, {Test: "TestComputed"},
		{Test: "TestPools/host/TestCreate", Receipt: "CREATE_RECEIPT"}, {Test: "TestPools/bridge/TestRemove", Receipt: "REMOVE_RECEIPT"},
		{Test: "TestPools", Receipt: "CREATE_RECEIPT"},
	} {
		manifest := valid()
		c.Asserts = "readback"
		manifest.Rows[0].Cases = []coverageCase{c}
		if problems := validateCoverage(manifest, reference, sources); len(problems) != 0 {
			t.Errorf("citing %+v: %v", c, problems)
		}
	}
	for name, test := range map[string]struct {
		change func(*coverageManifest)
		want   string
	}{
		"missing test":          {func(m *coverageManifest) { m.Rows[0].Cases[0].Test = "TestGone" }, "test TestGone does not exist"},
		"missing subtest":       {func(m *coverageManifest) { m.Rows[0].Cases[0].Test = "TestWrites/nested/v3" }, `subtest "nested/v3"`},
		"subtest of other test": {func(m *coverageManifest) { m.Rows[0].Cases[0].Test = "TestNoSubtests/foreign" }, `subtest "foreign"`},
		"sibling's subtest":     {func(m *coverageManifest) { m.Rows[0].Cases[0].Test = "TestWrites/foreign" }, `subtest "foreign"`},
		"unfollowed name":       {func(m *coverageManifest) { m.Rows[0].Cases[0].Test = "TestComputed/n1/inner" }, `subtest "n1/inner"`},
		"other test's receipt": {func(m *coverageManifest) { m.Rows[0].Cases[0].Test = "TestOther/foreign" },
			"receipt marker WRITE_RECEIPT is not emitted by code that TestOther reaches"},
		"receipt of no test": {func(m *coverageManifest) {
			m.Rows[0].Cases[0].Test, m.Rows[0].Cases[0].Receipt = "TestNoSubtests", "OTHER_RECEIPT"
		},
			"receipt marker OTHER_RECEIPT is not emitted by code that TestNoSubtests reaches"},
		"missing receipt":        {func(m *coverageManifest) { m.Rows[0].Cases[0].Receipt = "READ_RECEIPT" }, "receipt marker READ_RECEIPT"},
		"missing suite method":   {func(m *coverageManifest) { m.Rows[0].Cases[0].Test = "TestPools/host/TestGone" }, `subtest "host/TestGone"`},
		"method of no suite run": {func(m *coverageManifest) { m.Rows[0].Cases[0].Test = "TestPools/host/TestUnrun" }, `subtest "host/TestUnrun"`},
		"suite sibling's receipt": {func(m *coverageManifest) {
			m.Rows[0].Cases[0].Test, m.Rows[0].Cases[0].Receipt = "TestPools/host/TestRemove", "CREATE_RECEIPT"
		}, "receipt marker CREATE_RECEIPT is not emitted by code that TestPools/host/TestRemove reaches"},
		"receipt prefix only":   {func(m *coverageManifest) { m.Rows[0].Cases[0].Receipt = "WRITE_RECEI" }, "receipt marker WRITE_RECEI"},
		"unknown symbol":        {func(m *coverageManifest) { m.Rows[0].Symbols = []string{"CEPH_OSD_OP_WRITE2"} }, "not in the reference"},
		"covered without case":  {func(m *coverageManifest) { m.Rows[0].Cases = nil }, "covered without a case"},
		"uncovered with case":   {func(m *coverageManifest) { m.Rows[1].Cases = m.Rows[0].Cases }, "uncovered but lists cases"},
		"malformed owner":       {func(m *coverageManifest) { m.Rows[1].Owner = "50" }, `malformed owner "50"`},
		"partial no gap":        {func(m *coverageManifest) { m.Rows[0].Status, m.Rows[0].Gap, m.Rows[0].Owner = "partial", "", "#50" }, "partial without a gap"},
		"duplicate id":          {func(m *coverageManifest) { m.Rows[1].ID = m.Rows[0].ID }, "duplicate id"},
		"other ceph commit":     {func(m *coverageManifest) { m.CephCommit = strings.Repeat("b", 40) }, "is not the reference"},
		"unknown status":        {func(m *coverageManifest) { m.Rows[0].Status = "done" }, `unknown status "done"`},
		"evidence on uncovered": {func(m *coverageManifest) { m.Rows[1].Evidence = "outcome" }, "uncovered with evidence"},
		"case without asserts":  {func(m *coverageManifest) { m.Rows[0].Cases[0].Asserts = "" }, "does not say what it asserts"},
	} {
		manifest := valid()
		test.change(&manifest)
		problems := validateCoverage(manifest, reference, sources)
		if !slices.ContainsFunc(problems, func(p string) bool { return strings.Contains(p, test.want) }) {
			t.Errorf("%s: problems %q, want one containing %q", name, problems, test.want)
		}
	}

	guide := "# G\n\n## Daemon-to-daemon paths\n\n| Path | What | Evidence | Proven by |\n| --- | --- | --- | --- |\n" +
		"| A | x | y | `TestOne/a` and `/b`, `TestTwo` (bridge) |\n\n## Next\n\n| Path | `TestThree` |\n"
	if cited, err := guideDaemonPathTests(guide); err != nil || !slices.Equal(cited, []string{"TestOne", "TestTwo"}) {
		t.Fatalf("guide tests %v, %v", cited, err)
	}
	if _, err := guideDaemonPathTests("# G\n"); err == nil {
		t.Fatal("a guide without the section was accepted")
	}
}
