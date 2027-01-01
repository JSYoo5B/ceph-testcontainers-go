package monstore

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"slices"
	"strings"
	"testing"
)

// count returns the number of published records.
func (s *State) count() int { return len(s.records) }

// volumeName returns the volume the MON mounts, or "" without a record.
func (s *State) volumeName(mon string) string {
	if r := s.records[mon]; r != nil {
		return r.name
	}
	return ""
}

func TestMonStoreStateBeginPublishesOneRecordPerMON(t *testing.T) {
	var s State
	if _, err := s.Begin(""); err == nil || s.count() != 0 {
		t.Fatalf("a record without a MON name was published: %v", err)
	}
	a, err := s.Begin("a")
	if err != nil || s.Store("a") != a || s.count() != 1 || s.volumeName("a") != a.name || a.Phase != Planned {
		t.Fatalf("begin: %v", err)
	}
	if _, err := s.Begin("a"); err == nil || s.Store("a") != a || s.count() != 1 {
		t.Fatalf("a second store was allocated for the same MON: %v", err)
	}
	b, err := s.Begin("b")
	if err != nil || b.name == a.name || b.owner == a.owner {
		t.Fatalf("two MONs share a volume or an owner token: %v", err)
	}
	if got := s.names(); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("names = %v", got)
	}
	if s.volumeName("c") != "" || s.Store("c") != nil {
		t.Fatal("an unpublished MON has a volume")
	}
	if err := s.DiscardFresh(t.Context(), "c"); err == nil {
		t.Fatal("a MON without a store was discarded")
	}
}

func TestMonStoreStateWiresTheDockerSeamAtBegin(t *testing.T) {
	s, r, d := newMonStoreFixture()
	if client, err := r.client(t.Context()); err != nil || client != volumeDocker(d) {
		t.Fatalf("begin did not wire the Docker seam: %v", err)
	}
	_ = s
}

func TestMonStoreStateDiscardFreshForgetsOnlyAfterSuccess(t *testing.T) {
	s, r, d := newMonStoreFixture()
	if err := r.Create(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := r.dispatch(t.Context()); err != nil {
		t.Fatal(err)
	}
	d.existing["ctr-1"] = true
	_ = r.recordContainer("ctr-1")
	if err := s.DiscardFresh(t.Context(), "a"); err == nil || s.Store("a") != r {
		t.Fatalf("a live fresh store was forgotten: %v", err)
	}
	delete(d.existing, "ctr-1")
	busy := errors.New("volume is in use")
	d.removeErr = busy
	if err := s.DiscardFresh(t.Context(), "a"); !errors.Is(err, busy) || s.Store("a") != r {
		t.Fatalf("a failed discard forgot the record: %v", err)
	}
	d.removeErr = nil
	if err := s.DiscardFresh(t.Context(), "a"); err != nil || s.Store("a") != nil {
		t.Fatalf("discard: %v", err)
	}
	// The retry of a failed first start publishes a new record and volume.
	again, err := s.Begin("a")
	if err != nil || again == r || again.name == r.name {
		t.Fatalf("the retry reused the discarded store: %v", err)
	}
}

func TestMonStoreStateReleaseStagesForgetOnlyAfterSuccessAndKeepTheOthers(t *testing.T) {
	d := &dockerFake{existing: map[string]bool{}}
	s := &State{monDocker: func(context.Context) (volumeDocker, error) { return d, nil }}
	// Two unrequested records settle without Docker; one record with a live
	// container does not.
	for _, mon := range []string{"c", "a", "b"} {
		if _, err := s.Begin(mon); err != nil {
			t.Fatal(err)
		}
	}
	live := s.Store("b")
	live.Attachment = &Attachment{generation: 1, ID: "ctr-b"}
	live.Phase = Bound
	d.existing["ctr-b"] = true
	live.createRequested = true
	live.createdAt = "synthetic-created-identity"
	d.stored.Name, d.stored.Driver, d.stored.CreatedAt = live.name, "local", "synthetic-created-identity"
	d.stored.Labels = map[string]string{ownerLabel: live.owner, monLabel: "b"}

	err := s.ReleaseStores(t.Context())
	if err == nil || s.count() != 1 || s.Store("b") != live || d.removals != 0 {
		t.Fatalf("stage 1: %v, left %v, removals %d", err, s.names(), d.removals)
	}
	// Stage 2 repeats only after a failure, and returns a clean previous as it is.
	if got := s.RetryStores(t.Context(), nil); got != nil || s.count() != 1 {
		t.Fatalf("retry ran for a stage that had not failed: %v", got)
	}
	stage1 := err
	if got := s.RetryStores(t.Context(), stage1); got == nil || s.count() != 1 {
		t.Fatalf("retry released a live store: %v", got)
	}
	delete(d.existing, "ctr-b")
	if got := s.RetryStores(t.Context(), stage1); got != nil || s.count() != 0 || d.removals != 1 || d.removeOptions.Force {
		t.Fatalf("retry: %v, left %v, removals %d", got, s.names(), d.removals)
	}
	// An empty state returns previous untouched and opens no client.
	opened := 0
	empty := &State{monDocker: func(context.Context) (volumeDocker, error) { opened++; return d, nil }}
	previous := errors.New("earlier failure")
	if got := empty.RetryStores(t.Context(), previous); got != previous || opened != 0 {
		t.Fatalf("retry of an empty state: %v", got)
	}
	if err := empty.ReleaseStores(t.Context()); err != nil || opened != 0 {
		t.Fatalf("release of an empty state: %v, clients %d", err, opened)
	}
}

func TestMonStoreStateReleaseOrderIsByMONName(t *testing.T) {
	d := &dockerFake{existing: map[string]bool{}}
	s := &State{monDocker: func(context.Context) (volumeDocker, error) { return d, nil }}
	for _, mon := range []string{"c", "a", "b"} {
		r, _ := s.Begin(mon)
		r.Attachment = &Attachment{ID: "ctr-" + mon}
		d.existing["ctr-"+mon] = true
	}
	d.users = nil
	err := s.ReleaseStores(t.Context())
	if err == nil {
		t.Fatal("live stores were released")
	}
	order := strings.Split(err.Error(), "\n")
	if len(order) != 3 || order[0][:5] != "MON a" || order[1][:5] != "MON b" || order[2][:5] != "MON c" {
		t.Fatalf("errors are not in MON name order: %q", order)
	}
}

// TestMonStoreStateSeamHasNoProductionWriter guards that nothing outside tests
// assigns the Docker seam.
func TestMonStoreStateSeamHasNoProductionWriter(t *testing.T) {
	var problems []string
	for file, parsed := range parseProductionFiles(t) {
		ast.Inspect(parsed, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.AssignStmt:
				for _, lhs := range x.Lhs {
					if sel, ok := lhs.(*ast.SelectorExpr); ok && sel.Sel.Name == "monDocker" {
						problems = append(problems, file+": assigns the seam monDocker")
					}
				}
			case *ast.KeyValueExpr:
				if id, ok := x.Key.(*ast.Ident); ok && id.Name == "monDocker" {
					problems = append(problems, file+": sets the seam monDocker")
				}
			}
			return true
		})
	}
	if len(problems) != 0 {
		t.Fatalf("a production path writes a test seam: %v", problems)
	}
}

// TestMonStoreVolumeFieldsAreAssignedOnlyByTheirTransitions guards the state
// machine of the MON store: each field of the record is assigned only by the
// methods listed, and the Docker calls sit in the one method that may make
// them, so no path other than create makes a volume and none other than
// release removes one. Package ceph can assign the exported fields too, so its
// files are read for them; its own fields of the same names are listed.
func TestMonStoreVolumeFieldsAreAssignedOnlyByTheirTransitions(t *testing.T) {
	allowed := map[string][]string{
		"Phase":           {"Create", "dispatch", "withdraw", "ready", "release"},
		"createRequested": {"Create"},
		"generation":      {"dispatch", "withdraw"},
		"offlineHeld":     {"AcquireOffline", "ReleaseOffline"},
		"Attachment":      {"dispatch", "withdraw", "confirmGone"},
		"RemoveRequested": {"StopGeneration"},
		"createdAt":       {"Create"},
		"Endpoint":        {"observeAddress"},
		"hold":            {"holdAddress", "releaseAddressHold"},
	}
	docker := map[string][]string{
		"VolumeCreate":     {"Create"},
		"VolumeRemove":     {"release"},
		"ContainerInspect": {"confirmGone"},
		"ContainerList":    {"confirmGone", "OfflineVolume"},
	}
	var problems []string
	files := parseProductionFiles(t)
	assigned := recordAssignments(files, allowed)
	called := map[string]map[string]bool{}
	for _, parsed := range files {
		inspectFunctions(parsed, func(where string, n ast.Node) {
			if call, ok := n.(*ast.CallExpr); ok {
				if sel, ok := call.Fun.(*ast.SelectorExpr); ok && docker[sel.Sel.Name] != nil {
					record(called, sel.Sel.Name, where)
				}
			}
		})
	}
	check := func(what string, found map[string]map[string]bool, table map[string][]string) {
		for key, methods := range table {
			for where := range found[key] {
				ok := false
				for _, m := range methods {
					ok = ok || where == "Volume."+m
				}
				if !ok {
					problems = append(problems, where+" "+what+" "+key)
				}
			}
			if len(found[key]) == 0 {
				problems = append(problems, "no use of "+key+" found: the guard is vacuous")
			}
		}
	}
	check("assigns", assigned, allowed)
	check("calls", called, docker)
	problems = append(problems, foreignAssignments(parseProductionFilesIn(t, "../.."), allowed)...)
	if len(problems) != 0 {
		t.Fatalf("the MON store state machine is bypassed: %v", problems)
	}
}

// recordAssignments returns the assignments in files, which are this package's,
// to a field of fields. StartGeneration also fills the Endpoint of its launch,
// which is another type.
func recordAssignments(files map[string]*ast.File, fields map[string][]string) map[string]map[string]bool {
	return fieldAssignments(files, func(where string, field *ast.SelectorExpr) bool {
		owner, ok := field.X.(*ast.Ident)
		launch := where == "Volume.StartGeneration" && ok && owner.Name == "launch" && field.Sel.Name == "Endpoint"
		return fields[field.Sel.Name] != nil && !launch
	})
}

func TestMonStoreFieldGuardExemptsOnlyTheEndpointOfTheLaunch(t *testing.T) {
	parsed, err := parser.ParseFile(token.NewFileSet(), "synthetic.go", `package monstore
func (s *Volume) StartGeneration() { launch.Endpoint = nil; launch.Phase = Bound }
func bypass(launch *Volume) { launch.Phase = Bound; launch.Endpoint = nil }
`, 0)
	if err != nil {
		t.Fatal(err)
	}
	found := recordAssignments(map[string]*ast.File{"synthetic.go": parsed}, map[string][]string{"Phase": {}, "Endpoint": {}})
	if len(found["Phase"]) != 2 || len(found["Endpoint"]) != 1 || !found["Endpoint"][".bypass"] {
		t.Fatalf("assignments %v", found)
	}
}

// cephOwnFields are the assignments in package ceph to a field of another type
// that has the name of an exported record field.
var cephOwnFields = map[string][]string{
	"Phase": {".collectStartupFailure"}, // StartupFailure.Phase
}

// foreignAssignments reports the assignments in files, which are package
// ceph's, to an exported field of fields.
func foreignAssignments(files map[string]*ast.File, fields map[string][]string) (problems []string) {
	found := fieldAssignments(files, func(_ string, field *ast.SelectorExpr) bool {
		return field.Sel.IsExported() && fields[field.Sel.Name] != nil
	})
	for field, functions := range found {
		for where := range functions {
			if !slices.Contains(cephOwnFields[field], where) {
				problems = append(problems, "package ceph: "+where+" assigns "+field)
			}
		}
	}
	return problems
}

func TestMonStoreFieldGuardDetectsAnAssignmentInPackageCeph(t *testing.T) {
	parsed, err := parser.ParseFile(token.NewFileSet(), "synthetic.go", `package ceph
func (c *Container) bypass(store *monstore.Volume) {
	store.Phase = monstore.Bound
	store.Attachment, store.Endpoint = nil, nil
	c.phase = 1
}
`, 0)
	if err != nil {
		t.Fatal(err)
	}
	problems := foreignAssignments(map[string]*ast.File{"synthetic.go": parsed}, map[string][]string{"Phase": {}, "Attachment": {}, "Endpoint": {}})
	slices.Sort(problems)
	want := []string{"package ceph: Container.bypass assigns Attachment", "package ceph: Container.bypass assigns Endpoint", "package ceph: Container.bypass assigns Phase"}
	if !slices.Equal(problems, want) {
		t.Fatalf("problems %q, want %q", problems, want)
	}
}

// fieldAssignments returns the functions of files that assign a selected
// field, as "Receiver.function", by field name.
func fieldAssignments(files map[string]*ast.File, selected func(where string, field *ast.SelectorExpr) bool) map[string]map[string]bool {
	found := map[string]map[string]bool{}
	for _, parsed := range files {
		inspectFunctions(parsed, func(where string, n ast.Node) {
			var targets []ast.Expr
			switch x := n.(type) {
			case *ast.AssignStmt:
				targets = x.Lhs
			case *ast.IncDecStmt:
				targets = []ast.Expr{x.X}
			}
			for _, target := range targets {
				if sel, ok := target.(*ast.SelectorExpr); ok && selected(where, sel) {
					record(found, sel.Sel.Name, where)
				}
			}
		})
	}
	return found
}

// inspectFunctions passes every node of each function of parsed to visit.
func inspectFunctions(parsed *ast.File, visit func(where string, n ast.Node)) {
	for _, decl := range parsed.Decls {
		if fn, ok := decl.(*ast.FuncDecl); ok && fn.Body != nil {
			where := receiverTypeName(fn) + "." + fn.Name.Name
			ast.Inspect(fn.Body, func(n ast.Node) bool { visit(where, n); return true })
		}
	}
}

func record(found map[string]map[string]bool, name, where string) {
	if found[name] == nil {
		found[name] = map[string]bool{}
	}
	found[name][where] = true
}

// Retire releases the record of a removed MON and forgets it only when the
// release succeeded, so a failed removal can be retried.
func TestMonStoreStateRetireForgetsOnlyAfterSuccess(t *testing.T) {
	s, r, d := newMonStoreFixtureFor("b")
	if err := r.Create(t.Context()); err != nil {
		t.Fatal(err)
	}
	busy := errors.New("volume is in use")
	d.removeErr = busy
	if err := s.Retire(t.Context(), "b"); !errors.Is(err, busy) || s.Store("b") != r {
		t.Fatalf("a failed release dropped the record: %v", err)
	}
	d.removeErr = nil
	if err := s.Retire(t.Context(), "b"); err != nil || s.Store("b") != nil || d.removals != 2 {
		t.Fatalf("retire: %v, removals %d", err, d.removals)
	}
	if err := s.Retire(t.Context(), "b"); err != nil {
		t.Fatalf("retiring a forgotten MON: %v", err)
	}
}
