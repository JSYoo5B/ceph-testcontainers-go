package ceph

import (
	"go/ast"
	"maps"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

func TestNativeStateAdmitChecksClosedThenFenceThenClaim(t *testing.T) {
	claims := 0
	refuse := func() bool { claims++; return false }
	grant := func() bool { claims++; return true }
	inv := &nativeInvocation{targetID: "t"}

	var n nativeState
	if got := n.admit(inv, nil); got != nativeAdmitted || n.registered() != 1 {
		t.Fatalf("plain admit = %v, registered %d", got, n.registered())
	}
	n.forget(inv)
	if n.registered() != 0 {
		t.Fatal("forget kept the registration")
	}
	if got := n.admit(inv, refuse); got != nativeRefusedClaim || n.registered() != 0 || claims != 1 {
		t.Fatalf("claim refusal = %v, registered %d, claims %d", got, n.registered(), claims)
	}
	if got := n.admit(inv, grant); got != nativeAdmitted || n.registered() != 1 || claims != 2 {
		t.Fatalf("claim grant = %v, registered %d, claims %d", got, n.registered(), claims)
	}
	n.forget(inv)

	n.fence("t")
	if got := n.admit(inv, grant); got != nativeRefusedFenced || claims != 2 || n.registered() != 0 {
		t.Fatalf("fenced = %v, claims %d: the claim ran before the fence check", got, claims)
	}
	if got := n.admit(&nativeInvocation{targetID: "other"}, nil); got != nativeAdmitted {
		t.Fatalf("a fence for one instance refused another: %v", got)
	}

	n.close()
	if got := n.admit(inv, grant); got != nativeRefusedClosed || claims != 2 {
		t.Fatalf("closed = %v, claims %d: closed must win over the fence and claim", got, claims)
	}
	if !n.isClosed() {
		t.Fatal("close did not close admission")
	}
}

func TestNativeStateFinishKeepsUnconfirmedInvocations(t *testing.T) {
	var n nativeState
	kept, dropped, emptyMarker := &nativeInvocation{}, &nativeInvocation{}, &nativeInvocation{}
	for _, inv := range []*nativeInvocation{kept, dropped, emptyMarker} {
		if n.admit(inv, nil) != nativeAdmitted {
			t.Fatal("admit refused")
		}
	}
	n.finish(kept, "marker", true)
	n.finish(dropped, "", false)
	// An unconfirmed end without a marker stays registered, as before the move.
	n.finish(emptyMarker, "", true)
	if kept.marker != "marker" || dropped.marker != "" || n.registered() != 2 {
		t.Fatalf("kept %q dropped %q registered %d", kept.marker, dropped.marker, n.registered())
	}
	if pending, _ := n.close(); !slices.Contains(pending, kept) || !slices.Contains(pending, emptyMarker) || slices.Contains(pending, dropped) {
		t.Fatalf("pending after finish: %v", pending)
	}
}

func TestNativeStateCloseAndFenceReturnWhatToCancel(t *testing.T) {
	var n nativeState
	a, b := &nativeInvocation{targetID: "a"}, &nativeInvocation{targetID: "b"}
	n.admit(a, nil)
	n.admit(b, nil)

	pending := n.fence("a")
	if len(pending) != 1 || pending[0] != a || n.isClosed() {
		t.Fatalf("fence returned %v, closed %t: it must name only its target and leave admission open", pending, n.isClosed())
	}
	if !n.beginClientStartup(func() {}) {
		t.Fatal("an open state refused a client startup")
	}
	all, cancel := n.close()
	if len(all) != 2 || cancel == nil {
		t.Fatalf("close returned %d invocations, cancel %t", len(all), cancel != nil)
	}
	if n.beginClientStartup(func() {}) {
		t.Fatal("a closed state accepted a client startup")
	}
	n.endClientStartup()
	if _, cancel := n.close(); cancel != nil {
		t.Fatal("endClientStartup left the cancel function")
	}
}

// The state is shared by RunNativeCommand, the debug-level window, the client
// startup and Terminate. This runs them against each other under -race.
func TestNativeStateConcurrentUseIsRaceFree(t *testing.T) {
	var n nativeState
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			inv := &nativeInvocation{targetID: string(rune('a' + i%2))}
			if n.admit(inv, nil) == nativeAdmitted {
				n.finish(inv, "m", i%3 == 0)
			}
			n.fence("a")
			n.registered()
			n.isClosed()
			if n.beginClientStartup(func() {}) {
				n.endClientStartup()
			}
		}()
	}
	n.close()
	wg.Wait()
}

// nativeStateMethods are the Container-visible entry points of nativeState.
var nativeStateMethods = map[string]bool{
	"admit": true, "finish": true, "forget": true, "registered": true, "isClosed": true,
	"close": true, "fence": true, "beginClientStartup": true, "endClientStartup": true,
}

// receiverTypeName returns the type name of a method receiver, or "".
func receiverTypeName(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) != 1 {
		return ""
	}
	typ := fn.Recv.List[0].Type
	if star, ok := typ.(*ast.StarExpr); ok {
		typ = star.X
	}
	if id, ok := typ.(*ast.Ident); ok {
		return id.Name
	}
	return ""
}

// TestNativeStateFieldsAreOnlyTouchedByItsMethods guards the ownership written
// on nativeState: outside this type, its one instance (Container.native.calls,
// reached as n.calls inside nativeCommands) is used only as the receiver of
// one of its methods, so no code reads or writes a field, or takes
// the lock, without the method that does.
func TestNativeStateFieldsAreOnlyTouchedByItsMethods(t *testing.T) {
	methods := map[string][]string{}
	for name := range nativeStateMethods {
		methods[name] = nil
	}
	fieldAudit{label: "the native calls state", own: func(fn *ast.FuncDecl) bool { return receiverTypeName(fn) == "nativeState" }, methods: methods,
		use: func(sel *ast.SelectorExpr) bool { return sel.Sel.Name == "calls" && isNativeCallsOwner(sel.X) }}.check(t)
}

// isNativeCallsOwner reports whether x is the nativeCommands value whose calls
// field is the nativeState: c.native on the cluster, or the receiver n of a
// nativeCommands method.
func isNativeCallsOwner(x ast.Expr) bool {
	if sel, ok := x.(*ast.SelectorExpr); ok && sel.Sel.Name == "native" {
		return true
	}
	id, ok := x.(*ast.Ident)
	return ok && id.Name == "n"
}

// TestNativeStateMethodsHoldOnlyTheLeafLock guards the lock-order contract:
// every method that touches a field takes the state's own mu, and no method
// calls anything but the lock, the claim hook and builtins or the two
// collection helpers while it runs, so the lock stays a leaf below
// Container.mu and the feature-client mu and never nests another lock.
func TestNativeStateMethodsHoldOnlyTheLeafLock(t *testing.T) {
	var methods int
	var problems []string
	for _, parsed := range productionSource(t).files {
		for _, decl := range parsed.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil || receiverTypeName(fn) != "nativeState" {
				continue
			}
			methods++
			locks := 0
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				switch fun := call.Fun.(type) {
				case *ast.Ident: // builtins and the claim hook
					if !slices.Contains([]string{"make", "delete", "len", "claim", "append"}, fun.Name) {
						problems = append(problems, fn.Name.Name+" calls "+fun.Name)
					}
				case *ast.SelectorExpr:
					name := fun.Sel.Name
					switch name {
					case "Lock", "Unlock":
						// Only the state's own mutex: n.mu.
						inner, ok := fun.X.(*ast.SelectorExpr)
						if !ok || inner.Sel.Name != "mu" {
							problems = append(problems, fn.Name.Name+" locks something other than n.mu")
						}
						if name == "Lock" {
							locks++
						}
					case "Collect", "Keys":
					default:
						problems = append(problems, fn.Name.Name+" calls "+name)
					}
				default:
					problems = append(problems, fn.Name.Name+" has an indirect call")
				}
				return true
			})
			if locks != 1 {
				problems = append(problems, fn.Name.Name+" must take n.mu exactly once")
			}
		}
	}
	if methods != len(nativeStateMethods) {
		problems = append(problems, "the method set changed; update nativeStateMethods and review the lock contract")
	}
	if len(problems) != 0 {
		t.Fatalf("nativeState breaks its leaf-lock contract: %v", problems)
	}
}

// containerMutexes is every mutex that a value reachable from Container's
// fields declares, by type and field, with its place in the lock order. A new
// entry needs its own lock-order review.
var containerMutexes = map[string]string{
	"Container.mu": "the topology lock, taken before every other lock here",
	// Held while the client container starts.
	"featureClientState.mu": "after Container.mu; before featureClientState.publishMu, nativeState.mu and controlPlaneState.mu",
	// Leaf locks: a holder takes no other lock of this list. Each may be taken
	// with or without Container.mu.
	"bootstrapRecord.mu":           "leaf",
	"controlPlaneState.mu":         "leaf; held across the removal of the control container",
	"debugLevelRegistry.mu":        "leaf",
	"extensionStore.mu":            "leaf; held across the callback that creates a state",
	"featureClientState.publishMu": "leaf",
	"hostPortLease.mu":             "leaf; held across the removal of the allocator container",
	"nativeInvocation.mu":          "leaf; held across the cancellation of the command",
	"nativeState.mu":               "leaf",
	// The boundary installs and removes routes under its lock and never takes
	// Container.mu.
	"zoneBoundary.mu": "leaf; held across Docker calls",
}

// stateFields pins the fields of the state types whose contract counts them.
var stateFields = map[string][]string{
	"authState":       {"fences", "keys", "revocations", "secrets", "strays"},
	"bootstrapRecord": {"cephVersion", "config", "keyring", "mu"},
	"extensionStore":  {"mu", "states"},
	"memberRoster":    {"firstMgr", "managers", "monitors", "services"},
	"membershipState": {"detachedMonitors", "monitorTerminated", "removedMonitors", "roster"},
	"startupIdentity": {"firstMonitorImageID", "keyTypeOption", "ownedContainerDocker", "owner"},
}

// reachedTypes returns the struct types that a value of the type name of this
// package reaches through the types of its fields, by name and, for a type of
// another package of this module, by "pkg.Name". Function and interface types
// end the walk.
func reachedTypes(t *testing.T, name string) map[string]*ast.StructType {
	t.Helper()
	out := map[string]*ast.StructType{}
	seen := map[string]bool{}
	var visitType func(dir string, file *ast.File, expr ast.Expr)
	visitNamed := func(dir, name string) {
		label := name
		if dir != "." {
			label = filepath.Base(dir) + "." + name
		}
		if seen[label] {
			return
		}
		seen[label] = true
		for _, file := range packageSource(t, dir).files {
			for _, decl := range file.Decls {
				gen, ok := decl.(*ast.GenDecl)
				if !ok {
					continue
				}
				for _, spec := range gen.Specs {
					if ts, ok := spec.(*ast.TypeSpec); ok && ts.Name.Name == name {
						if st, ok := ts.Type.(*ast.StructType); ok {
							out[label] = st
						}
						visitType(dir, file, ts.Type)
					}
				}
			}
		}
	}
	visitType = func(dir string, file *ast.File, expr ast.Expr) {
		ast.Inspect(expr, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.FuncType, *ast.InterfaceType:
				return false
			case *ast.Field:
				visitType(dir, file, x.Type)
				return false
			case *ast.SelectorExpr:
				pkg, ok := x.X.(*ast.Ident)
				if !ok {
					return false
				}
				for _, spec := range file.Imports {
					path, inModule := strings.CutPrefix(strings.Trim(spec.Path.Value, `"`), modulePath+"/")
					if inModule && importName(spec) == pkg.Name {
						visitNamed(filepath.Join("..", filepath.FromSlash(path)), x.Sel.Name)
					}
				}
				return false
			case *ast.Ident:
				visitNamed(dir, x.Name)
			}
			return true
		})
	}
	visitNamed(".", name)
	return out
}

// declaredMutexes names each sync mutex that the struct type st declares,
// directly or behind a pointer, as "label.field".
func declaredMutexes(label string, st *ast.StructType) []string {
	var out []string
	for _, field := range st.Fields.List {
		typ := field.Type
		if star, ok := typ.(*ast.StarExpr); ok {
			typ = star.X
		}
		sel, ok := typ.(*ast.SelectorExpr)
		if !ok || (sel.Sel.Name != "Mutex" && sel.Sel.Name != "RWMutex") {
			continue
		}
		if pkg, ok := sel.X.(*ast.Ident); !ok || pkg.Name != "sync" {
			continue
		}
		if len(field.Names) == 0 {
			out = append(out, label+"."+sel.Sel.Name)
		}
		for _, name := range field.Names {
			out = append(out, label+"."+name.Name)
		}
	}
	return out
}

// TestNativeStateAddsNoMutex compares the mutexes of every type that Container
// reaches with the reviewed list, and the fields of the pinned state types with
// theirs. The types come from the source, so a mutex in a new component fails
// here without a change of this test.
func TestNativeStateAddsNoMutex(t *testing.T) {
	reached := reachedTypes(t, "Container")
	var got []string
	for label, st := range reached {
		got = append(got, declaredMutexes(label, st)...)
	}
	slices.Sort(got)
	if want := slices.Sorted(maps.Keys(containerMutexes)); !slices.Equal(got, want) {
		t.Errorf("the types that Container reaches declare the mutexes %v, reviewed are %v", got, want)
	}
	for name, want := range stateFields {
		st := reached[name]
		if st == nil {
			t.Errorf("Container no longer reaches %s", name)
			continue
		}
		var fields []string
		for _, field := range st.Fields.List {
			for _, ident := range field.Names {
				fields = append(fields, ident.Name)
			}
		}
		slices.Sort(fields)
		if !slices.Equal(fields, want) {
			t.Errorf("%s declares the fields %v, pinned are %v", name, fields, want)
		}
	}
}

// TestTerminateCancelsNativeInvocationsBeforeTheTopologyLock guards the order
// that lets Terminate run while a caller holds Container.mu inside a native
// command: the leaf lock is taken and the commands are canceled first.
func TestTerminateCancelsNativeInvocationsBeforeTheTopologyLock(t *testing.T) {
	requireTerminateOrder(t, "native.cancelAll", "lockTopology")
}
