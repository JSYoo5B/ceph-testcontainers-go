package ceph

import (
	"go/ast"
	"slices"
	"testing"
)

// terminateSteps are the per-owner cleanup steps that Container.terminate
// calls, by their funcKey.
var terminateSteps = map[string]string{
	"terminateServices": "monitorTopology.terminateServices",
	"terminateOSDs":     "osdFleet.terminateOSDs",
	"terminateMembers":  "monitorTopology.terminateMembers",
}

// terminateCalls returns the calls of Container.terminate in source order, with
// the calls of each per-owner step in place of the call of that step. A call
// goes by the field it is made on and its method, such as "roster.eachService"
// or "first.Terminate", by the method alone when it is made on the receiver or
// on the result of another call, and by "*.Terminate" on a local variable. No
// argument, local name or layout is part of it.
func terminateCalls(t *testing.T) []string {
	t.Helper()
	source := productionSource(t)
	var calls []string
	var walk func(fn *ast.FuncDecl)
	walk = func(fn *ast.FuncDecl) {
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			name := calleeName(call)
			if step, ok := terminateSteps[name]; ok {
				_, decl := source.funcDecl(t, step)
				walk(decl)
				return true
			}
			if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
				switch x := sel.X.(type) {
				case *ast.SelectorExpr:
					name = x.Sel.Name + "." + name
				case *ast.Ident:
					if x.Name != receiverName(fn) {
						name = "*." + name
					}
				}
			}
			calls = append(calls, name)
			return true
		})
	}
	_, terminate := source.funcDecl(t, "Container.terminate")
	walk(terminate)
	return calls
}

// requireTerminateOrder fails unless Container.terminate makes each call of
// order exactly once, in that order.
func requireTerminateOrder(t *testing.T, order ...string) {
	t.Helper()
	requireCallOrder(t, "Container.terminate", terminateCalls(t), order...)
}

// requireCallOrder fails unless calls, those of the function name, has each
// call of order exactly once, in that order.
func requireCallOrder(t *testing.T, name string, calls []string, order ...string) {
	t.Helper()
	last := -1
	for i, want := range order {
		at := slices.Index(calls, want)
		if at < 0 || slices.Contains(calls[at+1:], want) {
			t.Errorf("%s must call %s exactly once", name, want)
			continue
		}
		if at < last {
			t.Errorf("%s must call %s after %s", name, want, order[i-1])
		}
		last = at
	}
}

// TestTerminateStepsAreCalledOnlyByTerminate guards that the per-owner
// cleanup steps run only inside terminate, each once, under its Container.mu.
func TestTerminateStepsAreCalledOnlyByTerminate(t *testing.T) {
	calls := map[string]int{}
	for file, parsed := range productionSource(t).files {
		for _, decl := range parsed.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				if sel, ok := n.(*ast.SelectorExpr); ok && terminateSteps[sel.Sel.Name] != "" {
					calls[sel.Sel.Name]++
					if funcKey(fn) != "Container.terminate" {
						t.Errorf("%s: %s calls the terminate step %s", file, funcKey(fn), sel.Sel.Name)
					}
				}
				return true
			})
		}
	}
	for step := range terminateSteps {
		if calls[step] != 1 {
			t.Errorf("terminate calls %s %d times, want once", step, calls[step])
		}
	}
}
