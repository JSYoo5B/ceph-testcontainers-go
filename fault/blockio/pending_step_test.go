package blockio

import (
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// TestStatusDocumentsEveryPendingStep compares the values that the code can
// assign to Status.PendingStep with the list in its Go doc.
func TestStatusDocumentsEveryPendingStep(t *testing.T) {
	assigned := map[string]bool{}
	add := func(expr ast.Expr) bool {
		literal, ok := expr.(*ast.BasicLit)
		if !ok || literal.Kind != token.STRING {
			return false
		}
		value, err := strconv.Unquote(literal.Value)
		if err != nil {
			t.Fatal(err)
		}
		if value != "" {
			assigned[value] = true
		}
		return true
	}
	var doc string
	for _, file := range append(parseSources(t, "*.go"), parseSources(t, "../../internal/blockio/state.go")...) {
		ast.Inspect(file, func(node ast.Node) bool {
			switch node := node.(type) {
			case *ast.GenDecl:
				for _, spec := range node.Specs {
					if named, ok := spec.(*ast.TypeSpec); ok && named.Name.Name == "Status" {
						doc = node.Doc.Text()
					}
				}
			case *ast.AssignStmt:
				for i, target := range node.Lhs {
					if field, ok := target.(*ast.SelectorExpr); ok && field.Sel.Name == "PendingStep" && !add(node.Rhs[i]) {
						// The only other source is the step recorded by b.step.
						if value, ok := node.Rhs[i].(*ast.SelectorExpr); !ok || value.Sel.Name != "Unsettled" {
							t.Errorf("PendingStep is assigned from an expression that this test does not read")
						}
					}
				}
			case *ast.CallExpr:
				if called, ok := node.Fun.(*ast.SelectorExpr); ok && called.Sel.Name == "step" && !add(node.Args[1]) {
					// The only other source is the result of Forward.
					if name, ok := node.Args[1].(*ast.Ident); !ok || name.Name != "op" {
						t.Errorf("step is called with an expression that this test does not read")
					}
				}
			case *ast.FuncDecl:
				if node.Name.Name == "Forward" {
					ast.Inspect(node, func(inner ast.Node) bool {
						if result, ok := inner.(*ast.ReturnStmt); ok && !add(result.Results[0]) {
							t.Errorf("Forward returns an expression that this test does not read")
						}
						return true
					})
				}
			}
			return true
		})
	}

	documented := map[string]bool{}
	for _, item := range regexp.MustCompile(`(?m)^ +- ([a-z, -]+):`).FindAllStringSubmatch(doc, -1) {
		for name := range strings.SplitSeq(item[1], ", ") {
			documented[name] = true
		}
	}
	if got, want := slices.Sorted(maps.Keys(documented)), slices.Sorted(maps.Keys(assigned)); len(want) == 0 || !slices.Equal(got, want) {
		t.Fatalf("the Go doc of Status lists %q, the code assigns %q", got, want)
	}
}

// parseSources parses the files that match pattern, without the tests.
func parseSources(t *testing.T, pattern string) []*ast.File {
	t.Helper()
	paths, err := filepath.Glob(pattern)
	if err != nil {
		t.Fatal(err)
	}
	var files []*ast.File
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ParseComments)
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, file)
	}
	return files
}
