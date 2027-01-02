// Package testreach follows the source of Go tests without running them: which
// subtests each test runs and which string literals its code reaches.
package testreach

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

// Test is one top-level test.
type Test struct {
	// Subtests are the paths of the subtests it runs, relative to it, such as
	// "host" or "host/v2".
	Subtests map[string]bool
	// Literals are the string literals of the code it reaches.
	Literals map[string]bool
	// SuiteCases are the literals of each testify suite method the test runs,
	// by method name: a subtest of one method is judged by its own literals,
	// not by those of its siblings.
	SuiteCases map[string]map[string]bool
}

// ParseDir analyses every Go file of dir and of the directories directly in
// it, whatever its build tags, as Parse does.
func ParseDir(dir string) (map[string]*Test, error) {
	files := map[string]string{}
	for _, pattern := range []string{"*.go", filepath.Join("*", "*.go")} {
		paths, err := filepath.Glob(filepath.Join(dir, pattern))
		if err != nil {
			return nil, err
		}
		for _, path := range paths {
			data, err := os.ReadFile(path)
			if err != nil {
				return nil, err
			}
			files[path] = string(data)
		}
	}
	if len(files) == 0 {
		return nil, errors.New("no Go files in " + dir)
	}
	return Parse(files)
}

// Parse analyses the given files, keyed by name, and returns their top-level
// tests by name.
//
// The analysis is static and best effort. A test reaches the functions and
// methods of the files it calls or passes as values, transitively. A
// subtest is a Run call on a value that is no imported package, with a
// function literal or a function as its second argument; the call adds its
// names, and the paths its function runs below them, to the scope it appears
// in, whether that is the test, a helper the test calls or another subtest.
// A name is followed when it is a string literal, or a variable or field
// whose values are string literals in the same file: a table in a composite
// literal ranged over directly or through a variable, keyed fields of its
// elements, and the arguments of the harness.NetworkModes constructor. The
// files are analysed as one package: a harness.Name selector names the
// package-level declaration Name. A Run whose
// name is not followed adds no path, so a citation below it fails instead of
// matching a literal that some other test uses.
func Parse(files map[string]string) (map[string]*Test, error) {
	a := &analyzer{
		funcs:    map[string][]*ast.FuncDecl{},
		methods:  map[string][]*ast.FuncDecl{},
		globals:  map[string][]*ast.ValueSpec{},
		subtests: map[*ast.FuncDecl]map[string]bool{},
		visiting: map[*ast.FuncDecl]bool{},
		uses:     map[*ast.Ident]types.Object{},
		decls:    map[types.Object]ast.Node{},
		receiver: map[string][]*ast.FuncDecl{},
	}
	fset := token.NewFileSet()
	var tests []*ast.FuncDecl
	for _, name := range slices.Sorted(maps.Keys(files)) {
		file, err := parser.ParseFile(fset, name, files[name], parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		a.resolve(fset, file)
		for _, decl := range file.Decls {
			switch decl := decl.(type) {
			case *ast.FuncDecl:
				if decl.Body == nil {
					continue
				}
				if decl.Recv != nil {
					a.methods[decl.Name.Name] = append(a.methods[decl.Name.Name], decl)
					if len(decl.Recv.List) == 1 {
						if kind := receiverTypeName(decl.Recv.List[0].Type); kind != "" {
							a.receiver[kind] = append(a.receiver[kind], decl)
						}
					}
					continue
				}
				a.funcs[decl.Name.Name] = append(a.funcs[decl.Name.Name], decl)
				if strings.HasPrefix(decl.Name.Name, "Test") {
					tests = append(tests, decl)
				}
			case *ast.GenDecl:
				for _, spec := range decl.Specs {
					if spec, ok := spec.(*ast.ValueSpec); ok {
						for _, ident := range spec.Names {
							a.globals[ident.Name] = append(a.globals[ident.Name], spec)
						}
					}
				}
			}
		}
	}
	result := map[string]*Test{}
	for _, decl := range tests {
		test := &Test{Subtests: a.funcSubtests(decl), Literals: a.literals(decl), SuiteCases: map[string]map[string]bool{}}
		walk(decl.Body, func(n ast.Node) bool {
			if call, ok := n.(*ast.CallExpr); ok {
				for _, method := range a.suiteCases(call) {
					test.SuiteCases[method.Name.Name] = a.literals(method)
				}
			}
			return true
		})
		result[decl.Name.Name] = test
	}
	return result, nil
}

// noImports fails every import. The analysis needs no other package.
type noImports struct{}

func (noImports) Import(path string) (*types.Package, error) {
	return nil, errors.New(path + " is not loaded")
}

// resolve binds the identifiers of file to their declarations within it. The
// type checker sees neither the imports nor the other files, so its errors say
// nothing about the source; it still resolves every local name.
func (a *analyzer) resolve(fset *token.FileSet, file *ast.File) {
	info := &types.Info{Defs: a.uses, Uses: a.uses}
	config := types.Config{Importer: noImports{}, Error: func(error) {}}
	pkg, _ := config.Check(file.Name.Name, fset, []*ast.File{file}, info)
	// The checker skips some operands of an expression whose type it does not
	// know. Their scopes are complete, so look those names up there.
	ast.Inspect(file, func(n ast.Node) bool {
		if ident, ok := n.(*ast.Ident); ok && a.uses[ident] == nil {
			if scope := pkg.Scope().Innermost(ident.Pos()); scope != nil {
				if _, object := scope.LookupParent(ident.Name, ident.Pos()); object != nil {
					a.uses[ident] = object
				}
			}
		}
		return true
	})
	declare := func(node ast.Node, names ...ast.Expr) {
		for _, name := range names {
			if ident, ok := name.(*ast.Ident); ok {
				// An assignment that only reuses a variable does not declare it.
				if object := a.uses[ident]; object != nil && object.Pos() == ident.Pos() {
					a.decls[object] = node
				}
			}
		}
	}
	ast.Inspect(file, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.FuncDecl:
			declare(n, n.Name)
		case *ast.ValueSpec:
			for _, name := range n.Names {
				declare(n, name)
			}
		case *ast.AssignStmt:
			declare(n, n.Lhs...)
		case *ast.RangeStmt:
			declare(n, n.Key, n.Value)
		}
		return true
	})
}

// receiverTypeName is the type name of a method receiver: T or *T.
func receiverTypeName(expr ast.Expr) string {
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = star.X
	}
	if ident, ok := expr.(*ast.Ident); ok {
		return ident.Name
	}
	return ""
}

// suiteRun returns the methods of the type a suite.Run call runs: every
// method of the type passed as &T{...} or new(T), and its Test* cases.
// suite.Run reaches them by reflection, so nothing else follows them.
func (a *analyzer) suiteRun(call *ast.CallExpr) (all, cases []*ast.FuncDecl) {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Run" || len(call.Args) != 2 {
		return nil, nil
	}
	if x, ok := sel.X.(*ast.Ident); !ok || x.Name != "suite" || !a.isImport(x) {
		return nil, nil
	}
	var kind string
	switch arg := call.Args[1].(type) {
	case *ast.UnaryExpr:
		if lit, ok := arg.X.(*ast.CompositeLit); ok && arg.Op == token.AND {
			if ident, ok := lit.Type.(*ast.Ident); ok {
				kind = ident.Name
			}
		}
	case *ast.CallExpr:
		if fun, ok := arg.Fun.(*ast.Ident); ok && fun.Name == "new" && len(arg.Args) == 1 {
			if ident, ok := arg.Args[0].(*ast.Ident); ok {
				kind = ident.Name
			}
		}
	}
	for _, method := range a.receiver[kind] {
		all = append(all, method)
		name := method.Name.Name
		if strings.HasPrefix(name, "Test") && (method.Type.Params == nil || len(method.Type.Params.List) == 0) {
			cases = append(cases, method)
		}
	}
	return all, cases
}

func (a *analyzer) suiteCases(call *ast.CallExpr) []*ast.FuncDecl {
	_, cases := a.suiteRun(call)
	return cases
}

// analyzer holds the package-level declarations of the analysed
// sources.
type analyzer struct {
	funcs    map[string][]*ast.FuncDecl
	methods  map[string][]*ast.FuncDecl
	globals  map[string][]*ast.ValueSpec
	subtests map[*ast.FuncDecl]map[string]bool
	visiting map[*ast.FuncDecl]bool
	// uses resolves the identifiers of each file within that file, and decls
	// holds the statement or declaration that gives each object its value.
	uses  map[*ast.Ident]types.Object
	decls map[types.Object]ast.Node
	// receiver is the methods of each named type, for suite.Run.
	receiver map[string][]*ast.FuncDecl
}

// subtestNameConstructors are package helpers whose string arguments name
// the values they return, so ranging over a call to one names the subtests
// by its literal arguments.
var subtestNameConstructors = map[string]bool{"NetworkModes": true}

// harnessName returns Name for a harness.Name selector.
func (a *analyzer) harnessName(expr ast.Expr) (string, bool) {
	sel, ok := expr.(*ast.SelectorExpr)
	if !ok {
		return "", false
	}
	pkg, ok := sel.X.(*ast.Ident)
	if !ok || pkg.Name != "harness" || a.object(pkg) != nil {
		return "", false
	}
	return sel.Sel.Name, true
}

// object returns what ident means within its file. It is nil for an imported
// package, a predeclared name and a name that the file does not declare.
func (a *analyzer) object(ident *ast.Ident) types.Object {
	object := a.uses[ident]
	if _, imported := object.(*types.PkgName); imported || object == nil || object.Parent() == types.Universe {
		return nil
	}
	return object
}

// isFunction reports whether ident can name a package-level function.
func (a *analyzer) isFunction(ident *ast.Ident) bool {
	object := a.object(ident)
	_, function := object.(*types.Func)
	return object == nil || function
}

// isImport reports whether ident is an unresolved name that no package-level
// declaration owns, which in these sources is an imported package.
func (a *analyzer) isImport(ident *ast.Ident) bool {
	return a.object(ident) == nil && a.funcs[ident.Name] == nil && a.globals[ident.Name] == nil
}

// referenced returns the package-level functions and values that node
// names. A selector names every method of that name, whatever its receiver.
func (a *analyzer) referenced(node ast.Node) ([]*ast.FuncDecl, []*ast.ValueSpec) {
	switch n := node.(type) {
	case *ast.Ident:
		object := a.object(n)
		if object == nil {
			return a.funcs[n.Name], a.globals[n.Name]
		}
		switch decl := a.decls[object].(type) {
		case *ast.FuncDecl:
			if decl.Recv == nil {
				return []*ast.FuncDecl{decl}, nil
			}
		case *ast.ValueSpec:
			if slices.Contains(a.globals[n.Name], decl) {
				return nil, []*ast.ValueSpec{decl}
			}
		}
	case *ast.SelectorExpr:
		if name, ok := a.harnessName(n); ok {
			return a.funcs[name], a.globals[name]
		}
		if x, ok := n.X.(*ast.Ident); ok && a.isImport(x) {
			return nil, nil
		}
		return a.methods[n.Sel.Name], nil
	}
	return nil, nil
}

// walk visits node like ast.Inspect but skips the identifiers that only
// name a field or a selected member, so they are not taken for references to
// package-level declarations of the same name.
func walk(node ast.Node, visit func(ast.Node) bool) {
	ast.Inspect(node, func(n ast.Node) bool {
		if n == nil || !visit(n) {
			return false
		}
		switch n := n.(type) {
		case *ast.SelectorExpr:
			walk(n.X, visit)
			return false
		case *ast.KeyValueExpr:
			if _, ok := n.Key.(*ast.Ident); !ok {
				walk(n.Key, visit)
			}
			walk(n.Value, visit)
			return false
		}
		return true
	})
}

// literals returns the string literals of decl and of every function,
// method and package-level value it reaches.
func (a *analyzer) literals(decl *ast.FuncDecl) map[string]bool {
	literals := map[string]bool{}
	seen := map[ast.Node]bool{}
	var visit func(ast.Node)
	visit = func(root ast.Node) {
		if seen[root] {
			return
		}
		seen[root] = true
		walk(root, func(n ast.Node) bool {
			if lit, ok := n.(*ast.BasicLit); ok && lit.Kind == token.STRING {
				if value, err := strconv.Unquote(lit.Value); err == nil {
					literals[value] = true
				}
			}
			funcs, specs := a.referenced(n)
			for _, fn := range funcs {
				visit(fn)
			}
			for _, spec := range specs {
				visit(spec)
			}
			if call, ok := n.(*ast.CallExpr); ok {
				all, _ := a.suiteRun(call)
				for _, method := range all {
					visit(method)
				}
			}
			return true
		})
	}
	visit(decl)
	return literals
}

// funcSubtests returns the subtest paths that decl runs, relative to the
// scope it is called in.
func (a *analyzer) funcSubtests(decl *ast.FuncDecl) map[string]bool {
	if paths, ok := a.subtests[decl]; ok {
		return paths
	}
	if a.visiting[decl] {
		return nil
	}
	a.visiting[decl] = true
	paths := a.nodeSubtests(decl.Body)
	delete(a.visiting, decl)
	a.subtests[decl] = paths
	return paths
}

// nodeSubtests returns the subtest paths that the code of node runs.
func (a *analyzer) nodeSubtests(node ast.Node) map[string]bool {
	paths := map[string]bool{}
	walk(node, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			if _, cases := a.suiteRun(call); cases != nil {
				for _, method := range cases {
					paths[method.Name.Name] = true
					for path := range a.funcSubtests(method) {
						paths[method.Name.Name+"/"+path] = true
					}
				}
				return false
			}
			if names, bodies, ok := a.subtestCall(call); ok {
				inner := map[string]bool{}
				for _, body := range bodies {
					switch body := body.(type) {
					case *ast.FuncDecl:
						maps.Copy(inner, a.funcSubtests(body))
					default:
						maps.Copy(inner, a.nodeSubtests(body))
					}
				}
				for _, name := range names {
					paths[name] = true
					for path := range inner {
						paths[name+"/"+path] = true
					}
				}
				return false
			}
		}
		funcs, _ := a.referenced(n)
		for _, fn := range funcs {
			maps.Copy(paths, a.funcSubtests(fn))
		}
		return true
	})
	return paths
}

// subtestCall reports whether call runs a subtest, and returns the names it
// can be followed to, as go test spells them, and the functions it runs.
func (a *analyzer) subtestCall(call *ast.CallExpr) ([]string, []ast.Node, bool) {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Run" || len(call.Args) != 2 {
		return nil, nil, false
	}
	if x, ok := sel.X.(*ast.Ident); ok && a.isImport(x) {
		return nil, nil, false
	}
	var bodies []ast.Node
	if ident, ok := call.Args[1].(*ast.Ident); ok && a.isFunction(ident) {
		for _, fn := range a.funcs[ident.Name] {
			bodies = append(bodies, fn)
		}
	} else if values, ok := a.values(call.Args[1], 0); ok {
		for _, value := range values {
			if lit, ok := value.(*ast.FuncLit); ok {
				bodies = append(bodies, lit.Body)
			}
		}
	}
	if len(bodies) == 0 {
		return nil, nil, false
	}
	values, ok := a.values(call.Args[0], 0)
	if !ok {
		return nil, bodies, true
	}
	var names []string
	for _, value := range values {
		lit, ok := value.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			return nil, bodies, true
		}
		name, err := strconv.Unquote(lit.Value)
		if err != nil {
			return nil, bodies, true
		}
		names = append(names, strings.ReplaceAll(name, " ", "_"))
	}
	return names, bodies, true
}

// values returns the expressions that expr can be followed to: literals as
// they are, local variables to what they are assigned or ranged over, and
// fields to the keyed values of the composite literals that own them.
func (a *analyzer) values(expr ast.Expr, depth int) ([]ast.Expr, bool) {
	if depth > 8 {
		return nil, false
	}
	switch e := expr.(type) {
	case *ast.ParenExpr:
		return a.values(e.X, depth+1)
	case *ast.UnaryExpr:
		if e.Op == token.AND {
			return a.values(e.X, depth+1)
		}
	case *ast.BasicLit, *ast.CompositeLit, *ast.FuncLit:
		return []ast.Expr{e}, true
	case *ast.Ident:
		object := a.object(e)
		switch decl := a.decls[object].(type) {
		case *ast.AssignStmt:
			index := slices.IndexFunc(decl.Lhs, func(lhs ast.Expr) bool {
				ident, ok := lhs.(*ast.Ident)
				return ok && a.object(ident) == object
			})
			if index < 0 {
				return nil, false
			}
			if len(decl.Rhs) == len(decl.Lhs) {
				return a.values(decl.Rhs[index], depth+1)
			}
		case *ast.RangeStmt:
			key, ok := decl.Key.(*ast.Ident)
			return a.rangeValues(decl.X, ok && a.object(key) == object, depth+1)
		case *ast.ValueSpec:
			index := slices.IndexFunc(decl.Names, func(name *ast.Ident) bool { return a.object(name) == object })
			if index >= 0 && len(decl.Values) == len(decl.Names) {
				return a.values(decl.Values[index], depth+1)
			}
		}
	case *ast.SelectorExpr:
		owners, ok := a.values(e.X, depth+1)
		if !ok {
			return nil, false
		}
		var result []ast.Expr
		for _, owner := range owners {
			switch owner := owner.(type) {
			case *ast.BasicLit:
				// An element of a subtestNameConstructors call: every
				// field of it is named by its literal argument.
				result = append(result, owner)
			case *ast.CompositeLit:
				index := slices.IndexFunc(owner.Elts, func(elt ast.Expr) bool {
					kv, ok := elt.(*ast.KeyValueExpr)
					if !ok {
						return false
					}
					key, ok := kv.Key.(*ast.Ident)
					return ok && key.Name == e.Sel.Name
				})
				if index < 0 {
					return nil, false
				}
				values, ok := a.values(owner.Elts[index].(*ast.KeyValueExpr).Value, depth+1)
				if !ok {
					return nil, false
				}
				result = append(result, values...)
			default:
				return nil, false
			}
		}
		return result, true
	}
	return nil, false
}

// rangeValues returns the keys or the elements that ranging over x yields.
func (a *analyzer) rangeValues(x ast.Expr, keys bool, depth int) ([]ast.Expr, bool) {
	if call, ok := x.(*ast.CallExpr); ok {
		name, ok := a.harnessName(call.Fun)
		if !ok || keys || !subtestNameConstructors[name] {
			return nil, false
		}
		var result []ast.Expr
		for _, arg := range call.Args {
			if lit, ok := arg.(*ast.BasicLit); ok && lit.Kind == token.STRING {
				result = append(result, lit)
			}
		}
		return result, len(result) > 0
	}
	collections, ok := a.values(x, depth+1)
	if !ok {
		return nil, false
	}
	var result []ast.Expr
	for _, collection := range collections {
		lit, ok := collection.(*ast.CompositeLit)
		if !ok {
			return nil, false
		}
		_, isMap := lit.Type.(*ast.MapType)
		if keys && !isMap {
			return nil, false
		}
		for _, elt := range lit.Elts {
			kv, isKV := elt.(*ast.KeyValueExpr)
			switch {
			case keys && !isKV:
				return nil, false
			case keys:
				result = append(result, kv.Key)
			case isKV:
				result = append(result, kv.Value)
			default:
				result = append(result, elt)
			}
		}
	}
	return result, true
}
