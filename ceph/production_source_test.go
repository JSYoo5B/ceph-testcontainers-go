package ceph

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// sourcePackage is the parsed non-test source of one package directory, with
// comments. All tests of the binary share it, so none may change a tree: a
// test that needs another tree parses its own.
type sourcePackage struct {
	files map[string]*ast.File
	fset  *token.FileSet
	// funcs are the names that a plain call can resolve to outside the
	// function that makes it: package functions and variables.
	funcs map[string]bool
}

var (
	sourcePackagesMu sync.Mutex
	sourcePackages   = map[string]*sourcePackage{}
)

// productionSource returns the non-test source of this package.
func productionSource(t *testing.T) *sourcePackage {
	t.Helper()
	return packageSource(t, ".")
}

// packageSource returns the non-test source of the package in dir, by file
// base name. It parses each directory once per test binary.
func packageSource(t *testing.T, dir string) *sourcePackage {
	t.Helper()
	sourcePackagesMu.Lock()
	defer sourcePackagesMu.Unlock()
	if parsed := sourcePackages[dir]; parsed != nil {
		return parsed
	}
	paths, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		t.Fatal(err)
	}
	out := &sourcePackage{files: map[string]*ast.File{}, fset: token.NewFileSet(), funcs: map[string]bool{}}
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(out.fset, path, nil, parser.ParseComments)
		if err != nil {
			t.Fatal(err)
		}
		out.files[filepath.Base(path)] = file
		for _, decl := range file.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil {
					out.funcs[d.Name.Name] = true
				}
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					if vs, ok := spec.(*ast.ValueSpec); ok {
						for _, name := range vs.Names {
							out.funcs[name.Name] = true
						}
					}
				}
			}
		}
	}
	if len(out.files) == 0 {
		t.Fatalf("no source in %s: the guard is vacuous", dir)
	}
	sourcePackages[dir] = out
	return out
}

// funcDecl returns the function that funcKey names key.
func (p *sourcePackage) funcDecl(t *testing.T, key string) (*ast.File, *ast.FuncDecl) {
	t.Helper()
	for _, file := range p.files {
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Body != nil && funcKey(fn) == key {
				return file, fn
			}
		}
	}
	t.Fatalf("%s not found", key)
	return nil, nil
}

// productionDocs maps each production function to its lower-cased,
// whitespace-normalized doc comment, under its name and, for a method, also
// under "Type.name". Several declarations of one bare name share its entry.
func productionDocs(t *testing.T) map[string]string {
	t.Helper()
	docs := map[string]string{}
	for _, parsed := range productionSource(t).files {
		for _, decl := range parsed.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Doc == nil {
				continue
			}
			doc := strings.ToLower(strings.Join(strings.Fields(fn.Doc.Text()), " "))
			docs[fn.Name.Name] += " " + doc
			if receiverTypeName(fn) != "" {
				docs[funcKey(fn)] = doc
			}
		}
	}
	return docs
}

// calledName names the function that call calls, without its arguments and
// without the spelling of local names, so that a new message or a renamed
// variable leaves the name as it is:
//
//	.mu.Lock, .current    a member of the receiver of fn
//	pkg.Func              a function of an imported package
//	Func                  a function of this package, or a builtin
//	*.Close               a method of any other value
//	(func value)          a function held in a parameter or a local variable
//
// It is "" for a function literal, whose body is part of fn.
func (p *sourcePackage) calledName(file *ast.File, fn *ast.FuncDecl, call *ast.CallExpr) string {
	fun := ast.Unparen(call.Fun)
	switch x := fun.(type) {
	case *ast.IndexExpr:
		fun = x.X
	case *ast.IndexListExpr:
		fun = x.X
	}
	switch x := fun.(type) {
	case *ast.FuncLit:
		return ""
	case *ast.Ident:
		if p.funcs[x.Name] || goBuiltins[x.Name] {
			return x.Name
		}
		return "(func value)"
	case *ast.SelectorExpr:
		path := x.Sel.Name
		inner := x.X
		for {
			sel, ok := inner.(*ast.SelectorExpr)
			if !ok {
				break
			}
			path, inner = sel.Sel.Name+"."+path, sel.X
		}
		root, ok := inner.(*ast.Ident)
		switch {
		case ok && root.Name == receiverName(fn):
			return "." + path
		case ok && importsName(file, root.Name):
			return root.Name + "." + path
		}
		return "*." + x.Sel.Name
	}
	return "(func value)"
}

// goBuiltins are the builtin functions and the conversions to builtin types.
var goBuiltins = map[string]bool{
	"append": true, "cap": true, "clear": true, "close": true, "copy": true, "delete": true, "len": true,
	"make": true, "max": true, "min": true, "new": true, "panic": true,
	"string": true, "int": true, "int64": true, "uint32": true, "uint64": true, "float64": true,
}

// receiverName is the name of fn's receiver, or "".
func receiverName(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) != 1 || len(fn.Recv.List[0].Names) != 1 {
		return ""
	}
	return fn.Recv.List[0].Names[0].Name
}

// importsName reports whether file refers to an imported package as name.
func importsName(file *ast.File, name string) bool {
	for _, spec := range file.Imports {
		if importName(spec) == name {
			return true
		}
	}
	return false
}

// importName is the name by which a file refers to the package of spec: its
// explicit name, or the last element of its path that is not a version.
func importName(spec *ast.ImportSpec) string {
	if spec.Name != nil {
		return spec.Name.Name
	}
	elements := strings.Split(strings.Trim(spec.Path.Value, `"`), "/")
	last := elements[len(elements)-1]
	if len(elements) > 1 && len(last) > 1 && last[0] == 'v' && strings.Trim(last[1:], "0123456789") == "" {
		last = elements[len(elements)-2]
	}
	return strings.TrimSuffix(last, "-go")
}
