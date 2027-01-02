package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
)

// maxErrors is how many type errors a failed analysis names.
const maxErrors = 10

// gated matches the files whose tests CI plans by name (internal/testgate).
var gated = regexp.MustCompile(`_(integration|manual)_test\.go$`)

// listed is what the analysis reads of one package from go list. A package that
// is compiled again for a test has an ImportPath such as "p [p.test]".
type listed struct {
	ImportPath, Name, Dir string
	Export                string
	GoFiles               []string
	ImportMap             map[string]string
	Standard              bool
	Module                *struct{ Main bool }
	Error                 *struct{ Pos, Err string }
}

// graph holds the package-level declarations of the module and what each of
// them uses. A declaration is known by its position. The source of a file is
// read once, so that it is the same declaration in every build of its package.
type graph struct {
	root    string
	fset    *token.FileSet
	parsed  map[string]*ast.File
	uses    map[token.Pos]map[token.Pos]bool
	methods map[token.Pos]map[string]token.Pos // of each type, by name
	dynamic map[string]bool                    // the names of all interface methods
	starts  map[token.Pos]string               // the package of each declaration
	always  map[string][]token.Pos             // what runs when a package is loaded
	named   map[string]token.Pos               // package.Name of each function and type
	tests   map[string]token.Pos
}

// load analyses every package of the module for Linux, once for each set of
// build tags. Only packages of other modules come from compiled export data, so
// that a build tag compiles nothing.
func load(root string, tagSets []string) (*graph, error) {
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	// go list prints directories without symbolic links.
	if root, err = filepath.EvalSymlinks(root); err != nil {
		return nil, err
	}
	g := &graph{
		root: root, fset: token.NewFileSet(), parsed: map[string]*ast.File{},
		uses: map[token.Pos]map[token.Pos]bool{}, methods: map[token.Pos]map[string]token.Pos{},
		dynamic: map[string]bool{"Error": true}, starts: map[token.Pos]string{}, always: map[string][]token.Pos{},
		named: map[string]token.Pos{}, tests: map[string]token.Pos{},
	}
	for _, tags := range tagSets {
		if err := g.add(tags); err != nil {
			return nil, err
		}
	}
	for _, methods := range g.methods {
		// Testify calls the Test methods of a suite, which no interface has.
		maps.DeleteFunc(methods, func(name string, _ token.Pos) bool {
			return !g.dynamic[name] && !strings.HasPrefix(name, "Test")
		})
	}
	return g, nil
}

func (g *graph) goList(tags string, arguments ...string) ([]listed, error) {
	command := exec.Command("go", append([]string{"list", "-mod=readonly", "-tags=" + tags}, arguments...)...)
	command.Dir = g.root
	command.Env = append(os.Environ(), "GOOS=linux", "CGO_ENABLED=0", "GOFLAGS=")
	var problem bytes.Buffer
	command.Stderr = &problem
	output, err := command.Output()
	if err != nil {
		return nil, fmt.Errorf("go list: %w: %s", err, strings.TrimSpace(problem.String()))
	}
	var packages []listed
	for decoder := json.NewDecoder(bytes.NewReader(output)); ; {
		var next listed
		if err := decoder.Decode(&next); errors.Is(err, io.EOF) {
			return packages, nil
		} else if err != nil {
			return nil, fmt.Errorf("go list: %w", err)
		}
		packages = append(packages, next)
	}
}

// add analyses the module as these tags build it.
func (g *graph) add(tags string) error {
	packages, err := g.goList(tags, "-e", "-test", "-deps", "-json=ImportPath,Name,Dir,GoFiles,ImportMap,Standard,Module,Error", "./...")
	if err != nil {
		return err
	}
	var own []listed
	var external []string
	for _, p := range packages {
		switch {
		case p.Error != nil:
			return fmt.Errorf("%s: %s: %s", p.ImportPath, p.Error.Pos, p.Error.Err)
		case p.Module == nil || !p.Module.Main:
			if p.ImportPath != "unsafe" {
				external = append(external, p.ImportPath)
			}
		case !strings.HasSuffix(p.ImportPath, ".test"):
			own = append(own, p)
		}
	}
	exports := map[string]string{}
	if len(external) > 0 {
		compiled, err := g.goList("", append([]string{"-export", "-json=ImportPath,Export"}, external...)...)
		if err != nil {
			return err
		}
		for _, p := range compiled {
			exports[p.ImportPath] = p.Export
		}
	}
	outside := importer.ForCompiler(g.fset, "gc", func(path string) (io.ReadCloser, error) {
		file := exports[path]
		if file == "" {
			return nil, fmt.Errorf("no export data for %s", path)
		}
		return os.Open(file)
	})
	// go list -deps prints a package after everything it imports.
	checked := map[string]*types.Package{}
	for _, p := range own {
		if err := g.check(p, checked, outside); err != nil {
			return err
		}
	}
	return nil
}

type importFunc func(path string) (*types.Package, error)

func (f importFunc) Import(path string) (*types.Package, error) { return f(path) }

// check reads one build of one package and adds its declarations.
func (g *graph) check(p listed, checked map[string]*types.Package, outside types.Importer) error {
	var files []*ast.File
	for _, name := range p.GoFiles {
		path := filepath.Join(p.Dir, name)
		if g.parsed[path] == nil {
			file, err := parser.ParseFile(g.fset, path, nil, parser.SkipObjectResolution)
			if err != nil {
				return err
			}
			g.parsed[path] = file
		}
		files = append(files, g.parsed[path])
	}
	info := &types.Info{Defs: map[*ast.Ident]types.Object{}, Uses: map[*ast.Ident]types.Object{}}
	var problems []error
	config := types.Config{
		Importer: importFunc(func(path string) (*types.Package, error) {
			if actual := p.ImportMap[path]; actual != "" {
				path = actual
			}
			if found := checked[path]; found != nil {
				return found, nil
			}
			return outside.Import(path)
		}),
		Sizes: types.SizesFor("gc", runtime.GOARCH),
		Error: func(err error) { problems = append(problems, err) },
	}
	path, _, _ := strings.Cut(p.ImportPath, " ")
	result, _ := config.Check(path, g.fset, files, info)
	if len(problems) > 0 {
		return errors.Join(problems[:min(len(problems), maxErrors)]...)
	}
	checked[p.ImportPath] = result
	for _, imported := range result.Imports() {
		g.addInterfaces(imported)
	}
	for _, file := range files {
		g.addFile(file, path, info)
	}
	return nil
}

// addInterfaces notes the methods that a package can call on a value it knows
// only as one of its interfaces.
func (g *graph) addInterfaces(p *types.Package) {
	for _, name := range p.Scope().Names() {
		declared, ok := p.Scope().Lookup(name).(*types.TypeName)
		if !ok {
			continue
		}
		if called, ok := declared.Type().Underlying().(*types.Interface); ok {
			for method := range called.Methods() {
				g.dynamic[method.Name()] = true
			}
		}
	}
}

// addFile adds the declarations of one file. The package of a test file is a
// second one, because the tests of other packages do not load it.
func (g *graph) addFile(file *ast.File, path string, info *types.Info) {
	test := strings.HasSuffix(g.fset.File(file.Pos()).Name(), "_test.go")
	home := path
	if test {
		home += " tests"
	}
	ast.Inspect(file, func(node ast.Node) bool {
		if literal, ok := node.(*ast.InterfaceType); ok {
			for _, method := range literal.Methods.List {
				for _, name := range method.Names {
					g.dynamic[name.Name] = true
				}
			}
		}
		return true
	})
	for _, declaration := range file.Decls {
		switch declaration := declaration.(type) {
		case *ast.FuncDecl:
			name := declaration.Name
			g.declare(home, name.Pos(), declaration, info)
			switch {
			case declaration.Recv != nil:
				if receiver := receiverOf(info.Defs[name]); receiver.IsValid() {
					if g.methods[receiver] == nil {
						g.methods[receiver] = map[string]token.Pos{}
					}
					g.methods[receiver][name.Name] = name.Pos()
				}
			case name.Name == "init" || test && name.Name == "TestMain":
				g.always[home] = append(g.always[home], name.Pos())
			default:
				g.named[path+"."+name.Name] = name.Pos()
				if gated.MatchString(g.fset.File(name.Pos()).Name()) && isTest(info.Defs[name]) {
					g.tests[name.Name] = name.Pos()
				}
			}
		case *ast.GenDecl:
			for _, spec := range declaration.Specs {
				switch spec := spec.(type) {
				case *ast.TypeSpec:
					g.named[path+"."+spec.Name.Name] = spec.Name.Pos()
					g.declare(home, spec.Name.Pos(), spec, info)
				case *ast.ValueSpec:
					for _, name := range spec.Names {
						g.declare(home, name.Pos(), spec, info)
						if name.Name == "_" && calls(spec) {
							g.always[home] = append(g.always[home], name.Pos())
						}
					}
				}
			}
		}
	}
}

// declare adds everything that the source of one declaration names. A use of
// something local or of another module leads nowhere.
func (g *graph) declare(home string, position token.Pos, node ast.Node, info *types.Info) {
	g.starts[position] = home
	if g.uses[position] == nil {
		g.uses[position] = map[token.Pos]bool{}
	}
	ast.Inspect(node, func(node ast.Node) bool {
		if name, ok := node.(*ast.Ident); ok {
			if used := info.Uses[name]; used != nil && used.Pos().IsValid() {
				g.uses[position][used.Pos()] = true
			}
		}
		return true
	})
}

// receiverOf is the position of the type that has this method.
func receiverOf(method types.Object) token.Pos {
	function, ok := method.(*types.Func)
	if !ok {
		return token.NoPos
	}
	receiver := types.Unalias(function.Signature().Recv().Type())
	if pointer, ok := receiver.(*types.Pointer); ok {
		receiver = types.Unalias(pointer.Elem())
	}
	if named, ok := receiver.(*types.Named); ok {
		return named.Obj().Pos()
	}
	return token.NoPos
}

func isTest(object types.Object) bool {
	function, ok := object.(*types.Func)
	return ok && strings.HasPrefix(function.Name(), "Test") && function.Signature().Params().Len() == 1 &&
		function.Signature().Params().At(0).Type().String() == "*testing.T"
}

func calls(node ast.Node) bool {
	found := false
	ast.Inspect(node, func(node ast.Node) bool {
		_, call := node.(*ast.CallExpr)
		found = found || call
		return !found
	})
	return found
}

// reached is every declaration that running a test can use.
func (g *graph) reached(test token.Pos) map[token.Pos]bool {
	seen, loaded := map[token.Pos]bool{}, map[string]bool{}
	for next := []token.Pos{test}; len(next) > 0; {
		position := next[len(next)-1]
		next = next[:len(next)-1]
		home, declared := g.starts[position]
		if !declared || seen[position] {
			continue
		}
		seen[position] = true
		if !loaded[home] {
			loaded[home] = true
			next = append(next, g.always[home]...)
		}
		next = slices.AppendSeq(next, maps.Keys(g.uses[position]))
		next = slices.AppendSeq(next, maps.Values(g.methods[position]))
	}
	return seen
}

// report is what the command prints.
type report struct {
	// Files maps each Go file to the tests that use one of its declarations.
	Files map[string][]string `json:"files"`
	// Declarations does the same for the functions and types that the command line names.
	Declarations map[string][]string `json:"declarations"`
}

func (g *graph) report(names []string) (report, error) {
	result := report{Files: map[string][]string{}, Declarations: map[string][]string{}}
	for path := range g.parsed {
		result.Files[g.relative(path)] = []string{}
	}
	wanted := map[string]token.Pos{}
	for _, name := range names {
		for declared, position := range g.named {
			if strings.HasSuffix(strings.Replace(declared, "_test.", ".", 1), "/"+name) {
				wanted[name] = position
			}
		}
		if !wanted[name].IsValid() {
			return report{}, fmt.Errorf("no declaration %s", name)
		}
		result.Declarations[name] = []string{}
	}
	for _, test := range slices.Sorted(maps.Keys(g.tests)) {
		reached, files := g.reached(g.tests[test]), map[string]bool{}
		for position := range reached {
			files[g.relative(g.fset.File(position).Name())] = true
		}
		for file := range files {
			result.Files[file] = append(result.Files[file], test)
		}
		for name, position := range wanted {
			if reached[position] {
				result.Declarations[name] = append(result.Declarations[name], test)
			}
		}
	}
	return result, nil
}

func (g *graph) relative(path string) string {
	relative, err := filepath.Rel(g.root, path)
	if err != nil {
		return path
	}
	return filepath.ToSlash(relative)
}
