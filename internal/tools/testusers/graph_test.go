package main

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// module is a small module with each way to use a file that the analysis
// follows. Its suite stands for testify, whose methods no interface has.
var module = map[string]string{
	"go.mod": "module example.test/m\n\ngo 1.26\n",
	"lib/lib.go": `package lib

type Store struct{ Value }

func Open() *Store { return &Store{} }
`,
	"lib/close.go":         "package lib\n\nfunc (*Store) Close() error { return nil }\n\nfunc (*Store) Unused() {}\n",
	"lib/unused.go":        "package lib\n\nfunc Nobody() {}\n",
	"lib/hook.go":          "package lib\n\nfunc init() { registered() }\n",
	"lib/hooked.go":        "package lib\n\nfunc registered() {}\n",
	"lib/value.go":         "package lib\n\ntype Value struct{}\n\nfunc (Value) Describe() string { return Text }\n",
	"lib/text_ordinary.go": "//go:build !special\n\npackage lib\n\nconst Text = \"ordinary\"\n",
	"lib/text_special.go":  "//go:build special\n\npackage lib\n\nconst Text = \"special\"\n",
	"lib/only_windows.go":  "package lib\n\nfunc onWindows() {}\n",
	"lib/unit_test.go":     "package lib\n\nimport \"testing\"\n\nfunc TestUnit(t *testing.T) { Nobody() }\n",
	"it/a_integration_test.go": `package it_test

import (
	"io"
	"testing"

	"example.test/m/lib"
)

func TestA(t *testing.T) {
	var closer io.Closer = lib.Open()
	_ = closer.Close()
}

func TestSuite(t *testing.T) { runSuite(t, &poolSuite{}) }

func runSuite(*testing.T, any) {}

type poolSuite struct{}
`,
	"it/a_cases_test.go":      "package it_test\n\nfunc (*poolSuite) TestCase() { helper() }\n",
	"it/a_helpers_test.go":    "package it_test\n\nfunc helper() {}\n",
	"it/variable_test.go":     "package it_test\n\nvar names = build()\n\nfunc build() []string { return nil }\n",
	"it/b_manual_test.go":     "package it_test\n\nimport (\n\t\"testing\"\n\n\t\"example.test/m/lib\"\n)\n\nfunc TestB(t *testing.T) { _, _ = names, lib.Value{}.Describe() }\n",
	"it/suite_helper_test.go": "package it_test\n\nfunc NotATest() {}\n",
}

func write(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, source := range files {
		path := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(source), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func TestFilesKnowTheirTests(t *testing.T) {
	g, err := load(write(t, module), []string{"", "special"})
	if err != nil {
		t.Fatal(err)
	}
	found, err := g.report([]string{"lib.Open", "it.helper", "lib.Value"})
	if err != nil {
		t.Fatal(err)
	}
	for file, want := range map[string][]string{
		"lib/lib.go":               {"TestA"},
		"lib/close.go":             {"TestA"}, // only through io.Closer
		"lib/unused.go":            {},        // a unit test is no integration test
		"lib/hook.go":              {"TestA", "TestB"},
		"lib/hooked.go":            {"TestA", "TestB"},
		"lib/value.go":             {"TestA", "TestB"},
		"lib/text_ordinary.go":     {"TestB"},
		"lib/text_special.go":      {"TestB"},
		"lib/unit_test.go":         {},
		"it/a_integration_test.go": {"TestA", "TestSuite"},
		"it/a_cases_test.go":       {"TestSuite"},
		"it/a_helpers_test.go":     {"TestSuite"},
		"it/variable_test.go":      {"TestB"}, // not every test of the package
		"it/b_manual_test.go":      {"TestB"},
		"it/suite_helper_test.go":  {},
	} {
		if got, known := found.Files[file]; !known || !slices.Equal(got, want) {
			t.Errorf("%s is used by %q (known: %t), want %q", file, got, known, want)
		}
	}
	if _, known := found.Files["lib/only_windows.go"]; known {
		t.Error("a file that Linux does not build has users")
	}
	want := map[string][]string{"lib.Open": {"TestA"}, "it.helper": {"TestSuite"}, "lib.Value": {"TestA", "TestB"}}
	if !maps.EqualFunc(found.Declarations, want, slices.Equal) {
		t.Errorf("declarations are used by %q, want %q", found.Declarations, want)
	}
	if _, err := g.report([]string{"lib.Gone"}); err == nil {
		t.Error("a declaration that does not exist was accepted")
	}
}

func TestACodeErrorIsReported(t *testing.T) {
	for name, source := range map[string]string{
		"syntax":  "package lib\n\nfunc {\n",
		"type":    "package lib\n\nvar x int = \"text\"\n",
		"missing": "package lib\n\nimport _ \"example.test/m/gone\"\n",
	} {
		t.Run(name, func(t *testing.T) {
			files := maps.Clone(module)
			files["lib/unused.go"] = source
			if _, err := load(write(t, files), []string{""}); err == nil || !strings.Contains(err.Error(), "unused.go") {
				t.Fatalf("got error %v, want one that names unused.go", err)
			}
		})
	}
}
