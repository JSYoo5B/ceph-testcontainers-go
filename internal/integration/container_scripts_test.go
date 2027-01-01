package integration_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// maxInlinePython is the length, in lines, from which a Python program is a
// file that a check reads
// (docs/contributing/testing.md#python-and-shell-programs-in-containers).
const maxInlinePython = 60

// pythonLine matches a line that only Python code has: an import, a
// definition or a block that ends with a colon.
var pythonLine = regexp.MustCompile(`(?m)^\s*(import \w|from [\w.]+ import |(def|class) \w+.*:|(if|for|while|with|try|except)\b.*:\s*$)`)

// longPythonStrings returns the position of every raw string in the Go source
// that holds Python code of maxInlinePython lines or more.
func longPythonStrings(name string, source any) ([]string, error) {
	files := token.NewFileSet()
	file, err := parser.ParseFile(files, name, source, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	var found []string
	ast.Inspect(file, func(node ast.Node) bool {
		literal, ok := node.(*ast.BasicLit)
		if !ok || literal.Kind != token.STRING || literal.Value[0] != '`' {
			return true
		}
		text := strings.Trim(literal.Value, "`")
		// Go code of a source check has imports, too.
		if strings.Count(strings.TrimSuffix(text, "\n"), "\n")+1 >= maxInlinePython && !strings.HasPrefix(strings.TrimSpace(text), "package ") && pythonLine.MatchString(text) {
			found = append(found, files.Position(literal.Pos()).String())
		}
		return true
	})
	return found, nil
}

func TestLongPythonProgramsAreFiles(t *testing.T) {
	err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || filepath.Ext(path) != ".go" {
			return err
		}
		found, err := longPythonStrings(path, nil)
		for _, position := range found {
			t.Errorf("%s: a Python program of %d lines or more belongs in a file under scripts/ that go:embed reads", position, maxInlinePython)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestLongPythonStringsAreFound(t *testing.T) {
	source := func(first string, lines int) string {
		return "package p\n\nconst s = `" + first + strings.Repeat("\nx = 1", lines-1) + "\n`\n"
	}
	for name, tc := range map[string]struct {
		source string
		want   int
	}{
		"import":     {source("import json, sys", maxInlinePython), 1},
		"fragment":   {source("if phase == 'read':", maxInlinePython), 1},
		"short":      {source("import json, sys", maxInlinePython-1), 0},
		"Go source":  {source("package fake\nimport (", maxInlinePython), 0},
		"other text": {source("one", maxInlinePython), 0},
	} {
		found, err := longPythonStrings("p.go", tc.source)
		if err != nil || len(found) != tc.want {
			t.Errorf("%s: found %v, error %v, want %d", name, found, err, tc.want)
		}
	}
}
