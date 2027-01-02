package testgate_test

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

var (
	testFunc = regexp.MustCompile(`(?m)^func (Test\w+)\(\w+ \*testing\.T\) \{\n?(.*)$`)
	gates    = map[string]string{"_integration_test.go": "testgate.Docker(t)", "_manual_test.go": "testgate.Manual(t)"}
)

// CI finds tests by file name and go test -short skips them by their first
// statement. This keeps the two in step, so no test falls between them.
func TestFileNamesMatchGates(t *testing.T) {
	names := map[string]string{}
	err := filepath.WalkDir(filepath.Join("..", ".."), func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || !strings.HasSuffix(path, "_test.go") {
			return err
		}
		source, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		var gate string
		for suffix, call := range gates {
			if strings.HasSuffix(path, suffix) {
				gate = call
			}
		}
		if gate == "" {
			if entry.Name() != "testgate_test.go" && regexp.MustCompile(`(?m)^\ttestgate\.`).Match(source) {
				t.Errorf("%s calls testgate but its name says it needs no Docker", path)
			}
			return nil
		}
		for _, match := range testFunc.FindAllStringSubmatch(string(source), -1) {
			if strings.TrimSpace(match[2]) != gate {
				t.Errorf("%s: %s must start with %s", path, match[1], gate)
			}
			if other, taken := names[match[1]]; taken {
				t.Errorf("%s: %s is also in %s; CI selects tests by name", path, match[1], other)
			}
			names[match[1]] = path
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(names) == 0 {
		t.Fatal("found no gated test")
	}
}

// A file of integration tests that is named after unit tests holds some. Code
// that Docker tests call belongs in a _helpers_test.go file, where a reader
// looks for it.
func TestFixtureFilesHoldTests(t *testing.T) {
	holds := regexp.MustCompile(`(?m)^func (Test|Example|Fuzz)`)
	found := 0
	err := filepath.WalkDir(filepath.Join("..", "integration"), func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || !strings.HasSuffix(path, "_fixture_test.go") {
			return err
		}
		found++
		source, err := os.ReadFile(path)
		if err == nil && !holds.Match(source) {
			t.Errorf("%s holds no test; name it _helpers_test.go", path)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if found == 0 {
		t.Fatal("found no fixture test file")
	}
}
