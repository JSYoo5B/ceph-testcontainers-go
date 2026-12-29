package apiinventory_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func comparabilityModule(t *testing.T) (string, func(string, string)) {
	t.Helper()
	t.Setenv("GOWORK", "off")
	dir := t.TempDir()
	write := func(path, source string) {
		t.Helper()
		path = filepath.Join(dir, path)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(source), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	write("go.mod", "module example.org/test\n\ngo 1.26.0\n")
	return dir, write
}

func TestComparabilityChanges(t *testing.T) {
	dir, write := comparabilityModule(t)
	t.Setenv("GOFLAGS", "-tags=extra")
	var record string
	wantRecord := func(want string) {
		t.Helper()
		if record != "\n"+want {
			t.Fatalf("record = %q, want %q", record, "\n"+want)
		}
	}
	check := func(update bool, want string) {
		t.Helper()
		var got string
		var err error
		record, err = checkComparability(t.Context(), dir, record, update)
		if err != nil {
			got = err.Error()
		}
		if got != want {
			t.Fatalf("update=%t: got %q, want %q", update, got, want)
		}
	}

	const state = "package state\ntype Hidden struct{ value int }\n"
	write("internal/state/state.go", state)
	write("api/tagged.go", "//go:build extra\n\npackage api\ntype Tagged int\n")
	write("api/types.go", `package api
import "example.org/test/internal/state"
type Value struct{ field inner }
type Array [2]inner
type Pointer struct{ field *inner }
type Alias = Value
type Generic[T any] int
type GenericAlias[T any] = int
type Concrete = Generic[string]
type Constraint interface{ ~int }
type inner struct{ data state.Hidden }
`)
	write("api/container.go", "package api\ntype Container struct{ hook *int }\n")
	write("api/gain.go", "package api\ntype Existing []int\n")
	const initial = "api.Alias\napi.Array\napi.Concrete\napi.Container\napi.Pointer\napi.Value\n"
	check(true, "")
	wantRecord(initial)

	write("api/container.go", "package api\ntype Container struct{ hook func() }\n")
	check(false, "public types no longer comparable: api.Container")
	wantRecord(initial)
	check(true, "")
	const afterLoss = "api.Alias\napi.Array\napi.Concrete\napi.Pointer\napi.Value\n"
	wantRecord(afterLoss)
	check(false, "")

	// A transitive change reaches both value types and the alias, but
	// neither the pointer nor the internal dependency is a lost public type.
	write("internal/state/state.go", "package state\ntype Hidden struct{ value int; data []byte }\n")
	check(false, "public types no longer comparable: api.Alias, api.Array, api.Value")
	write("internal/state/state.go", state)

	write("api/gain.go", "package api\ntype Existing int\ntype Added int\n")
	check(false, "")
	wantRecord(afterLoss)
	check(true, "")
	write("api/gain.go", "package api\ntype Existing []int\ntype Added []int\n")
	check(false, "public types no longer comparable: api.Added, api.Existing")
}

func TestComparabilityRequiresCompleteBuild(t *testing.T) {
	dir, write := comparabilityModule(t)
	write("good/good.go", "package good\ntype Key int\ntype Added int\n")
	write("broken/broken.go", "package broken\ntype Value undefinedType\n")
	const record = "\ngood.Key\n"
	for _, update := range []bool{false, true} {
		got, err := checkComparability(t.Context(), dir, record, update)
		if err == nil || !strings.Contains(err.Error(), "undefinedType") {
			t.Fatalf("update=%t: want the type error, got %v", update, err)
		}
		if got != record {
			t.Fatalf("failed build changed the record: %q", got)
		}
	}
}
