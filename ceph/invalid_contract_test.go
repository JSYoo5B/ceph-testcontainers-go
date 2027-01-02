package ceph

import (
	"errors"
	"go/ast"
	"path/filepath"
	"slices"
	"testing"
)

// The service packages classify a refused request through
// internal/servicehook.Invalid, which reaches the one construction in package
// ceph, newInvalid. None of them declares an invalid function of its own. The
// tests run without Docker.

// sharedInvalidPackages are the packages that refuse requests through
// servicehook.Invalid.
var sharedInvalidPackages = []string{
	"rbd", "cephfs", "rgw",
	"cephfs/subvolume", "cephfs/quiesce", "cephfs/internal/fsbase",
	"cephfs/session", "cephfs/snapschedule",
	"rgw/account", "rgw/placement", "rgw/notification", "rgw/internal/gwbase",
	"rbd/mirror", "cephfs/mirror",
}

// countInvalidCalls counts, in files, the calls of a bare invalid(...) and of
// servicehook.Invalid(...).
func countInvalidCalls(files map[string]*ast.File) (bare, shared int) {
	for _, file := range files {
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			switch fn := call.Fun.(type) {
			case *ast.Ident:
				if fn.Name == "invalid" {
					bare++
				}
			case *ast.SelectorExpr:
				if id, ok := fn.X.(*ast.Ident); ok && id.Name == "servicehook" && fn.Sel.Name == "Invalid" {
					shared++
				}
			}
			return true
		})
	}
	return bare, shared
}

func TestServicePackagesUseTheSharedInvalidConstruction(t *testing.T) {
	for _, dir := range sharedInvalidPackages {
		bare, shared := countInvalidCalls(packageSource(t, filepath.Join("..", filepath.FromSlash(dir))).files)
		if bare != 0 || shared == 0 {
			t.Errorf("%s: bare invalid calls = %d, want none; servicehook.Invalid calls = %d, want some", dir, bare, shared)
		}
	}
	// Negative control: the counter sees both shapes.
	bare, shared := countInvalidCalls(parseSnippet(t, "package p\nfunc f() { _ = invalid(nil); _ = servicehook.Invalid(nil) }"))
	if bare != 1 || shared != 1 {
		t.Fatalf("the counter missed a call shape: %d %d", bare, shared)
	}
}

// Every construction of a refused request matches ErrInvalidRequest and keeps
// its cause. The one of the service packages also refuses without a cause,
// while invalid passes nil on.
func TestInvalidConstructionsKeepTheKindAndTheCause(t *testing.T) {
	cause := errors.New("cause")
	for name, err := range map[string]error{
		"newInvalid":           newInvalid(cause),
		"serviceHooks.Invalid": serviceHooks{}.Invalid(cause),
		"invalid":              invalid(cause),
		"invalidRequest":       invalidRequest("refused: %w", cause),
	} {
		var operation *OperationError
		if !errors.Is(err, ErrInvalidRequest) || !errors.Is(err, cause) || !errors.As(err, &operation) || operation.Kind != ErrInvalidRequest {
			t.Errorf("%s = %#v, want an OperationError of ErrInvalidRequest with its cause", name, err)
		}
	}
	for name, err := range map[string]error{"newInvalid": newInvalid(nil), "serviceHooks.Invalid": serviceHooks{}.Invalid(nil)} {
		if !errors.Is(err, ErrInvalidRequest) || errors.Unwrap(err) != nil || err.Error() != ErrInvalidRequest.Error() {
			t.Errorf("%s(nil) = %#v, want a refusal without a cause", name, err)
		}
	}
	if err := invalid(nil); err != nil {
		t.Errorf("invalid(nil) = %v, want nil", err)
	}
}

func TestCoreDoesNotImportTheServiceContract(t *testing.T) {
	if slices.Contains(moduleImports(t, "."), "internal/servicehook") {
		t.Fatal("package ceph imports internal/servicehook; the contract is registered through internal/hookreg")
	}
}
