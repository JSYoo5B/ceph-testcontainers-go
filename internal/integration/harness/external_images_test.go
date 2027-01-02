package harness

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

var (
	taggedImage = regexp.MustCompile(`^((?:[a-z0-9.-]+(?::[0-9]+)?/)?(?:[a-z0-9._-]+/)*[a-z0-9._-]+):([A-Za-z0-9_](?:[A-Za-z0-9._-]*[A-Za-z0-9_])?)$`)
	// versionTag is a tag that no daemon state, address or pgid looks like.
	versionTag = regexp.MustCompile(`^(?:latest|v?[0-9]+\.[0-9].*|v[0-9]+)$`)
	cephImage  = regexp.MustCompile(`^(?:ceph|quay\.io/ceph/ceph|ghcr\.io/jsyoo5b/ceph-testcontainers-(?:all|essential|client|cephfs|rbd-aux|rgw|mgr-modules)):`)
	// notPulled matches image IDs and the registries that no engine reaches: a
	// reserved name and the closed port 1.
	notPulled = regexp.MustCompile(`^(?:sha256:|(?:[a-z0-9-]+\.)*invalid/|localhost:1/)`)
)

// undeclaredImages returns the tagged images that a Go file names. A name
// without a registry, such as debian:bookworm-slim, looks like up:active, so
// it counts when its tag is a version, when the declaration has an image of
// that name, or where the code says that it is an image.
func undeclaredImages(t *testing.T, path string, source any) []string {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), path, source, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	declared := map[string]bool{}
	for _, entry := range externalImages {
		name, _, _ := strings.Cut(entry.image, ":")
		declared[name] = true
	}
	isImage := map[ast.Expr]bool{}
	mark := func(name, value ast.Expr) {
		if field, ok := name.(*ast.SelectorExpr); ok {
			name = field.Sel
		}
		if id, ok := name.(*ast.Ident); ok && strings.Contains(strings.ToLower(id.Name), "image") {
			isImage[value] = true
		}
	}
	var found []string
	ast.Inspect(file, func(node ast.Node) bool {
		switch node := node.(type) {
		case *ast.KeyValueExpr:
			mark(node.Key, node.Value)
		case *ast.ValueSpec:
			for i, value := range node.Values {
				if i < len(node.Names) {
					mark(node.Names[i], value)
				}
			}
		case *ast.AssignStmt:
			for i, value := range node.Rhs {
				if i < len(node.Lhs) {
					mark(node.Lhs[i], value)
				}
			}
		case *ast.CallExpr:
			if run, ok := node.Fun.(*ast.SelectorExpr); ok && run.Sel.Name == "Run" && len(node.Args) > 1 {
				isImage[node.Args[1]] = true
			}
		case *ast.BasicLit:
			if node.Kind != token.STRING {
				return true
			}
			text, err := strconv.Unquote(node.Value)
			if err != nil {
				t.Fatal(err)
			}
			match := taggedImage.FindStringSubmatch(text)
			if match == nil || cephImage.MatchString(text) || notPulled.MatchString(text) {
				return true
			}
			if strings.Contains(match[1], "/") || versionTag.MatchString(match[2]) || declared[match[1]] || isImage[node] {
				found = append(found, text)
			}
		}
		return true
	})
	return found
}

// isDeclaration reports whether path, relative to this package, is the
// declaration or this test, the two files that name images.
func isDeclaration(path string) bool {
	path, err := filepath.Rel(filepath.Join("..", "harness"), path)
	return err == nil && (path == "external_images.go" || path == "external_images_test.go")
}

func TestExternalImagesAreDeclared(t *testing.T) {
	t.Parallel()
	for _, root := range []string{"..", "../../../capture"} {
		err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() || !strings.HasSuffix(path, ".go") {
				return err
			}
			if isDeclaration(path) {
				return nil
			}
			for _, image := range undeclaredImages(t, path, nil) {
				t.Errorf("%s names the image %s: declare it in internal/integration/harness/external_images.go", path, image)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

func TestUndeclaredImagesAreFound(t *testing.T) {
	t.Parallel()
	for source, want := range map[string]bool{
		`const broker = "apache/kafka:4.4.0"`:                       true,
		`const broker = "localhost:5000/kafka:dev"`:                 true,
		`const shell = "busybox:1.37.0"`:                            true,
		`const shell = "debian:trixie"`:                             true,
		`const toolImage = "ubuntu:noble"`:                          true,
		`var request = Request{Image: "ubuntu:noble"}`:              true,
		`func f() { req.Image = "ubuntu:noble" }`:                   true,
		`func f() { config.request.HelperImage = "ubuntu:noble" }`:  true,
		`var c, err = testcontainers.Run(ctx, "ubuntu:noble")`:      true,
		`const helper = "ghcr.io/jsyoo5b/ceph-testcontainers-x:v1"`: true,
		`const ceph = "quay.io/ceph/ceph:v20.2.6"`:                  false,
		`const missingImage = "ceph-offline-missing.invalid/x:1"`:   false,
		`const imageID = "sha256:helper"`:                           false,
		`const state = "up:active"`:                                 false,
		`const address = "kafka:9092"`:                              false,
		`const target = "mds.fs0:0"`:                                false,
	} {
		if got := undeclaredImages(t, "x.go", "package x\n"+source); (len(got) == 1) != want {
			t.Errorf("%s: found %q, want an image: %t", source, got, want)
		}
	}
}

func TestOnlyTheDeclarationNamesImages(t *testing.T) {
	t.Parallel()
	for path, want := range map[string]bool{
		"../harness/external_images.go":               true,
		"../harness/external_images_test.go":          true,
		"../external_images.go":                       false,
		"../rgw/external_images_test.go":              false,
		"../../../capture/external_images_test.go":    false,
		"../../../capture/harness/external_images.go": false,
		"../harness/rgw_kms_integration_helpers.go":   false,
	} {
		if got := isDeclaration(filepath.FromSlash(path)); got != want {
			t.Errorf("%s holds the declaration: %t, want %t", path, got, want)
		}
	}
}

func TestReplaceableImage(t *testing.T) {
	t.Setenv("CEPH_TEST_VAULT_IMAGE", "")
	if got := VaultImage(t); got != vaultImage {
		t.Errorf("default Vault image: %s", got)
	}
	t.Setenv("CEPH_TEST_VAULT_IMAGE", "local/vault:dev")
	if got := VaultImage(t); got != "local/vault:dev" {
		t.Errorf("replaced Vault image: %s", got)
	}
}
