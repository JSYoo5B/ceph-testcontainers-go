package clusterutil_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
)

func TestWaitReadyGivesEveryStrategyTheWholeTimeout(t *testing.T) {
	const timeout = 10 * time.Minute
	clustertest.CheckReadyTimeout(t, timeout, 6,
		clusterutil.WaitReady(timeout, wait.ForExec([]string{"true"}), wait.ForLog("ready"), wait.ForHTTP("/").WithPort("80/tcp")),
		clusterutil.AlsoWaitReady(timeout, wait.ForListeningPort("80/tcp"), wait.ForFile("/ready"), wait.ForExec([]string{"true"})))
}

// The two testcontainers options end the whole wait after 60 seconds, so code
// outside tests names its bound through WaitReady, AlsoWaitReady or an option
// that takes a deadline.
func TestReadinessWaitsNameTheirBound(t *testing.T) {
	root := filepath.Join("..", "..")
	files := 0
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() && path != root && strings.HasPrefix(entry.Name(), ".") {
			return filepath.SkipDir
		}
		if entry.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		files++
		set := token.NewFileSet()
		parsed, err := parser.ParseFile(set, path, nil, 0)
		if err != nil {
			return err
		}
		ast.Inspect(parsed, func(node ast.Node) bool {
			selector, ok := node.(*ast.SelectorExpr)
			if ok && (selector.Sel.Name == "WithWaitStrategy" || selector.Sel.Name == "WithAdditionalWaitStrategy") {
				t.Errorf("%s: %s ends after 60 seconds; use clusterutil.WaitReady or AlsoWaitReady", set.Position(selector.Pos()), selector.Sel.Name)
			}
			return true
		})
		return nil
	})
	if err != nil || files == 0 {
		t.Fatalf("read %d source files: %v", files, err)
	}
}
