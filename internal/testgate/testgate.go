// Package testgate holds the first statement of every test that needs more
// than a Go toolchain. The file name says which kind a test is, so a reader and
// CI find it without parsing Go:
//
//   - *_integration_test.go starts containers and calls Docker.
//   - *_manual_test.go also needs a prepared host or a long run, and calls Manual.
//   - every other *_test.go needs neither.
package testgate

import (
	"flag"
	"testing"
)

// Docker skips a test that starts containers when go test runs with -short.
//
//testdouble:shared-assertion
func Docker(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("starts containers; run without -short")
	}
}

// Manual skips a test that needs a prepared host (kernel modules, block
// devices, spare memory) or a long measurement, unless -run asks for tests by
// name. A plain go test of the package therefore leaves it out.
//
//testdouble:shared-assertion
func Manual(t *testing.T) {
	t.Helper()
	Docker(t)
	if run := flag.Lookup("test.run"); run == nil || run.Value.String() == "" {
		t.Skip("needs a prepared host or a long run; name it with -run")
	}
}
