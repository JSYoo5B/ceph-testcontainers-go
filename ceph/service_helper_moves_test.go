package ceph

import (
	"strings"
	"testing"
)

const modulePath = "github.com/JSYoo5B/ceph-testcontainers-go"

// moduleImports lists the packages of this module that the non-test files of
// dir import, by their path in the module.
func moduleImports(t *testing.T, dir string) []string {
	t.Helper()
	set := map[string]bool{}
	for _, file := range packageSource(t, dir).files {
		for _, spec := range file.Imports {
			if rest, ok := strings.CutPrefix(strings.Trim(spec.Path.Value, `"`), modulePath+"/"); ok {
				set[rest] = true
			}
		}
	}
	return sortedKeys(set)
}
