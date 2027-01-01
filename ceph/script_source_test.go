package ceph

import (
	"regexp"
	"strings"
	"testing"
)

// mustReplaceOnce replaces the one occurrence of old in source. It fails when old
// is missing or repeated: a script that changed would otherwise run with the
// part that the test meant to replace, such as a path of the host.
func mustReplaceOnce(t testing.TB, source, old, replacement string) string {
	t.Helper()
	if n := strings.Count(source, old); n != 1 {
		t.Fatalf("the script has %d occurrences of %q, want 1", n, old)
	}
	return strings.Replace(source, old, replacement, 1)
}

// scriptPaths are the container paths that each embedded shell script uses.
var scriptPaths = map[string][]string{
	"mon":      {"/etc/ceph", "/var/lib/ceph", "/var/run/ceph", "/tmp/monmap", "/tc/clock", userConfigPath},
	"mon-join": {"/etc/ceph", "/var/lib/ceph", "/var/run/ceph", "/tc/monmap", "/tc/clock"},
	"osd":      {"/etc/ceph", "/var/lib/ceph", "/var/run/ceph"},
}

// containerPath matches an absolute path below a directory that the scripts
// write to or that the module fills. It does not match a path that follows a
// variable, as in $store_dir/store.db.
var containerPath = regexp.MustCompile(`(?m)(?:^|[^\w/.}$-])(/(?:etc|var|tmp|tc|run|root|home|opt|srv)\b[^\s"';)]*)`)

// redirectScript moves the container paths of the named script below root. It
// fails when a listed path is not in the script, or when the script uses one
// that is not listed and would therefore reach the host.
func redirectScript(t testing.TB, name, source, root string) string {
	t.Helper()
	paths := scriptPaths[name]
	if len(paths) == 0 {
		t.Fatalf("no container paths are listed for script %s", name)
	}
	rest := source
	for _, path := range paths {
		if !strings.Contains(source, path) {
			t.Fatalf("script %s does not use %s any more", name, path)
		}
		source = strings.ReplaceAll(source, path, root+path)
		rest = strings.ReplaceAll(rest, path, "")
	}
	if found := containerPath.FindStringSubmatch(rest); found != nil {
		t.Fatalf("script %s uses %s, which the test does not redirect", name, found[1])
	}
	return source
}
