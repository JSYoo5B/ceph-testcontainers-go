package ceph

import (
	"regexp"
	"slices"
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

// imagePaths are the paths that the scripts read from the image or the kernel.
var imagePaths = []string{"/bin/sh", "/dev/null", "/dev/tc-osd-block", "/sys/dev/block"}

// absolutePath matches an absolute path wherever a shell word can start one,
// also as a parameter default such as ${CONF:-/tmp/x}. It does not match a
// path that follows a variable, as in $store_dir/store.db.
var absolutePath = regexp.MustCompile(`(?m)(?:^|[^\w/.}$])(/[A-Za-z][\w./-]*)`)

// unlistedPath returns the first absolute path of source that is neither in
// paths nor in imagePaths, or "".
func unlistedPath(source string, paths []string) string {
	listed := slices.Concat(paths, imagePaths)
	for _, found := range absolutePath.FindAllStringSubmatch(source, -1) {
		if !slices.ContainsFunc(listed, func(path string) bool { return found[1] == path || strings.HasPrefix(found[1], path+"/") }) {
			return found[1]
		}
	}
	return ""
}

// redirectScript moves the container paths of the named script below root. It
// fails when a listed path is not in the script, or when the script uses one
// that is not listed and would therefore reach the host.
func redirectScript(t testing.TB, name, source, root string) string {
	t.Helper()
	paths := scriptPaths[name]
	if len(paths) == 0 {
		t.Fatalf("no container paths are listed for script %s", name)
	}
	if path := unlistedPath(source, paths); path != "" {
		t.Fatalf("script %s uses %s, which the test does not redirect", name, path)
	}
	for _, path := range paths {
		if !strings.Contains(source, path) {
			t.Fatalf("script %s does not use %s any more", name, path)
		}
		source = strings.ReplaceAll(source, path, root+path)
	}
	return source
}

// The check reads the script's text only; nothing runs.
func TestUnlistedPathFindsEveryHostPathOfAScript(t *testing.T) {
	data, err := scripts.ReadFile("internal/scripts/mon.sh")
	if err != nil {
		t.Fatal(err)
	}
	if path := unlistedPath(string(data), scriptPaths["mon"]); path != "" {
		t.Fatalf("the unchanged script has the unlisted path %s", path)
	}
	for target, want := range map[string]string{
		`"${CONF:-/tmp/mon.conf}"`: "/tmp/mon.conf",
		`"${CONF-/tmp/mon.conf}"`:  "/tmp/mon.conf",
		`"${CONF:=/tmp/mon.conf}"`: "/tmp/mon.conf",
		`/tmp/mon.conf`:            "/tmp/mon.conf",
		`/mnt/mon.conf`:            "/mnt/mon.conf",
		`/etc/ceph-other/x`:        "/etc/ceph-other/x",
		`"$store_dir/mon.conf"`:    "",
		`"${CONF:-/etc/ceph/x}"`:   "",
	} {
		changed := mustReplaceOnce(t, string(data), "cat > /etc/ceph/ceph.conf <<", "cat > "+target+" <<")
		if got := unlistedPath(changed, scriptPaths["mon"]); got != want {
			t.Errorf("%s: found %q, want %q", target, got, want)
		}
	}
}
