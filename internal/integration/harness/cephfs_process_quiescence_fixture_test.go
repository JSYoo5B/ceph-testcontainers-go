package harness

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The probe must refuse a directory outside its list before it reaches Ceph.
// A cephfs module that only prints a marker shows how far the script came.
func TestCephFSOriginalProcessProbeAcceptsOnlyListedDirectories(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	const imported = "arguments accepted"
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "cephfs.py"), []byte("raise SystemExit('"+imported+"')\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	run := func(directory string, accepted ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), python, append([]string{"-c", CephFSOriginalProcessProbeScript, "fs", "prepare", directory, "snap"}, accepted...)...)
		cmd.Dir, cmd.Env = dir, append(os.Environ(), "PYTHONPATH="+dir)
		out, err := cmd.CombinedOutput()
		if err == nil {
			t.Fatalf("the probe went past the fake module: %s", out)
		}
		return string(out)
	}
	for _, directory := range []string{"/daemon-a", "/added"} {
		if out := run(directory, "/daemon-a", "/added"); !strings.Contains(out, imported) {
			t.Errorf("listed directory %s was refused: %s", directory, out)
		}
	}
	for name, accepted := range map[string][]string{"not listed": {"/daemon-a", "/added"}, "empty list": nil} {
		if out := run("/other", accepted...); !strings.Contains(out, "/other is not one of the accepted directories") || strings.Contains(out, imported) {
			t.Errorf("%s: want a refusal, got %s", name, out)
		}
	}
}
