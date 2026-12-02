package ceph

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// These checks use real ordinary files and process locks. The explicit script
// substitution removes only tmpfs eligibility and relocates metadata; it tests
// the inode/tombstone protocol, not native filesystem capacity or Ceph behavior.
func TestFilesystemFillerOwnershipProtocol(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	program, err := scripts.ReadFile("internal/scripts/capacity.py")
	if err != nil {
		t.Fatal(err)
	}
	root, meta := t.TempDir(), t.TempDir()
	source := strings.Replace(string(program), "validate()\nif mode", "# tmpfs eligibility is covered by native integration\nif mode", 1)
	source = strings.Replace(source, "base = '/tmp/tc-capacity'", "base = "+strconv.Quote(meta), 1)
	script := filepath.Join(t.TempDir(), "protocol.py")
	if err := os.WriteFile(script, []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	const token = "00112233-4455-6677-8899-aabbccddeeff"
	run := func(mode string, wantOK bool) FilesystemExhaustionStatus {
		t.Helper()
		out, err := exec.Command(python, script, mode, root, token, "4096", "1", "4096").CombinedOutput()
		if (err == nil) != wantOK {
			t.Fatalf("%s: %s %v", mode, out, err)
		}
		var r FilesystemExhaustionStatus
		if wantOK {
			if err := json.Unmarshal(out, &r); err != nil {
				t.Fatal(err)
			}
		}
		return r
	}
	r := run("fill", true)
	if !r.Closed || r.Outcome != "unreached" || r.WrittenBytes != 4096 {
		t.Fatalf("budget: %+v", r)
	}
	run("fill", false)
	filler := filepath.Join(root, ".tc-fill-"+token)
	original := filepath.Join(root, "original")
	if err := os.Rename(filler, original); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filler, []byte("foreign"), 0o600); err != nil {
		t.Fatal(err)
	}
	run("release", false)
	if got, err := os.ReadFile(filler); err != nil || string(got) != "foreign" {
		t.Fatalf("foreign filler changed: %s %v", got, err)
	}
	if run("status", true).Released {
		t.Fatal("refused release reported success")
	}
	if err := os.Remove(filler); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(original, filler); err != nil {
		t.Fatal(err)
	}
	if !run("release", true).Released {
		t.Fatal("release incomplete")
	}
	run("release", true)
	run("fill", false)
	if _, err := os.Stat(filler); !os.IsNotExist(err) {
		t.Fatalf("late fill recreated file: %v", err)
	}
}

func TestFilesystemReleaseBeforeDelayedFill(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	program, err := scripts.ReadFile("internal/scripts/capacity.py")
	if err != nil {
		t.Fatal(err)
	}
	root, meta := t.TempDir(), t.TempDir()
	source := strings.Replace(string(program), "validate()\nif mode", "# isolated file protocol\nif mode", 1)
	source = strings.Replace(source, "base = '/tmp/tc-capacity'", "base = "+strconv.Quote(meta), 1)
	script := filepath.Join(t.TempDir(), "protocol.py")
	if err := os.WriteFile(script, []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	args := []string{script, "release", root, "11223344-5566-7788-9900-aabbccddeeff", "4096", "1", "4096"}
	if out, err := exec.Command(python, args...).CombinedOutput(); err != nil {
		t.Fatalf("release: %s %v", out, err)
	}
	args[1] = "fill"
	if out, err := exec.Command(python, args...).CombinedOutput(); err == nil {
		t.Fatalf("delayed fill admitted: %s", out)
	}
	entries, err := os.ReadDir(root)
	if err != nil || len(entries) != 0 {
		t.Fatalf("late allocation: %v %v", entries, err)
	}
}

// A real process holds the writer lock until its stdin closes. Release must
// retain ownership while that writer can still have an open descriptor.
func TestFilesystemReleaseRefusesActiveWriter(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	program, err := scripts.ReadFile("internal/scripts/capacity.py")
	if err != nil {
		t.Fatal(err)
	}
	root, meta := t.TempDir(), t.TempDir()
	source := strings.Replace(string(program), "validate()\nif mode", "# file protocol only\nif mode", 1)
	source = strings.Replace(source, "base = '/tmp/tc-capacity'", "base = "+strconv.Quote(meta), 1)
	script := filepath.Join(t.TempDir(), "protocol.py")
	if err := os.WriteFile(script, []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	const token = "22334455-6677-8899-aabb-ccddeeff0011"
	holderCtx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	holder := exec.CommandContext(holderCtx, python, "-u", "-c", `import fcntl, os, sys
f=open(sys.argv[1], 'a')
fcntl.flock(f, fcntl.LOCK_EX)
print('locked', flush=True)
sys.stdin.read()
`, filepath.Join(meta, token+".lock"))
	stdin, err := holder.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := holder.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := holder.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stdin.Close(); cancel(); _ = holder.Wait() }()
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || line != "locked\n" {
		t.Fatalf("lock barrier: %q %v", line, err)
	}
	args := []string{script, "release", root, token, "4096", "1", "4096"}
	if out, err := exec.Command(python, args...).CombinedOutput(); err == nil {
		t.Fatalf("release admitted active writer: %s", out)
	}
	if err := stdin.Close(); err != nil {
		t.Fatal(err)
	}
	if err := holder.Wait(); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command(python, args...).CombinedOutput(); err != nil {
		t.Fatalf("retry release: %s %v", out, err)
	}
}
