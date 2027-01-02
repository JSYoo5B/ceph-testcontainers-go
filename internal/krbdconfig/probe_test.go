package krbdconfig

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// probe runs the formatter probe with only tools on PATH, each a program that
// succeeds. fs-format prints the help text.
func probe(t *testing.T, kind, mode, help string, tools []string) int {
	t.Helper()
	bin := t.TempDir()
	for _, tool := range tools {
		script := "#!/bin/sh\nexit 0\n"
		if tool == "fs-format" {
			script = "#!/bin/sh\necho '" + help + "'\n"
		}
		if err := os.WriteFile(filepath.Join(bin, tool), []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	grep, err := exec.LookPath("grep")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(grep, filepath.Join(bin, "grep")); err != nil {
		t.Fatal(err)
	}
	command := exec.CommandContext(t.Context(), "/bin/sh", "-c", FormatterProbe(kind, mode))
	command.Env = []string{"PATH=" + bin}
	err = command.Run()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		t.Fatal(err)
	}
	return command.ProcessState.ExitCode()
}

func TestFormatterProbeRequiresEveryTool(t *testing.T) {
	t.Parallel()
	const help = "MODE normal fail-before fail-after stall"
	for _, kind := range []string{"ext4", "xfs", "btrfs"} {
		for _, mode := range []string{"", "fail-before", "fail-after", "stall"} {
			tools := formatterTools(kind, mode)
			if code := probe(t, kind, mode, help, tools); code != 0 {
				t.Errorf("%s %q with every tool exited %d", kind, mode, code)
			}
			for i, missing := range tools {
				rest := append(append([]string{}, tools[:i]...), tools[i+1:]...)
				if code := probe(t, kind, mode, help, rest); code != FormatterMissing {
					t.Errorf("%s %q without %s exited %d, want %d", kind, mode, missing, code, FormatterMissing)
				}
			}
			if mode != "" {
				if code := probe(t, kind, mode, "MODE normal", tools); code != FormatterMissing {
					t.Errorf("%s with an fs-format without %s exited %d, want %d", kind, mode, code, FormatterMissing)
				}
			}
		}
	}
}
