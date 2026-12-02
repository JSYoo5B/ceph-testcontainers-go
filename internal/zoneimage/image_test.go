package zoneimage

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestCheckRequiresEveryExactRoleRow(t *testing.T) {
	for _, role := range []Role{Router, Agent} {
		var rows []string
		for _, tool := range tools(role) {
			rows = append(rows, tool+" 1")
		}
		good := strings.Join(rows, "\n")
		if err := Check(role, 0, []byte(good)); err != nil {
			t.Fatal(err)
		}
		for i := range rows {
			missing := slices.Clone(rows)
			missing[i] = strings.TrimSuffix(missing[i], "1") + "0"
			if !errors.Is(Check(role, 0, []byte(strings.Join(missing, "\n"))), ErrCapability) {
				t.Fatalf("%s missing %s accepted", role, tools(role)[i])
			}
		}
		for _, raw := range []string{strings.Join(rows[:3], "\n"), good + "\nextra 1", strings.Join(append(slices.Clone(rows[:3]), rows[0]), "\n"), strings.Replace(good, "sleep 1", "sleep unknown", 1), strings.Replace(good, "ip 1", "foreign 1", 1), strings.Replace(good, "sleep 1", "sleep 0", 1) + "\nextra 1"} {
			if err := Check(role, 0, []byte(raw)); err == nil || errors.Is(err, ErrCapability) {
				t.Fatalf("incomplete/invalid report became a verdict: %q %v", raw, err)
			}
		}
		for _, code := range []int{1, 2, 137, 143} {
			if err := Check(role, code, []byte(good)); err == nil || errors.Is(err, ErrCapability) {
				t.Fatalf("exit %d became a verdict: %v", code, err)
			}
		}
		for _, code := range []int{126, 127} {
			if !errors.Is(Check(role, code, nil), ErrCapability) {
				t.Fatalf("missing interpreter exit %d unclassified", code)
			}
		}
	}
	if Argv("foreign") != nil {
		t.Fatal("unknown role yielded a command")
	}
	if err := Check("foreign", 127, nil); err == nil || errors.Is(err, ErrCapability) {
		t.Fatal("unknown role became an image verdict")
	}
}

// This executes only the lookup script with temporary executable entries,
// without a Docker engine or any router/route mutation.
func TestArgvLooksUpEachRoleToolWithoutHostReads(t *testing.T) {
	shell, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("sh unavailable")
	}
	for _, role := range []Role{Router, Agent} {
		for _, missing := range append([]string{""}, tools(role)...) {
			t.Run(string(role)+"-missing-"+missing, func(t *testing.T) {
				dir := t.TempDir()
				for _, tool := range tools(role) {
					if tool != missing {
						if err := os.WriteFile(filepath.Join(dir, tool), []byte("unused"), 0700); err != nil {
							t.Fatal(err)
						}
					}
				}
				argv := Argv(role)
				cmd := exec.Command(shell, argv[1:]...)
				cmd.Env = []string{"PATH=" + dir}
				output, err := cmd.Output()
				if err != nil {
					t.Fatal(err)
				}
				checked := Check(role, 0, output)
				if (missing != "") != errors.Is(checked, ErrCapability) {
					t.Fatalf("missing=%q report=%q err=%v", missing, output, checked)
				}
			})
		}
	}
}
