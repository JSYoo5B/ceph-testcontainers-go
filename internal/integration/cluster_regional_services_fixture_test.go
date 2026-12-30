package integration_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestRegionalGatewayProcess(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("no sh")
	}
	// Stand in for the image's radosgw and an unrelated file of the same name.
	bin := filepath.Clean(t.TempDir())
	gateway := filepath.Join(bin, "radosgw")
	other := filepath.Join(t.TempDir(), "radosgw")
	for _, path := range []string{gateway, other} {
		if err := os.WriteFile(path, nil, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name, comm, exe string
		wantOK          bool
	}{
		{"renamed task", "worker", gateway, true},
		{"same name but different executable", "radosgw", other, false},
		{"missing executable", "radosgw", "", false},
		{"missing comm", "", gateway, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			proc := t.TempDir()
			if tc.comm != "" {
				if err := os.WriteFile(filepath.Join(proc, "comm"), []byte(tc.comm+"\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if tc.exe != "" {
				if err := os.Symlink(tc.exe, filepath.Join(proc, "exe")); err != nil {
					t.Fatal(err)
				}
			}
			cmd := exec.CommandContext(t.Context(), sh, "-c", regionalGatewayProcess, "sh", proc)
			cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			out, err := cmd.CombinedOutput()
			if (err == nil) != tc.wantOK {
				t.Fatalf("process check returned %v, want success=%t, output %q", err, tc.wantOK, out)
			}
			if want := "comm=" + tc.comm + " exe=" + tc.exe + " radosgw=" + gateway; string(out) != want {
				t.Fatalf("process evidence %q, want %q", out, want)
			}
		})
	}
}
