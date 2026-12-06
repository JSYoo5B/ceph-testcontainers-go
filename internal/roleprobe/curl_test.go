package roleprobe

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestCurlLookupAndRequestShareMissingToolClassification(t *testing.T) {
	for _, present := range []bool{false, true} {
		bin := t.TempDir()
		if present {
			if err := os.WriteFile(filepath.Join(bin, "curl"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		// The stand-in executes no request; it isolates the lookup that both
		// call sites use, with no host curl allowed to hide the missing case.
		for _, argv := range [][]string{CurlArgv(), CurlArgv("curl")} {
			cmd := exec.CommandContext(t.Context(), "/bin/sh", argv[1:]...)
			cmd.Env = append(os.Environ(), "PATH="+bin)
			err := cmd.Run()
			code := 0
			if err != nil {
				code = cmd.ProcessState.ExitCode()
			}
			if MissingCurl(code) == present || present && err != nil {
				t.Fatalf("present=%t exit=%d err=%v", present, code, err)
			}
		}
	}
}
