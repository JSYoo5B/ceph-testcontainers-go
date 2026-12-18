package supervised

import (
	"bytes"
	"strings"
	"testing"
)

func TestHelperLine(t *testing.T) {
	r := Result{Stdout: []byte("diagnostic\n{}\n\n")}
	if line, err := r.HelperLine("probe"); err != nil || string(line) != "{}" {
		t.Fatalf("line=%q err=%v", line, err)
	}
	r.ExitCode = 2
	r.Stderr = append(bytes.Repeat([]byte("x"), 500), []byte("end\n")...)
	if line, err := r.HelperLine("probe"); line != nil || err == nil || err.Error() != "probe exited 2: "+strings.Repeat("x", 397)+"end" {
		t.Fatalf("line=%q err=%v", line, err)
	}
}
