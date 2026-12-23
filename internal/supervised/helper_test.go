package supervised

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

func TestHelperLine(t *testing.T) {
	failure := func(program string, code int, _, stderr []byte) error {
		return fmt.Errorf("%s exited %d: %s", program, code, stderr)
	}
	r := Result{Stdout: []byte("diagnostic\n{}\n\n")}
	if line, err := r.HelperLine("probe", failure); err != nil || string(line) != "{}" {
		t.Fatalf("line=%q err=%v", line, err)
	}
	r.ExitCode = 2
	r.Stderr = append(bytes.Repeat([]byte("x"), 500), []byte("end\n")...)
	if line, err := r.HelperLine("probe", failure); line != nil || err == nil || err.Error() != "probe: python3 exited 2: "+strings.Repeat("x", 397)+"end" {
		t.Fatalf("line=%q err=%v", line, err)
	}
}
