package supervised

import (
	"bytes"
	"fmt"
)

// HelperLine returns the last stdout line of a successful script. The
// caller validates its schema and classifies controller-specific failures.
func (r Result) HelperLine(label string) ([]byte, error) {
	if r.ExitCode != 0 {
		tail := bytes.TrimSpace(r.Stderr)
		return nil, fmt.Errorf("%s exited %d: %s", label, r.ExitCode, tail[max(0, len(tail)-400):])
	}
	data := bytes.TrimSpace(r.Stdout)
	return data[bytes.LastIndexByte(data, '\n')+1:], nil
}
