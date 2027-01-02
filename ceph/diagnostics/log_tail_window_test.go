package diagnostics

import (
	"context"
	"io"
	"strconv"
	"strings"
	"testing"

	dockerclient "github.com/moby/moby/client"
)

// lastLines returns the last n lines of text. Every newline ends a line, and
// a nonempty rest without a newline is a line too.
func lastLines(text string, n int) string {
	lines := strings.SplitAfter(text, "\n")
	if lines[len(lines)-1] == "" {
		lines = lines[:len(lines)-1]
	}
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "")
}

// The diagnostic log is the tail that Docker returns for LogTail. Lines before
// that tail are missing without an error and without the truncation flag. The
// flag reports only bytes dropped to fit MaxOutputBytes.
func TestDiagnosticLogTailReportsOnlyDroppedBytes(t *testing.T) {
	const retained = "early\nnoise1\nnoise2\nnoise3\n"
	for _, tc := range []struct {
		name, retained string
		tail, maxBytes int
		want           string
		truncated      bool
	}{
		{"longer than the tail", retained, 3, 1 << 16, "noise1\nnoise2\nnoise3\n", false},
		{"longer than the tail without a final newline", "early\nn1\nn2\nn3", 3, 1 << 16, "n1\nn2\nn3", false},
		{"longer than the tail with CRLF", "early\r\nn1\r\nn2\r\nn3\r\n", 3, 1 << 16, "n1\r\nn2\r\nn3\r\n", false},
		{"longer than the tail with blank lines", "early\nn1\nn2\n\n", 3, 1 << 16, "n1\nn2\n\n", false},
		{"as long as the tail", "a\nb\nc\n", 3, 1 << 16, "a\nb\nc\n", false},
		{"shorter than the tail", retained, 100, 1 << 16, retained, false},
		{"shorter than the tail without a final newline", "a\nb", 3, 1 << 16, "a\nb", false},
		{"empty", "", 3, 1 << 16, "", false},
		{"more bytes than the limit", retained, 100, 8, "\nnoise3\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := diagnosticsUnitConfig(t)
			config.LogTail, config.MaxOutputBytes = tc.tail, tc.maxBytes
			docker := diagnosticsTestDocker{
				logs: func(_ context.Context, _ string, opts dockerclient.ContainerLogsOptions) (dockerclient.ContainerLogsResult, error) {
					lines, err := strconv.Atoi(opts.Tail)
					if err != nil {
						return nil, err
					}
					return io.NopCloser(strings.NewReader(lastLines(tc.retained, lines))), nil
				},
			}
			output, truncated, err := diagnosticLogs(t.Context(), docker, "owned", config)
			if err != nil || output != tc.want || truncated != tc.truncated {
				t.Fatalf("output %q, truncated %v, error %v; want %q, %v", output, truncated, err, tc.want, tc.truncated)
			}
		})
	}
}
