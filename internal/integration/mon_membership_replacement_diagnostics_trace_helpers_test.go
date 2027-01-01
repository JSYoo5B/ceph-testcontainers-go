package integration_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"
)

// LineBytes is aligned with Lines. Redacted counts the bytes of the full
// redacted line after UTF-8 repair; Captured includes any marker.
type monReplacementTraceBytes struct {
	Redacted int `json:"redacted"`
	Captured int `json:"captured"`
}

const monReplacementTraceInputBytes = 8 << 20

// clipMonReplacementLine retains both ends of a redacted line under the old
// 512-byte budget, with an explicit omission. Every cut is a UTF-8 boundary.
func clipMonReplacementLine(line string) (string, bool) {
	if len(line) <= monReplacementTraceLineSize {
		return line, false
	}
	const omitted = " [...omitted...] "
	budget := monReplacementTraceLineSize - len(omitted)
	prefix := budget / 2
	for prefix > 0 && !utf8.RuneStart(line[prefix]) {
		prefix--
	}
	tail := len(line) - (budget - budget/2)
	for tail < len(line) && !utf8.RuneStart(line[tail]) {
		tail++
	}
	return line[:prefix] + omitted + line[tail:], true
}

// readMonReplacementLog reads the complete log, up to the input budget. On an
// error it returns the whole lines that it read before. The caller owns logs
// and closes it after this function. Closing on expiry releases a blocked
// stream read; the callback is joined before returning, so neither the
// collector nor a cancellation goroutine outlives its phase.
func readMonReplacementLog(ctx context.Context, logs io.ReadCloser) ([]byte, error) {
	closed := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = logs.Close()
		close(closed)
	})
	defer func() {
		if !stop() {
			<-closed
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// The extra byte shows that the stream holds more than the budget.
	text, err := io.ReadAll(io.LimitReader(logs, monReplacementTraceInputBytes+1))
	switch {
	case ctx.Err() != nil:
		err = ctx.Err()
	case err == nil && len(text) > monReplacementTraceInputBytes:
		err = fmt.Errorf("input exceeds %d bytes", monReplacementTraceInputBytes)
	}
	if err != nil {
		// A cut line may hold a part of a secret that no longer matches.
		text = text[:bytes.LastIndexByte(text, '\n')+1]
	}
	return text, err
}

// selectMonReplacementTrace keeps the newest lines about the MON client of a
// redacted log, each within its budget.
func selectMonReplacementTrace(redacted string, trace *monReplacementTrace) {
	for line := range strings.Lines(redacted) {
		line = strings.TrimRight(line, "\r\n")
		if !monReplacementTracePattern.MatchString(line) {
			continue
		}
		trace.Matched++
		if !utf8.ValidString(line) {
			trace.InvalidUTF8Lines++
			trace.Truncated = true
			line = strings.ToValidUTF8(line, "�")
		}
		trace.MatchedBytes += len(line)
		captured, clipped := clipMonReplacementLine(line)
		if clipped {
			trace.ClippedLines++
			trace.Truncated = true
		}
		if len(trace.Lines) == monReplacementTraceLines {
			trace.RetainedBytes -= len(trace.Lines[0])
			trace.Lines, trace.LineBytes = trace.Lines[1:], trace.LineBytes[1:]
			trace.DroppedLines++
			trace.Truncated = true
		}
		trace.Lines = append(trace.Lines, captured)
		trace.LineBytes = append(trace.LineBytes, monReplacementTraceBytes{Redacted: len(line), Captured: len(captured)})
		trace.RetainedBytes += len(captured)
	}
}
