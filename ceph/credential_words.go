package ceph

import (
	"regexp"
	"slices"
	"strings"
)

var (
	// credentialOptionPrefix matches a credential command-line option, such
	// as "--secret-key", "--access_key" or "-password", followed by the
	// whitespace or "=" before its value. An option that only shares a
	// prefix ("--keyring", "--key-type") does not match.
	credentialOptionPrefix = regexp.MustCompile(`(?i)(?:^|\s)-{1,2}(?:access[-_]key|secret[-_]key|secret|key|password|passwd|token)(?:\s+|=)`)
	// quotedCredentialPrefix matches a credential name followed by "=" or
	// ":" and the opening quote of its value, as in an xtrace assignment
	// SECRET_KEY='a b' or a field "password": "a b". The shared redactor
	// masks such a value only up to its first space or quote.
	quotedCredentialPrefix = regexp.MustCompile(`(?i)(?:secret[-_]key|access[-_]key|private[-_]key|password|passwd|authorization|credential|signature|token|secret|key)["']?\s*[:=]\s*["']`)
)

// redactCredentialWords replaces the complete value of each credential
// argument or quoted credential field in line with [REDACTED]. A value is
// one shell word: single-quoted runs, double-quoted runs with backslash
// escapes, backslash-escaped characters and their concatenation, so the
// xtrace form 'a'\”b' and "a\" b" are masked whole. A value whose quote is
// not closed is masked to the end of the line.
func redactCredentialWords(line string) string {
	type span struct{ start, end int }
	var spans []span
	for _, prefix := range []*regexp.Regexp{credentialOptionPrefix, quotedCredentialPrefix} {
		for _, m := range prefix.FindAllStringIndex(line, -1) {
			start := m[1]
			if prefix == quotedCredentialPrefix {
				start-- // the opening quote belongs to the value
			}
			spans = append(spans, span{start, shellWordEnd(line, start)})
		}
	}
	if len(spans) == 0 {
		return line
	}
	// A value both prefixes found, or one inside another, is replaced once.
	slices.SortFunc(spans, func(a, b span) int { return a.start - b.start })
	var out strings.Builder
	written := 0
	for i := 0; i < len(spans); {
		start, end := spans[i].start, spans[i].end
		for i++; i < len(spans) && spans[i].start <= end; i++ {
			end = max(end, spans[i].end)
		}
		out.WriteString(line[written:start])
		out.WriteString("[REDACTED]")
		written = end
	}
	out.WriteString(line[written:])
	return out.String()
}

// shellWordEnd returns the end of the shell word that starts at start.
func shellWordEnd(line string, start int) int {
	i := start
	for i < len(line) {
		switch line[i] {
		case ' ', '\t', '\n', '\r':
			return i
		case '\\':
			i += 2
		case '\'':
			close := strings.IndexByte(line[i+1:], '\'')
			if close < 0 {
				return len(line)
			}
			i += close + 2
		case '"':
			i++
			for i < len(line) && line[i] != '"' {
				if line[i] == '\\' {
					i++
				}
				i++
			}
			if i >= len(line) {
				return len(line)
			}
			i++
		default:
			i++
		}
	}
	return min(i, len(line))
}
