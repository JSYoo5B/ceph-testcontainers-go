package ceph

import (
	"regexp"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidence"
)

// linuxErrnos maps the Linux errno values that Ceph's tools print as "(N)
// text" to their names and strerror texts. The container's errno values are
// Linux values whatever the platform of the test process.
var linuxErrnos = map[int][2]string{
	1: {"EPERM", "Operation not permitted"}, 2: {"ENOENT", "No such file or directory"},
	3: {"ESRCH", "No such process"}, 4: {"EINTR", "Interrupted system call"},
	5: {"EIO", "Input/output error"}, 6: {"ENXIO", "No such device or address"},
	7: {"E2BIG", "Argument list too long"}, 9: {"EBADF", "Bad file descriptor"},
	11: {"EAGAIN", "Resource temporarily unavailable"}, 12: {"ENOMEM", "Cannot allocate memory"},
	13: {"EACCES", "Permission denied"}, 16: {"EBUSY", "Device or resource busy"},
	17: {"EEXIST", "File exists"}, 18: {"EXDEV", "Invalid cross-device link"},
	19: {"ENODEV", "No such device"}, 20: {"ENOTDIR", "Not a directory"},
	21: {"EISDIR", "Is a directory"}, 22: {"EINVAL", "Invalid argument"},
	27: {"EFBIG", "File too large"}, 28: {"ENOSPC", "No space left on device"},
	30: {"EROFS", "Read-only file system"}, 34: {"ERANGE", "Numerical result out of range"},
	36: {"ENAMETOOLONG", "File name too long"}, 38: {"ENOSYS", "Function not implemented"},
	39: {"ENOTEMPTY", "Directory not empty"}, 61: {"ENODATA", "No data available"},
	62: {"ETIME", "Timer expired"}, 71: {"EPROTO", "Protocol error"},
	75: {"EOVERFLOW", "Value too large for defined data type"},
	95: {"EOPNOTSUPP", "Operation not supported"}, 103: {"ECONNABORTED", "Software caused connection abort"},
	104: {"ECONNRESET", "Connection reset by peer"}, 108: {"ESHUTDOWN", "Cannot send after transport endpoint shutdown"},
	110: {"ETIMEDOUT", "Connection timed out"}, 111: {"ECONNREFUSED", "Connection refused"},
	113: {"EHOSTUNREACH", "No route to host"}, 114: {"EALREADY", "Operation already in progress"},
	115: {"EINPROGRESS", "Operation now in progress"}, 116: {"ESTALE", "Stale file handle"},
	122: {"EDQUOT", "Disk quota exceeded"}, 125: {"ECANCELED", "Operation canceled"},
	126: {"ENOKEY", "Required key not available"}, 127: {"EKEYEXPIRED", "Key has expired"},
	129: {"EKEYREJECTED", "Key was rejected by service"},
}

var (
	// cephErrnoPattern matches the ceph CLI's "Error ENOENT: ..." lines,
	// which start with it.
	cephErrnoPattern = regexp.MustCompile(`^Error (E[A-Z0-9]+):`)
	// toolErrnoPattern matches "(2) No such file or directory" of rbd,
	// rados and radosgw-admin.
	toolErrnoPattern = regexp.MustCompile(`\((-?\d{1,3})\) ([A-Z][^()\n]*)`)
	// nativeKeyPatterns match a Cephx key, also a truncated one, the value
	// that Ceph's key parsers print as "val=...", and another padded base64
	// secret of at least 40 characters.
	nativeKeyPatterns = []*regexp.Regexp{
		regexp.MustCompile(`\bval=\S+`),
		regexp.MustCompile(`\bA[Qg][A-Za-z0-9+/]{14,}={0,2}`),
		regexp.MustCompile(`[A-Za-z0-9+/]{38,}={1,2}`),
	}
)

// knownErrno reports whether name is an errno of linuxErrnos.
func knownErrno(name string) bool {
	for _, errno := range linuxErrnos {
		if errno[0] == name {
			return true
		}
	}
	return false
}

// nativeFailure describes a command that exited nonzero from its error
// output, or from the last line of its standard output when it wrote no
// error output.
func nativeFailure(program string, exitCode int, stdout, stderr []byte) *NativeFailure {
	lines := nativeReasonLines(string(stderr))
	if len(lines) == 0 {
		lines = nativeReasonLines(string(stdout))
		if len(lines) > 1 {
			lines = lines[len(lines)-1:]
		}
	}
	failure := &NativeFailure{Program: program, ExitCode: exitCode, Reason: nativeReason(lines)}
	// The line that ends the command reports the errno; the lines before it
	// explain it.
	for i := len(lines) - 1; i >= 0 && failure.Errno == ""; i-- {
		failure.Errno = nativeErrno(lines[i])
	}
	return failure
}

// nativeErrno returns the errno that line reports, or "".
func nativeErrno(line string) string {
	if match := cephErrnoPattern.FindStringSubmatch(line); match != nil {
		if match[1] == "ENOTSUP" {
			return "EOPNOTSUPP"
		}
		if knownErrno(match[1]) {
			return match[1]
		}
	}
	// The tools print the errno last, after names of the request that can
	// look like one.
	matches := toolErrnoPattern.FindAllStringSubmatch(line, -1)
	for i := len(matches) - 1; i >= 0; i-- {
		code, _ := strconv.Atoi(strings.TrimPrefix(matches[i][1], "-"))
		if errno, ok := linuxErrnos[code]; ok && strings.HasPrefix(matches[i][2], errno[1]) {
			return errno[0]
		}
	}
	return ""
}

// cephLogLine matches the log lines of Ceph's tools, which start with a
// timestamp, a thread and a level.
var cephLogLine = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T[0-9:.]+[+-]\d{4} [0-9a-f]+ +-?\d+ `)

// nativeReasonLines returns the lines of output that explain a failure: its
// lines with text, without Ceph's log lines, or the last line when it has
// only those.
func nativeReasonLines(output string) []string {
	var lines []string
	last := ""
	for _, line := range strings.Split(output, "\n") {
		line = strings.TrimSpace(line)
		switch {
		case line == "":
		case cephLogLine.MatchString(line):
			last = line
		default:
			lines = append(lines, line)
		}
	}
	if len(lines) == 0 && last != "" {
		lines = []string{last}
	}
	return lines
}

// nativeReason redacts lines of native output, joins them and bounds the
// result.
func nativeReason(lines []string) string {
	redacted := make([]string, len(lines))
	for i, line := range lines {
		redacted[i] = redactNativeLine(line)
	}
	reason := strings.Join(redacted, "; ")
	if len(reason) > MaxNativeFailureReason {
		cut := MaxNativeFailureReason - len("...")
		for cut > 0 && !utf8.RuneStart(reason[cut]) {
			cut--
		}
		reason = reason[:cut] + "..."
	}
	return reason
}

// redactNativeLine returns one line of native output with keys, the
// complete values of credential arguments and quoted credential fields (see
// redactCredentialWords) and the secrets that diagnostics.Redact recognizes
// replaced, and control characters replaced with spaces.
func redactNativeLine(line string) string {
	line = redactCredentialWords(line)
	line = evidence.Redactor(nil)(line)
	line = evidence.KeyringPattern.ReplaceAllString(line, "key = [REDACTED]")
	for _, pattern := range nativeKeyPatterns {
		line = pattern.ReplaceAllString(line, "[REDACTED]")
	}
	return strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, strings.ToValidUTF8(line, "?"))
}
