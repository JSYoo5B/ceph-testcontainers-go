package finalize

import (
	"regexp"
	"strconv"
	"strings"
	"time"
)

// verificationLogKind is one log event kind and the pattern that finds it,
// nil for a kind that only a log envelope's severity gives.
type verificationLogKind struct {
	event   LogEvent
	pattern *regexp.Regexp
}

// verificationLogEvents lists the log event kinds. Assertion and fatal
// signatures are found by their own patterns anywhere in a line, since the
// daemon prints them outside the cluster log. The cluster log kinds are never
// found by a pattern: they come from the structural severity of a recognized
// log envelope (see parseVerificationEnvelope).
var verificationLogEvents = []verificationLogKind{
	{LogAssertion, regexp.MustCompile(`FAILED (ceph_)?assert|ceph_abort`)},
	{LogFatalSignal, regexp.MustCompile(`Caught signal`)},
	{LogClusterError, nil},
	{LogClusterSecurity, nil},
	{LogClusterWarning, nil},
}

// verificationEnvelope is the producer, channel and severity of a cluster
// log entry, parsed from the structure of the line and not from its message.
type verificationEnvelope struct {
	channel  string
	priority string
}

// Ceph log envelopes (Tentacle 20.2.4 and Reef 18.2.2):
//
//   - A daemon's own log of a cluster log entry (LogChannel::do_log with the
//     dout prefix of LogClient.cc, Log::_flush_logbuf):
//     "<stamp> <thread> <level> log_channel(<channel>) log [<PRIO>] : <msg>".
//   - A cluster log entry (operator<< of LogEntry, as the MON writes it with
//     mon_cluster_log_to_stderr, which LogMonitor::log_external prefixes
//     with the channel, and to its channel file):
//     "[<channel> ]<stamp> <name> (<rank>) <seq> : <channel> [<PRIO>] <msg>".
//
// PRIO is one of DBG, INF, SEC, WRN and ERR (operator<< of clog_type).
// Reef's fmt::formatter<LogEntry> can print the underlying clog_type
// instead (src/common/LogEntry.h and src/common/ostream_temp.h).
const clusterHeader = `^(?:([A-Za-z0-9_.-]+) )?(\S+) \S+ \(\S+\) \d+ : ([A-Za-z0-9_.-]+) `

var (
	daemonEnvelope     = regexp.MustCompile(`^(\S+) +[0-9a-f]+ +-?\d+ +log_channel\(([A-Za-z0-9_.-]+)\) log \[(DBG|INF|SEC|WRN|ERR)\] : `)
	clusterEnvelope    = regexp.MustCompile(clusterHeader + `(?:\[(DBG|INF|SEC|WRN|ERR)\]|([0-4]))(?: |$)`)
	numericClusterLine = regexp.MustCompile(clusterHeader + `[+-]?\d+(?: |$)`)
	// severityMarker finds a severity marker anywhere in a line. A line
	// that carries one without a supported envelope is not classified; it is
	// counted and reported as a gap.
	severityMarker = regexp.MustCompile(`\[(ERR|SEC|WRN)\]`)
)

// parseVerificationEnvelope returns the envelope at the start of a line, or
// false when the line has none of the supported forms. A cluster log line
// whose leading channel differs from its own channel is ambiguous and has no
// envelope.
func parseVerificationEnvelope(line string) (verificationEnvelope, bool) {
	if m := daemonEnvelope.FindStringSubmatch(line); m != nil && validCephStamp(m[1]) {
		return verificationEnvelope{channel: m[2], priority: m[3]}, true
	}
	if m := clusterEnvelope.FindStringSubmatch(line); m != nil && validCephStamp(m[2]) && (m[1] == "" || m[1] == m[3]) {
		priority := m[4]
		if m[5] != "" {
			priority = [...]string{"DBG", "INF", "SEC", "WRN", "ERR"}[m[5][0]-'0']
		}
		return verificationEnvelope{channel: m[3], priority: priority}, true
	}
	return verificationEnvelope{}, false
}

// cephStampShape is the stamp as the pinned producer writes it
// (log/LogClock.h append_time, and utime_t localtime for a LogEntry): a
// calendar date and time, three (coarse) or six fractional digits and a
// numeric timezone.
var cephStampShape = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.(\d{3}|\d{6})[+-]\d{4}$`)

// validCephStamp reports whether s has that shape and real calendar and
// clock values.
func validCephStamp(s string) bool {
	if !cephStampShape.MatchString(s) {
		return false
	}
	if _, err := time.Parse("2006-01-02T15:04:05.999999999-0700", s); err != nil {
		return false
	}
	// time.Parse accepts offset minutes of 60 and more, which strftime's %z
	// cannot print. Real offsets lie between -1200 and +1400.
	zone := s[len(s)-5:]
	hours, _ := strconv.Atoi(zone[1:3])
	minutes, _ := strconv.Atoi(zone[3:])
	return minutes < 60 && (zone[0] == '+' && hours <= 14 || zone[0] == '-' && hours <= 12)
}

// classifyVerificationLine returns the event kind of a log line ("" for no
// event). unclassified is true when the line carries a severity marker or
// numeric cluster priority without a supported envelope. The message never
// supplies the priority.
func classifyVerificationLine(line string) (kind LogEvent, unclassified bool) {
	envelope, hasEnvelope := parseVerificationEnvelope(line)
	for _, known := range verificationLogEvents {
		if known.pattern != nil && known.pattern.MatchString(line) {
			return known.event, false
		}
	}
	if !hasEnvelope {
		return "", severityMarker.MatchString(line) || (strings.Contains(line, " : ") && numericClusterLine.MatchString(line))
	}
	switch envelope.priority {
	case "ERR":
		kind = LogClusterError
	case "SEC":
		kind = LogClusterSecurity
	case "WRN":
		kind = LogClusterWarning
	}
	return kind, false
}
