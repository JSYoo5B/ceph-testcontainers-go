package finalize

import (
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidence"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidencehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
)

// VerificationConfig selects what Finalization.Verify checks after the test:
// the log lines in an engine-clock interval and the crash identities newly
// visible since the activation directory reads, each against its own
// expectations. Zero fields select a two
// minute timeout for the activation and for each evaluation (at most five),
// 20 seconds per Docker operation (at most one minute), 32 MiB of log stream
// per container (at most 256 MiB) and 256 retained findings per check (at
// most 4096). Name is one line of at most 128 bytes, Logs and Crashes take at
// most 256 expectations each, and AdditionalContainers and RedactValues have
// the limits of diagnostics.Config (64 containers, 128 values of at most 4096
// bytes).
//
// Verify keeps its own copy of Logs, Crashes, AdditionalContainers and
// RedactValues, so changing or reusing those slices after Verify changes
// neither the expectations, the selected targets nor the masked values; the
// containers that the targets name are still the caller's.
type VerificationConfig struct {
	// Name labels the verification, its check and its report. Empty selects
	// "post-test". Names are unique within one Finalization.
	Name string
	// Logs and Crashes are the expected events. A log expectation never
	// matches a crash, nor a crash expectation a log line. Each event counts
	// only toward the first matching expectation in slice order with room
	// under MaxCount. Put required expectations before broad allowances.
	// Verification rejects an unlimited optional rule that provably covers
	// a later required rule by the criteria and pattern checks described on LogExpectation.
	Logs    []LogExpectation
	Crashes []CrashExpectation

	Timeout          time.Duration
	OperationTimeout time.Duration
	MaxLogBytes      int64
	MaxFindings      int
	// AdditionalContainers are caller-owned daemon containers, such as
	// mirror daemons, that are verified like the cluster's own. Verification
	// never adopts them.
	AdditionalContainers []diagnostics.Target
	// RedactValues removes additional opaque secrets from the report and
	// the archived lines. Each value must be one line: log lines are masked
	// one at a time, so a value with a line break could never match and its
	// parts would stay readable on consecutive lines. Such a value is
	// refused.
	RedactValues []string
	// ArchiveLogs keeps every line of the window that the log check reads,
	// events or not, redacted and in the order received (an entry split by
	// daemon lines as restored, see LogEvent), and the failure
	// archive writes them next to the report. They have the log check's
	// coverage: its gaps (a restarted, removed or rotating source, the
	// MaxLogBytes limit, a cut stream) apply to them as well.
	ArchiveLogs bool
}

// LogEvent is the kind of a log line that verification evaluates. Lines of
// no kind are not events. Cluster log entries use these envelopes:
//
//	<stamp> <thread> <level> log_channel(<channel>) log [<PRIO>] : <message>
//	[<channel> ]<stamp> <name> (<rank>) <seq> : <channel> [<PRIO>] <message>
//
// In the second form the optional leading channel must equal the entry's channel.
// PRIO is DBG, INF, SEC, WRN or ERR. The MON can also print the priority
// as a bare number (0, 1, 2, 3 or 4 respectively) in the second form.
// The stamp is a calendar date and time
// (YYYY-MM-DDThh:mm:ss) with three or six fractional digits and a numeric
// timezone (±hhmm). The parser accepts offset hours up to 12 west or 14 east
// and offset minutes from 00 to 59.
//
// A MON writes the second form to its standard error in pieces, and its own
// daemon lines can land between the pieces of the header, so one entry can
// be split over several lines. Such an entry is restored, on the standard
// error of a MON only (a MON's whole output with a TTY), before it is
// classified: a line that ends with a whole daemon line after a head, and the
// line after one or more of them, are joined into the entry when every split
// lies in the entry's header. The daemon lines are read on their own. A split
// inside a message is not restored, since a message can quote any text.
// A line with a log envelope of its own is a record and is never joined as
// the rest of an entry.
type LogEvent string

const (
	// LogAssertion is a failed Ceph assertion or abort ("FAILED ceph_assert",
	// "ceph_abort").
	LogAssertion LogEvent = "assertion"
	// LogFatalSignal is a daemon's report of a fatal signal ("Caught
	// signal").
	LogFatalSignal LogEvent = "fatal-signal"
	// LogClusterError, LogClusterSecurity and LogClusterWarning are cluster
	// log entries of level ERR, SEC and WRN, which every daemon writes to
	// its output and the MON writes again as the cluster log. The level is
	// the one of the entry's own log envelope (see LogExpectation.Pattern);
	// a marker in the message of a lower level entry makes no event, and a
	// line with a marker but no recognized envelope is a gap, not an event.
	// The entry's channel (such as cluster or audit) does not select the
	// kind: a level ERR, SEC or WRN entry of any channel is an event.
	LogClusterError    LogEvent = "cluster-error"
	LogClusterSecurity LogEvent = "cluster-security"
	LogClusterWarning  LogEvent = "cluster-warning"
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
// event) and its envelope when it has one. unclassified is true when the line
// carries a severity marker or numeric cluster priority without a supported
// envelope. The message never supplies the priority.
func classifyVerificationLine(line string) (kind LogEvent, envelope verificationEnvelope, hasEnvelope, unclassified bool) {
	envelope, hasEnvelope = parseVerificationEnvelope(line)
	for _, known := range verificationLogEvents {
		if known.pattern != nil && known.pattern.MatchString(line) {
			return known.event, envelope, hasEnvelope, false
		}
	}
	if !hasEnvelope {
		return "", envelope, false, severityMarker.MatchString(line) || (strings.Contains(line, " : ") && numericClusterLine.MatchString(line))
	}
	switch envelope.priority {
	case "ERR":
		kind = LogClusterError
	case "SEC":
		kind = LogClusterSecurity
	case "WRN":
		kind = LogClusterWarning
	}
	return kind, envelope, true, false
}

// LogExpectation permits, or with Required requires, log events that match
// all of its non-empty criteria. Pattern is required.
// An earlier unlimited optional expectation hides a required one when
// each specified filter also appears on the required expectation and its
// pattern is identical or matches the required pattern's literal prefix
// without boundary assertions. Validation checks these cases, not general
// regular expression containment.
type LogExpectation struct {
	// Name identifies the expectation in the report.
	Name string
	// Required makes the expectation fail the verification unless at least
	// MinCount events (at least one) match it. Without Required, MinCount
	// must be zero.
	Required bool
	MinCount int
	// MaxCount limits how many events it permits; zero is no limit. Further
	// events go on to the next expectations and are unexpected when none
	// permits them.
	MaxCount int
	// Daemon is the source as the report names it, such as "osd.0".
	Daemon string
	// Event is the kind of line.
	Event LogEvent
	// Pattern is a regular expression (RE2 syntax), searched unanchored in
	// the whole redacted line without its Docker timestamp, including the log
	// envelope; anchor it with ^ and $ to require a full match. Event, not Pattern, selects the structural kind.
	Pattern string
}

// CrashExpectation permits, or with Required requires, crash identities newly
// visible in the evaluation directory reads, compared with activation. Their
// metadata timestamps are not filtered by VerificationWindow. A required match
// proves observed new metadata, not occurrence inside the log interval. All
// non-empty criteria must match; at least one of Daemon, Process and Signature
// is required. The order and shadowing checks of LogExpectation apply,
// with Process in place of Event and Signature in place of Pattern. An
// omitted Signature covers every signature, including missing metadata.
type CrashExpectation struct {
	Name     string
	Required bool
	MinCount int
	MaxCount int
	// Daemon is the source whose crash directory held the crash, such as
	// "osd.0".
	Daemon string
	// Process is the crashed process, such as "ceph-osd".
	Process string
	// Signature is a regular expression (RE2 syntax) that must match one
	// line of the crash's stack_sig, assert_condition, assert_func,
	// assert_msg or backtrace fields.
	Signature string
}

// VerificationOutcome is the result of one check or of a whole
// verification.
type VerificationOutcome string

const (
	// VerificationClean means that no unexpected event was observed and
	// every required expectation was satisfied within the reported sources
	// and window, all of which were observed.
	VerificationClean VerificationOutcome = "clean"
	// VerificationUnexpected means that an observed event was not permitted
	// or that a required expectation was not satisfied.
	VerificationUnexpected VerificationOutcome = "unexpected"
	// VerificationIncomplete means that no unexpected event was found, but a
	// requested observation could not be completed; Gaps say which.
	VerificationIncomplete VerificationOutcome = "incomplete"
)

// VerificationReport is the JSON-serializable result of one evaluation.
// Outcome is unexpected when a check is, else incomplete when a check is,
// else clean.
type VerificationReport struct {
	SchemaVersion int                 `json:"schema_version"`
	Name          string              `json:"name"`
	Cluster       string              `json:"cluster"`
	Outcome       VerificationOutcome `json:"outcome"`
	Window        VerificationWindow  `json:"window"`
	// Images are the cluster's role images; a daemon started with DaemonOptions.WithImage
	// is not reflected.
	Images  ceph.ImageSet        `json:"images"`
	Sources []VerificationSource `json:"sources"`
	Logs    VerificationCheck    `json:"logs"`
	Crashes VerificationCheck    `json:"crashes"`
	// LogExpectations and CrashExpectations are the effective policy.
	LogExpectations   []LogExpectation   `json:"log_expectations"`
	CrashExpectations []CrashExpectation `json:"crash_expectations"`
	Notes             []string           `json:"notes"`

	// logLines are the lines that ArchiveLogs keeps for the archive.
	logLines    []verificationLogLine
	archiveLogs bool
}

// verificationLogLine is one line of the window as the failure archive keeps
// it with ArchiveLogs: its source, the stream, Docker's timestamp and the
// redacted line without that timestamp.
type verificationLogLine struct {
	Source      string `json:"source"`
	ContainerID string `json:"container_id,omitempty"`
	Stream      string `json:"stream"`
	Time        string `json:"time"`
	Text        string `json:"text"`
	// Truncated marks a line whose rest was not read: one longer than 64
	// KiB, or the last line of a stream that MaxLogBytes or an error ended.
	Truncated bool `json:"truncated,omitempty"`
}

// VerificationWindow is the log interval on the Docker engine's clock.
// StartedAt is sampled after the activation crash-directory reads; EndedAt
// before the evaluation reads. Crash selection instead compares directory
// identities across those reads, including records becoming visible in either
// gap around these samples. Metadata timestamps are not an engine-clock bound.
// Phase is "test": finalization cleanups and termination follow evaluation.
type VerificationWindow struct {
	Phase     string    `json:"phase"`
	StartedAt time.Time `json:"started_at"`
	// EndedAt is zero when the engine's clock could not be read.
	EndedAt     time.Time `json:"ended_at"`
	EvaluatedAt time.Time `json:"evaluated_at"`
}

// VerificationSource is one container generation that was selected at
// activation. StartedAt and RestartCount identify the generation.
type VerificationSource struct {
	Source       string `json:"source"`
	Role         string `json:"role"`
	Name         string `json:"name"`
	ContainerID  string `json:"container_id,omitempty"`
	ImageID      string `json:"image_id,omitempty"`
	StartedAt    string `json:"started_at,omitempty"`
	RestartCount int    `json:"restart_count"`
	State        string `json:"state,omitempty"`
	LogDriver    string `json:"log_driver,omitempty"`
	// LogBytes counts the log stream bytes read in the window.
	LogBytes int64 `json:"log_bytes"`
	// LogLines counts the lines of the window read from the stream, events
	// or not.
	LogLines int `json:"log_lines"`
	// BaselineCrashes are the crash IDs that were present at activation.
	BaselineCrashes []string `json:"baseline_crashes"`
}

// VerificationCheck is the result of the log or the crash check. Findings
// keep the unexpected events first and then the permitted ones, up to
// MaxFindings; OmittedFindings counts the rest. Permitted and Unexpected
// count all of them.
type VerificationCheck struct {
	Outcome         VerificationOutcome   `json:"outcome"`
	Permitted       int                   `json:"permitted"`
	Unexpected      int                   `json:"unexpected"`
	Findings        []VerificationFinding `json:"findings"`
	OmittedFindings int                   `json:"omitted_findings"`
	Expectations    []ExpectationResult   `json:"expectations"`
	Gaps            []VerificationGap     `json:"gaps"`
}

// VerificationFinding is one evaluated event. Expectation names the
// expectation that permitted it; it is empty for an unexpected event.
type VerificationFinding struct {
	Source      string `json:"source"`
	ContainerID string `json:"container_id,omitempty"`
	// Event is a LogEvent, or "crash".
	Event string `json:"event"`
	Time  string `json:"time,omitempty"`
	// Text is the redacted line, or a summary of the crash, at most 1 KiB.
	Text        string `json:"text"`
	Truncated   bool   `json:"truncated,omitempty"`
	CrashID     string `json:"crash_id,omitempty"`
	Expectation string `json:"expectation,omitempty"`
}

// ExpectationResult is how many events one expectation matched.
type ExpectationResult struct {
	Name      string `json:"name"`
	Required  bool   `json:"required"`
	MinCount  int    `json:"min_count"`
	MaxCount  int    `json:"max_count"`
	Matched   int    `json:"matched"`
	Satisfied bool   `json:"satisfied"`
}

// VerificationGap is an observation that could not be completed.
type VerificationGap struct {
	Source string `json:"source,omitempty"`
	Reason string `json:"reason"`
}

// Verification is one activated post-test verification of a dedicated
// cluster. It keeps the baseline that its activation recorded.
type Verification struct {
	verificationLabel
	name    string
	config  VerificationConfig
	logs    []*verificationRule
	crashes []*verificationRule
	cluster string
	images  ceph.ImageSet

	// The cluster's operations, replaced in tests.
	//testdouble:wired-operation
	snapshot func(context.Context) (evidence.Snapshot[diagnostics.Target], error)
	//testdouble:wired-operation
	docker func(context.Context) (verificationDocker, func(), error)
	//testdouble:wired-operation
	now func() time.Time

	mu       sync.Mutex
	baseline *verificationBaseline
	// knownSecrets retains every value observed by serialized evaluations.
	knownSecrets []string
	// evaluating admits one evaluation at a time, since evaluations count
	// matches in the shared rules; waiting for it is bounded by the
	// evaluation's own timeout and context.
	evaluating chan struct{}
	// Under mu, either the registered check starts first or Finish publishes
	// the result that the check waits for. Only Finish settles an early window.
	checking bool
	finished *verificationResult
}

// Promote Format to both values and pointers without copying the handle.
type verificationLabel struct{}

// Format prints only the handle type to keep redaction secrets out of logs.
func (verificationLabel) Format(f fmt.State, _ rune) { _, _ = io.WriteString(f, "Verification") }

const (
	defaultVerificationName = "post-test"
	maxVerificationRules    = 256
	maxFindingText          = 1024
)

type verificationRule struct {
	name            string
	required        bool
	minCount, max   int
	daemon, process string
	event           LogEvent
	pattern         *regexp.Regexp
	matched         int
}

func normalizeVerificationConfig(config VerificationConfig) (VerificationConfig, []*verificationRule, []*verificationRule, error) {
	config = verificationDefaults(config)
	// The verification owns its configuration's slices from here on; the
	// targets' containers stay the caller's handles.
	config.Logs, config.Crashes = slices.Clone(config.Logs), slices.Clone(config.Crashes)
	config.AdditionalContainers, config.RedactValues = slices.Clone(config.AdditionalContainers), slices.Clone(config.RedactValues)
	fail := func(err error) (VerificationConfig, []*verificationRule, []*verificationRule, error) {
		return config, nil, nil, invalid(fmt.Errorf("verification: %v", err))
	}
	if err := checkVerificationBounds(config); err != nil {
		return fail(err)
	}
	rules := verificationRuleSet{names: map[string]bool{}}
	var logs, crashes []*verificationRule
	for _, expectation := range config.Logs {
		r, err := rules.log(expectation)
		if err != nil {
			return fail(err)
		}
		logs = append(logs, r)
	}
	for _, expectation := range config.Crashes {
		r, err := rules.crash(expectation)
		if err != nil {
			return fail(err)
		}
		crashes = append(crashes, r)
	}
	for _, rules := range [][]*verificationRule{logs, crashes} {
		for i, need := range rules {
			if !need.required {
				continue
			}
			for _, earlier := range rules[:i] {
				if !earlier.required && earlier.max == 0 && earlier.covers(need) {
					return fail(fmt.Errorf("required expectation %q is unreachable after unlimited optional expectation %q", need.name, earlier.name))
				}
			}
		}
	}
	return config, logs, crashes, nil
}

// covers proves that every event matching need also matches r.
func (r *verificationRule) covers(need *verificationRule) bool {
	if (r.daemon != "" && r.daemon != need.daemon) ||
		(r.event != "" && r.event != need.event) ||
		(r.process != "" && r.process != need.process) {
		return false
	}
	if r.pattern == nil {
		return true
	}
	// Even .* needs a signature line to match a crash.
	if need.pattern == nil {
		return false
	}
	pattern := r.pattern.String()
	if pattern == need.pattern.String() {
		return true
	}
	// A match inside a mandatory substring survives surrounding text
	// unless it depends on an anchor or a word boundary.
	if strings.ContainsAny(pattern, "^$") || strings.Contains(pattern, "\\A") || strings.Contains(pattern, "\\z") ||
		strings.Contains(pattern, "\\b") || strings.Contains(pattern, "\\B") {
		return false
	}
	prefix, _ := need.pattern.LiteralPrefix()
	return r.pattern.MatchString(prefix)
}

// verificationDefaults fills the zero fields of config.
func verificationDefaults(config VerificationConfig) VerificationConfig {
	if config.Name == "" {
		config.Name = defaultVerificationName
	}
	if config.Timeout == 0 {
		config.Timeout = 2 * time.Minute
	}
	if config.OperationTimeout == 0 {
		config.OperationTimeout = 20 * time.Second
	}
	if config.MaxLogBytes == 0 {
		config.MaxLogBytes = 32 << 20
	}
	if config.MaxFindings == 0 {
		config.MaxFindings = 256
	}
	return config
}

// checkVerificationBounds refuses a name, timeout, limit, container
// description or redaction value outside its range, and a redaction value
// with a line break, which the line-by-line masking of log lines cannot
// match.
func checkVerificationBounds(config VerificationConfig) error {
	switch {
	case !shortControlFreeLine(config.Name):
		return errors.New("name must be one line of at most 128 bytes")
	case config.Timeout < 0 || config.Timeout > 5*time.Minute || config.OperationTimeout < 0 || config.OperationTimeout > time.Minute:
		return errors.New("timeouts out of range")
	case config.MaxLogBytes < 1 || config.MaxLogBytes > 256<<20 || config.MaxFindings < 1 || config.MaxFindings > 4096:
		return errors.New("limits out of range")
	case len(config.Logs) > maxVerificationRules || len(config.Crashes) > maxVerificationRules:
		return fmt.Errorf("more than %d expectations of one kind", maxVerificationRules)
	case slices.ContainsFunc(config.RedactValues, func(value string) bool { return strings.ContainsAny(value, "\r\n") }):
		return errors.New("redaction value must be one line; log lines are masked one at a time")
	}
	return evidence.CheckCollectionInputs(config.AdditionalContainers, config.RedactValues)
}

// verificationRuleSet compiles the expectations of one configuration; names
// holds the expectation names already used, across both kinds.
type verificationRuleSet struct {
	names map[string]bool
}

// log compiles a log expectation, which needs a pattern and a known event.
func (set verificationRuleSet) log(expectation LogExpectation) (*verificationRule, error) {
	r, err := set.rule("log", expectation.Name, expectation.Required, expectation.MinCount, expectation.MaxCount, expectation.Daemon, expectation.Pattern)
	if err != nil {
		return nil, err
	}
	if expectation.Pattern == "" {
		return nil, fmt.Errorf("log expectation %q has no pattern", expectation.Name)
	}
	if expectation.Event != "" && !slices.ContainsFunc(verificationLogEvents, func(known verificationLogKind) bool {
		return known.event == expectation.Event
	}) {
		return nil, fmt.Errorf("log expectation %q has unknown event %q", expectation.Name, expectation.Event)
	}
	r.event = expectation.Event
	return r, nil
}

// crash compiles a crash expectation, which needs a daemon, a process or a
// signature.
func (set verificationRuleSet) crash(expectation CrashExpectation) (*verificationRule, error) {
	r, err := set.rule("crash", expectation.Name, expectation.Required, expectation.MinCount, expectation.MaxCount, expectation.Daemon, expectation.Signature)
	if err != nil {
		return nil, err
	}
	if !shortControlFreeLine(expectation.Process) {
		return nil, fmt.Errorf("crash expectation %q has an invalid process", expectation.Name)
	}
	if expectation.Daemon == "" && expectation.Process == "" && expectation.Signature == "" {
		return nil, fmt.Errorf("crash expectation %q needs a daemon, a process or a signature", expectation.Name)
	}
	r.process = expectation.Process
	return r, nil
}

// rule checks and compiles the criteria common to both kinds and claims the
// name.
func (set verificationRuleSet) rule(kind, name string, required bool, minCount, maxCount int, daemon, pattern string) (*verificationRule, error) {
	switch {
	case !shortControlFreeLine(name) || name == "":
		return nil, fmt.Errorf("%s expectation name must be one non-empty line of at most 128 bytes", kind)
	case set.names[name]:
		return nil, fmt.Errorf("expectation name %q is used twice", name)
	case minCount < 0 || maxCount < 0:
		return nil, fmt.Errorf("expectation %q has a negative count", name)
	case !required && minCount != 0:
		return nil, fmt.Errorf("expectation %q sets MinCount without Required", name)
	case !shortControlFreeLine(daemon) || len(pattern) > 1024:
		return nil, fmt.Errorf("expectation %q has an invalid criterion", name)
	}
	set.names[name] = true
	if required && minCount == 0 {
		minCount = 1
	}
	if maxCount != 0 && minCount > maxCount {
		return nil, fmt.Errorf("expectation %q requires more events than it permits", name)
	}
	r := &verificationRule{name: name, required: required, minCount: minCount, max: maxCount, daemon: daemon}
	if pattern != "" {
		compiled, err := regexp.Compile(pattern)
		if err != nil {
			return nil, fmt.Errorf("expectation %q: %w", name, err)
		}
		r.pattern = compiled
	}
	return r, nil
}

// shortControlFreeLine reports whether s is one line of at most 128 bytes
// without control characters, the bound of every name and criterion that a
// verification reports.
func shortControlFreeLine(s string) bool {
	return len(s) <= 128 && !strings.ContainsFunc(s, func(r rune) bool { return r < 0x20 || r == 0x7f })
}

// Verify activates a post-test verification of the cluster and adds a check
// that evaluates it, so that a verification that is not clean fails the
// test and, with Config.Archive, triggers the failure archive
// before any cleanup. Activation records the baseline: the selected
// container generations (the cluster's daemon containers and
// config.AdditionalContainers), the crash IDs already in their crash
// directories, and the start of the window on the Docker engine's clock.
// It returns an error when the configuration is invalid, when the engine
// cannot be reached or after finalization has started.
//
// The check fails the test both for an unexpected and for an incomplete
// verification. It never changes the cluster: it restarts, archives and
// removes nothing, and a failure never skips the cleanups or Terminate.
//
//purpose:observation
func (f *Finalization) Verify(ctx context.Context, config VerificationConfig) (*Verification, error) {
	if f == nil || f.activate == nil {
		return nil, invalid(errors.New("Verify needs a Finalization from TerminateOnCleanup"))
	}
	if config.Name == "" {
		config.Name = defaultVerificationName
	}
	f.mu.Lock()
	switch {
	case f.started:
		f.mu.Unlock()
		return nil, invalid(errors.New("verification activated after finalization started"))
	case f.verificationNames[config.Name]:
		f.mu.Unlock()
		return nil, invalid(fmt.Errorf("verification %q is already active", config.Name))
	}
	if f.verificationNames == nil {
		f.verificationNames = map[string]bool{}
	}
	f.verificationNames[config.Name] = true
	f.mu.Unlock()
	v, err := f.activate(ctx, config)
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil && f.started {
		err = invalid(errors.New("verification activated after finalization started"))
	}
	if err != nil {
		delete(f.verificationNames, config.Name)
		return nil, err
	}
	f.verifications = append(f.verifications, v)
	f.checks = append(f.checks, finalizationStep{name: "verification " + v.name, run: f.verificationCheck(v)})
	return v, nil
}

// archiveVerifications snapshots immutable reports. Before the deadline
// no check has run, so only Finish can have published a report.
func (f *Finalization) archiveVerifications(phase string) []*VerificationReport {
	f.mu.Lock()
	if phase != "before-deadline" {
		defer f.mu.Unlock()
		return slices.Clone(f.verificationReports)
	}
	windows := slices.Clone(f.verifications)
	f.mu.Unlock()

	var reports []*VerificationReport
	for _, v := range windows {
		v.mu.Lock()
		result := v.finished
		v.mu.Unlock()
		if result == nil {
			continue
		}
		// Finish publishes the result by closing done after its read.
		select {
		case <-result.done:
			if result.report != nil {
				reports = append(reports, result.report)
			}
		default:
		}
	}
	return reports
}

// verificationCheck evaluates v, keeps its report for the archive and fails
// unless the verification is clean.
func (f *Finalization) verificationCheck(v *Verification) func(context.Context) error {
	return func(ctx context.Context) error {
		report, err := v.checkResult(ctx)
		if report != nil {
			f.mu.Lock()
			f.verificationReports = append(f.verificationReports, report)
			f.mu.Unlock()
			f.t.Logf("ceph post-test verification %s: %s", v.name, report.summary())
		}
		if err != nil {
			return err
		}
		if report.Outcome != VerificationClean {
			return fmt.Errorf("post-test verification %s: %s", v.name, report.summary())
		}
		return nil
	}
}

func startVerification(ctx context.Context, cluster *ceph.Container, config VerificationConfig) (*Verification, error) {
	v, err := newVerification(config)
	if err != nil {
		return nil, err
	}
	facts, _ := ceph.FactsOf(cluster)
	v.cluster, v.images = evidencehook.Owner(cluster), facts.Images
	v.snapshot = func(ctx context.Context) (evidence.Snapshot[diagnostics.Target], error) {
		return takeClusterSnapshot(ctx, cluster, v.config)
	}
	v.docker = dialVerificationDocker
	return v, v.activate(ctx)
}

func newVerification(config VerificationConfig) (*Verification, error) {
	config, logs, crashes, err := normalizeVerificationConfig(config)
	if err != nil {
		return nil, err
	}
	return &Verification{name: config.Name, config: config, logs: logs, crashes: crashes, now: func() time.Time { return time.Now().UTC() },
		evaluating: make(chan struct{}, 1)}, nil
}

// activate records the baseline.
func (v *Verification) activate(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, v.config.Timeout)
	defer cancel()
	snapshot, err := v.snapshot(ctx)
	if err != nil {
		return fmt.Errorf("verification baseline: %w", err)
	}
	docker, closeDocker, err := v.docker(ctx)
	if err != nil {
		return fmt.Errorf("verification baseline: connect to Docker: %w", faulthook.ClassifyDocker(ctx, err))
	}
	defer closeDocker()
	baseline, err := recordVerificationBaseline(ctx, v.config, snapshot, docker)
	if err != nil {
		return err
	}
	v.mu.Lock()
	v.baseline = baseline
	v.mu.Unlock()
	return nil
}

// Evaluate reads the log interval from activation until now and compares the
// current crash directories with their activation snapshots. Crash metadata
// becoming visible after the end-clock sample can be selected. It changes
// nothing and can be repeated; each evaluation starts
// from the activation's baseline. Gaps make a report incomplete instead of
// returning an error: Evaluate returns an error only when it cannot evaluate
// at all. After Finish it returns a separate copy of the settled result
// without sampling the sources again.
//
//purpose:observation
func (v *Verification) Evaluate(ctx context.Context) (*VerificationReport, error) {
	return v.observe(ctx, false)
}

// Finish ends this verification at one evaluation. Call it before changing
// the selected generations. The registered check still fails the test on
// an error, an unexpected result or incomplete coverage, and archives this
// result on an ordinary failure. A before-deadline archive also keeps any
// report and optional log lines already settled by Finish, without running
// the check. Other verifications remain active.
//
// Finish and Evaluate serialize within the configured timeout. Cancellation
// while waiting leaves the window unchanged. A free slot admits even a
// canceled context, which leaves gaps. After admission even a failed
// or interrupted evaluation is binding. Repeated calls return independent
// copies of the same result. If the automatic check starts first, Finish
// returns an invalid request and the check evaluates as usual.
//
//purpose:observation,evidence
func (v *Verification) Finish(ctx context.Context) (*VerificationReport, error) {
	return v.observe(ctx, true)
}

type verificationResult struct {
	done   chan struct{}
	report *VerificationReport
	err    error
}

func (v *Verification) checkResult(ctx context.Context) (*VerificationReport, error) {
	v.mu.Lock()
	v.checking = true
	result := v.finished
	v.mu.Unlock()
	if result == nil {
		return v.Evaluate(ctx)
	}
	// An accepted Finish already owns the read. Join it even on expiry,
	// just like runStep joins callbacks before cleanup and records overruns.
	<-result.done
	return result.report, result.err
}

func (v *Verification) observe(ctx context.Context, finish bool) (*VerificationReport, error) {
	if v == nil || v.evaluating == nil {
		return nil, invalid(errors.New("verification was not activated"))
	}
	ctx, cancel := context.WithTimeout(ctx, v.config.Timeout)
	defer cancel()
	// A free slot is taken even with an ended context, whose evaluation is
	// then incomplete; only waiting for a busy one is bounded by ctx.
	select {
	case v.evaluating <- struct{}{}:
	default:
		select {
		case v.evaluating <- struct{}{}:
			if err := ctx.Err(); err != nil {
				<-v.evaluating
				return nil, err
			}
		case <-ctx.Done():
			return nil, fmt.Errorf("verification %s: another evaluation was still running: %w", v.name, ctx.Err())
		}
	}
	defer func() { <-v.evaluating }()
	v.mu.Lock()
	if result := v.finished; result != nil {
		v.mu.Unlock()
		return result.report.clone(), result.err
	}
	if !finish {
		v.mu.Unlock()
		return v.read(ctx)
	}
	if v.checking {
		v.mu.Unlock()
		return nil, invalid(errors.New("verification check already started"))
	}
	result := &verificationResult{done: make(chan struct{}), err: errors.New("verification ended without returning")}
	v.finished = result
	v.mu.Unlock()
	defer close(result.done)
	result.report, result.err = v.read(ctx)
	return result.report.clone(), result.err
}

func (v *Verification) read(ctx context.Context) (*VerificationReport, error) {
	v.mu.Lock()
	baseline := v.baseline
	v.mu.Unlock()
	if baseline == nil {
		return nil, invalid(errors.New("verification was not activated"))
	}
	snapshot, snapshotErr := v.snapshot(ctx)
	for _, values := range [][]string{baseline.secrets, snapshot.Secrets} {
		for _, secret := range values {
			if secret != "" && !slices.Contains(v.knownSecrets, secret) {
				v.knownSecrets = append(v.knownSecrets, secret)
			}
		}
	}
	observation := &verificationObservation{secrets: slices.Clone(v.knownSecrets)}
	redact := evidence.Redactor(observation.secrets)
	if snapshotErr != nil {
		observation.gap("", verificationReason("list the cluster's containers and secrets: "+snapshotErr.Error(), redact))
	} else {
		observation.current = &snapshot
	}
	docker, closeDocker, err := v.docker(ctx)
	if err != nil {
		observation.gap("", verificationReason("connect to Docker: "+err.Error(), redact))
	} else {
		defer closeDocker()
		observeVerification(ctx, v.config, baseline, docker, observation)
	}
	if err := ctx.Err(); err != nil {
		observation.gap("", "complete verification: "+err.Error())
	}
	return v.evaluate(observation), nil
}

// clone preserves the private log stream as well as the exported policy,
// findings and nested source identities. The archive owns the original.
func (r *VerificationReport) clone() *VerificationReport {
	if r == nil {
		return nil
	}
	out := *r
	out.Sources = slices.Clone(r.Sources)
	for i := range out.Sources {
		out.Sources[i].BaselineCrashes = slices.Clone(r.Sources[i].BaselineCrashes)
	}
	for _, c := range []*VerificationCheck{&out.Logs, &out.Crashes} {
		c.Expectations = slices.Clone(c.Expectations)
		c.Findings = slices.Clone(c.Findings)
		c.Gaps = slices.Clone(c.Gaps)
	}
	out.LogExpectations = slices.Clone(r.LogExpectations)
	out.CrashExpectations = slices.Clone(r.CrashExpectations)
	out.Notes = slices.Clone(r.Notes)
	out.logLines = slices.Clone(r.logLines)
	return &out
}

// verificationBaseline is what the activation recorded.
type verificationBaseline struct {
	start   time.Time
	targets []verificationTarget
	secrets []string
	// gaps are observations that the activation could not complete; they
	// make every evaluation's checks incomplete.
	logGaps, crashGaps []VerificationGap
}

type verificationTarget struct {
	diagnostics.Target
	source, id string
	generation *verificationGeneration
	// crashes holds the crash IDs at activation; nil when the crash
	// directory could not be read completely.
	crashes map[string]bool
}

// verificationGeneration is the run of a container that a verification
// selected; it is the same generation as long as its start time and
// restart count are.
type verificationGeneration struct {
	evidence.ContainerRun
}

func (g *verificationGeneration) same(other *verificationGeneration) bool {
	return g != nil && other != nil && g.StartedAt == other.StartedAt && g.RestartCount == other.RestartCount
}

// verificationObservation is what one evaluation observed.
type verificationObservation struct {
	secrets  []string
	end      time.Time
	current  *evidence.Snapshot[diagnostics.Target]
	sources  []VerificationSource
	logs     []verificationEvent
	crashes  []verificationEvent
	lines    []verificationLogLine
	logGaps  []VerificationGap
	crashGap []VerificationGap
	// gaps apply to both checks.
	gaps []VerificationGap
}

func (o *verificationObservation) gap(source, reason string) {
	o.gaps = append(o.gaps, VerificationGap{Source: source, Reason: reason})
}

type verificationEvent struct {
	source, containerID string
	event               string
	time                string
	// text is the bounded text a finding keeps; match is the whole redacted
	// text that expectations are matched against.
	text, match      string
	truncated        bool
	crashID, process string
	// signature holds the lines a crash signature is matched against.
	signature []string
}

func (r *verificationRule) matches(e verificationEvent) bool {
	if r.daemon != "" && r.daemon != e.source {
		return false
	}
	if r.event != "" && string(r.event) != e.event {
		return false
	}
	if r.process != "" && r.process != e.process {
		return false
	}
	if r.pattern == nil {
		return true
	}
	if e.event != "crash" {
		return r.pattern.MatchString(e.match)
	}
	return slices.ContainsFunc(e.signature, r.pattern.MatchString)
}

// evaluateVerificationCheck matches each event, in order, with the first
// expectation that matches it and still permits one more.
func evaluateVerificationCheck(events []verificationEvent, rules []*verificationRule, gaps []VerificationGap, maxFindings int) VerificationCheck {
	check := VerificationCheck{Findings: []VerificationFinding{}, Expectations: []ExpectationResult{}, Gaps: append([]VerificationGap{}, gaps...)}
	for _, r := range rules {
		r.matched = 0
	}
	var unexpected, permitted []VerificationFinding
	for _, e := range events {
		finding := VerificationFinding{Source: e.source, ContainerID: e.containerID, Event: e.event, Time: e.time, Text: e.text, Truncated: e.truncated, CrashID: e.crashID}
		for _, r := range rules {
			if (r.max == 0 || r.matched < r.max) && r.matches(e) {
				r.matched++
				finding.Expectation = r.name
				break
			}
		}
		if finding.Expectation == "" {
			unexpected = append(unexpected, finding)
		} else {
			permitted = append(permitted, finding)
		}
	}
	check.Unexpected, check.Permitted = len(unexpected), len(permitted)
	unsatisfied := false
	for _, r := range rules {
		result := ExpectationResult{Name: r.name, Required: r.required, MinCount: r.minCount, MaxCount: r.max, Matched: r.matched, Satisfied: !r.required || r.matched >= r.minCount}
		unsatisfied = unsatisfied || !result.Satisfied
		check.Expectations = append(check.Expectations, result)
	}
	retained := append(unexpected, permitted...)
	if len(retained) > maxFindings {
		check.OmittedFindings = len(retained) - maxFindings
		retained = retained[:maxFindings]
	}
	check.Findings = append(check.Findings, retained...)
	switch {
	case check.Unexpected > 0 || unsatisfied:
		check.Outcome = VerificationUnexpected
	case len(check.Gaps) > 0:
		check.Outcome = VerificationIncomplete
	default:
		check.Outcome = VerificationClean
	}
	return check
}

var verificationNotes = []string{
	"The log window uses Docker engine timestamps: its start is sampled after the activation crash-directory reads, and its end before evaluation evidence reads. Finalization cleanups and termination follow evaluation.",
	"Log coverage is the Docker log stream of each container generation selected at activation, read only with the json-file driver without rotation and with blocking delivery (mode=non-blocking can drop lines); lines that a daemon did not write to its output, such as those below its log level, are not covered. A cluster log entry is an event by the severity of its log envelope, and only daemon and MON cluster log envelopes are recognized, including numeric MON priorities, with a MON's cluster log entries restored when its daemon lines split their header; a line with a severity marker in another form is a gap.",
	"Crash selection compares identities visible in the activation and evaluation directory reads, not metadata timestamps. Records becoming visible between the baseline reads and the start sample, or after the end sample but before evaluation reads, can count. A required crash proves new observed metadata, not occurrence during the log interval. Delayed visibility and removed or added containers can leave gaps.",
	"Sources identify the activation generations. Evidence reads are bracketed by generation checks; a change leaves a coverage gap. Positive observations are retained with that gap and are not proof that each event belongs to the activation generation.",
	"Clean is evidence for these sources and this window, not proof that no daemon failed. Scrub results and recovery waits are not verified.",
	"The bug compatibility selection is a build property that the library does not see.",
}

const archivedLogsNote = "With ArchiveLogs, the failure archive keeps every line of the window that the log check read, events or not, in verification-<n>-<name>-logs.jsonl, in the order received, with split cluster log entries restored; the log check retains any lines it read before a gap. Consult the report's coverage and gaps to distinguish an empty read from a skipped source."

func (v *Verification) evaluate(o *verificationObservation) *VerificationReport {
	b := v.baseline
	report := &VerificationReport{SchemaVersion: 1, Name: v.name, Cluster: v.cluster, Images: v.images,
		Window:          VerificationWindow{Phase: "test", StartedAt: b.start, EndedAt: o.end, EvaluatedAt: v.now()},
		Sources:         o.sources,
		LogExpectations: slices.Clone(v.config.Logs), CrashExpectations: slices.Clone(v.config.Crashes), Notes: slices.Clone(verificationNotes),
		logLines: o.lines, archiveLogs: v.config.ArchiveLogs}
	if v.config.ArchiveLogs {
		report.Notes = append(report.Notes, archivedLogsNote)
	}
	if report.Sources == nil {
		report.Sources = []VerificationSource{}
	}
	if report.LogExpectations == nil {
		report.LogExpectations = []LogExpectation{}
	}
	if report.CrashExpectations == nil {
		report.CrashExpectations = []CrashExpectation{}
	}
	logGaps := slices.Concat(b.logGaps, o.gaps, o.logGaps)
	crashGaps := slices.Concat(b.crashGaps, o.gaps, o.crashGap)
	report.Logs = evaluateVerificationCheck(o.logs, v.logs, logGaps, v.config.MaxFindings)
	report.Crashes = evaluateVerificationCheck(o.crashes, v.crashes, crashGaps, v.config.MaxFindings)
	switch {
	case report.Logs.Outcome == VerificationUnexpected || report.Crashes.Outcome == VerificationUnexpected:
		report.Outcome = VerificationUnexpected
	case report.Logs.Outcome == VerificationIncomplete || report.Crashes.Outcome == VerificationIncomplete:
		report.Outcome = VerificationIncomplete
	default:
		report.Outcome = VerificationClean
	}
	return report
}

// summary is one bounded line about the report.
func (r *VerificationReport) summary() string {
	parts := []string{string(r.Outcome)}
	for _, check := range []struct {
		name  string
		check VerificationCheck
	}{{"logs", r.Logs}, {"crashes", r.Crashes}} {
		part := fmt.Sprintf("%s %s (%d unexpected, %d permitted, %d gaps", check.name, check.check.Outcome, check.check.Unexpected, check.check.Permitted, len(check.check.Gaps))
		var unsatisfied []string
		for _, result := range check.check.Expectations {
			if !result.Satisfied {
				unsatisfied = append(unsatisfied, fmt.Sprintf("%s matched %d of %d", result.Name, result.Matched, result.MinCount))
			}
		}
		if len(unsatisfied) > 0 {
			part += "; required but missing: " + strings.Join(unsatisfied, ", ")
		}
		if check.check.Unexpected > 0 {
			first := check.check.Findings[0]
			part += fmt.Sprintf("; first unexpected: %s %s %q", first.Source, first.Event, first.Text)
		}
		if len(check.check.Gaps) > 0 {
			first := check.check.Gaps[0]
			part += fmt.Sprintf("; first gap: %s %s", first.Source, first.Reason)
		}
		parts = append(parts, part+")")
	}
	text, _ := evidence.BoundText(strings.Join(parts, "; "), 4096)
	return text
}
