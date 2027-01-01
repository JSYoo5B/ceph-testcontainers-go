package finalize

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidence"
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
