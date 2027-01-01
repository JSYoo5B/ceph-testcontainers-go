package integration_test

import (
	_ "embed"
	"fmt"
	"regexp"
	"slices"
	"strings"
)

const (
	alertFirst  = "sut-a@fixture.test"
	alertSecond = "sut-b@fixture.test"
	alertList   = alertFirst + "," + alertSecond
)

type alertDestination struct {
	header     string
	recipients []string
}

func (d alertDestination) matches(record smtpRecord, message alertMessage) bool {
	return message.Headers["To"] == d.header && slices.Equal(record.To, d.recipients)
}

// On releases that pass the list unchanged to sendmail, quoteaddr in
// the sending image determines which single RCPT TO to expect.
func alertListDestination(split bool, quoted string) (alertDestination, error) {
	const first = "<" + alertFirst + ">"
	if split {
		return alertDestination{alertList, []string{first, "<" + alertSecond + ">"}}, nil
	}
	switch quoted {
	case first, "<" + alertList + ">":
		return alertDestination{alertList, []string{quoted}}, nil
	default:
		return alertDestination{}, fmt.Errorf("unexpected MGR smtplib.quoteaddr result %q", quoted)
	}
}

// smtpSinkScript is an SMTP receiver for the alerts module, run after
// moduleReceiverPrelude with the port as argv[1]. It answers EHLO, MAIL,
// RCPT, DATA and QUIT, relays nothing, and records each message's peer
// address, envelope and data. While moduleReceiverDir/mode reads deny-auth
// when a connection opens, it advertises AUTH PLAIN LOGIN and refuses every
// AUTH with 535, recording each attempt.
//
//go:embed scripts/smtp_sink.py
var smtpSinkScript string

// smtpRecord is one record of smtpSinkScript.
type smtpRecord struct {
	Time      float64  `json:"time"`
	Event     string   `json:"event"`
	Peer      string   `json:"peer"`
	Mechanism string   `json:"mechanism"`
	From      string   `json:"from"`
	To        []string `json:"to"`
	Data      string   `json:"data"`
}

// alertEntry is one health check line of an alerts module message, with its
// detail lines.
type alertEntry struct {
	Severity, Code, Summary string
	Details                 []string
}

// alertMessage is the message the alerts module sends (_send_alert_smtp in
// src/pybind/mgr/alerts/module.py): headers, the overall status, the New,
// Updated and Cleared sections of the change it reports and the full health
// status after it.
type alertMessage struct {
	Headers  map[string]string
	Status   string
	Sections map[string][]alertEntry
}

// The section names of an alerts message.
const (
	alertsNew     = "New"
	alertsUpdated = "Updated"
	alertsCleared = "Cleared"
	alertsFull    = "Full health status"
)

var (
	alertSectionLine = regexp.MustCompile(`^(?:--- (New|Updated|Cleared) ---|=== (Full health status) ===)$`)
	alertEntryLine   = regexp.MustCompile(`^\[([A-Z]+)\] ([A-Z][A-Z0-9_]*): (.*)$`)
)

// parseAlertMessage parses the data of one alerts module message. It
// refuses a line it cannot place, so a format change fails the test instead
// of passing with empty sections.
func parseAlertMessage(data string) (alertMessage, error) {
	headers, body, found := strings.Cut(data, "\n\n")
	if !found {
		return alertMessage{}, fmt.Errorf("no header end in %q", data)
	}
	message := alertMessage{Headers: map[string]string{}, Sections: map[string][]alertEntry{}}
	for line := range strings.SplitSeq(headers, "\n") {
		name, value, ok := strings.Cut(line, ": ")
		if !ok {
			return alertMessage{}, fmt.Errorf("header line %q", line)
		}
		message.Headers[name] = value
	}
	section := ""
	for line := range strings.SplitSeq(strings.TrimRight(body, "\n"), "\n") {
		switch match := alertSectionLine.FindStringSubmatch(line); {
		case line == "":
		case match != nil:
			section = match[1] + match[2]
			if _, repeated := message.Sections[section]; repeated {
				return alertMessage{}, fmt.Errorf("section %s repeated", section)
			}
			message.Sections[section] = []alertEntry{}
		case section == "" && message.Status == "":
			message.Status = line
		case section != "" && strings.HasPrefix(line, "        ") && len(message.Sections[section]) > 0:
			entries := message.Sections[section]
			entries[len(entries)-1].Details = append(entries[len(entries)-1].Details, strings.TrimPrefix(line, "        "))
		case section != "":
			entry := alertEntryLine.FindStringSubmatch(line)
			if entry == nil {
				return alertMessage{}, fmt.Errorf("line %q in section %s", line, section)
			}
			message.Sections[section] = append(message.Sections[section], alertEntry{Severity: entry[1], Code: entry[2], Summary: entry[3]})
		default:
			return alertMessage{}, fmt.Errorf("line %q before the first section", line)
		}
	}
	if message.Headers["Subject"] == "" || message.Status != message.Headers["Subject"] {
		return alertMessage{}, fmt.Errorf("subject %q and status %q differ", message.Headers["Subject"], message.Status)
	}
	if _, ok := message.Sections[alertsFull]; !ok {
		return alertMessage{}, fmt.Errorf("no full health status section")
	}
	return message, nil
}

// Codes returns the sorted health check codes of one section.
func (m alertMessage) Codes(section string) []string {
	var codes []string
	for _, entry := range m.Sections[section] {
		codes = append(codes, entry.Code)
	}
	slices.Sort(codes)
	return codes
}

// Change reports whether the message reports a change: a forced send has no
// New, Updated or Cleared section.
func (m alertMessage) Change() bool {
	for _, section := range []string{alertsNew, alertsUpdated, alertsCleared} {
		if _, ok := m.Sections[section]; ok {
			return true
		}
	}
	return false
}
