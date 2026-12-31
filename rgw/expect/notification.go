package expect

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/expectfmt"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/notification"
)

// PendingEvent identifies one event that a test expects among the sampled
// entries of a notification queue. Bucket, ConfigurationID (the ID of the
// notification rule), EventName and Key are required and compared exactly with
// the native text of notification.PendingEntry, such as ObjectCreated:Put.
//
// EventID, VersionID and Sequencer are optional and are compared when set.
// Two expected events that agree in the required fields need one of these set
// to different values in both. Take VersionID from the S3 response of the
// write that caused the event.
type PendingEvent struct {
	Bucket, ConfigurationID, EventName, Key string
	EventID, VersionID, Sequencer           string
}

// PendingNotifications states which events one notification.QueueSnapshot must
// show as pending.
//
// Baseline is the topic identity from an earlier snapshot of the selected
// topic. Tenant, name, ARN, owner and queue name are compared, including when
// empty. The delivery policy is not. A topic deleted and recreated with the
// same identity cannot be told apart, and before Ceph 19 equal topic names in
// different tenants share one queue.
//
// Events are 1 to notification.MaxSampleEntries distinct events. Each needs a
// sampled entry of its own, in any order. Entries that no event asks for are
// ignored.
//
// A sample is a prefix of the queue, so an event missing from it may still be
// pending, even when the sample is as long as Stats.Entries: the two are
// separate reads. A match does not prove delivery, and neither does an event
// that leaves the queue, since entries also expire or exhaust their retries.
type PendingNotifications struct {
	Baseline notification.Metadata
	Events   []PendingEvent
}

// PendingNotificationMismatchReason names why a snapshot does not satisfy
// PendingNotifications.
type PendingNotificationMismatchReason string

const (
	// PendingNotificationMismatchTenant identifies a topic of another tenant.
	PendingNotificationMismatchTenant PendingNotificationMismatchReason = "tenant"
	// PendingNotificationMismatchTopic identifies a different topic name.
	PendingNotificationMismatchTopic PendingNotificationMismatchReason = "topic"
	// PendingNotificationMismatchARN identifies a different topic ARN.
	PendingNotificationMismatchARN PendingNotificationMismatchReason = "arn"
	// PendingNotificationMismatchOwner identifies a different topic owner.
	PendingNotificationMismatchOwner PendingNotificationMismatchReason = "owner"
	// PendingNotificationMismatchQueue identifies a different native queue.
	PendingNotificationMismatchQueue PendingNotificationMismatchReason = "queue"
	// PendingNotificationMismatchNoSample means the snapshot has no sample.
	PendingNotificationMismatchNoSample PendingNotificationMismatchReason = "no-sample"
	// PendingNotificationMismatchEmptySample means the sample has no entries.
	PendingNotificationMismatchEmptySample PendingNotificationMismatchReason = "empty-sample"
	// PendingNotificationMismatchNotSampled means the sample has only other
	// events.
	PendingNotificationMismatchNotSampled PendingNotificationMismatchReason = "not-in-sample"
	// PendingNotificationMismatchUnidentified means a sampled entry could be
	// the event but omits a field that the expectation requires.
	PendingNotificationMismatchUnidentified PendingNotificationMismatchReason = "identity-missing"
)

// PendingNotificationMismatch describes one difference at Target, which is
// "topic" or the text of an expected event. Want and Observed are the compared
// values as text. For an event they are entry counts, or the names of the
// required and the missing fields.
type PendingNotificationMismatch struct {
	Reason                 PendingNotificationMismatchReason
	Target, Want, Observed string
}

// String names the target, reason and compared values. Topic values are
// native text, so it quotes unprintable ones and cuts long ones.
func (m PendingNotificationMismatch) String() string {
	if m.Target == "topic" {
		return fmt.Sprintf("%s %s: want %s, observed %s", m.Target, m.Reason, clip(m.Want), clip(m.Observed))
	}
	return fmt.Sprintf("%s %s: want %s, observed %s", m.Target, m.Reason, expectfmt.QuoteEmpty(m.Want), expectfmt.QuoteEmpty(m.Observed))
}

// PendingNotificationMatch is an expected event with the first sampled entry
// that shows it. Entries counts all sampled entries that do. Repeated entries
// are no evidence of separate writes.
type PendingNotificationMatch struct {
	Event   PendingEvent
	Entry   notification.PendingEntry
	Entries int
}

// PendingNotificationsEvaluation is the result of evaluating one snapshot.
// Expectation and Observed are copies. Matches and Mismatches follow the order
// of the expected events. Topic differences are reported alone, because the
// entries then belong to another queue.
type PendingNotificationsEvaluation struct {
	Expectation PendingNotifications
	Observed    notification.QueueSnapshot
	Matches     []PendingNotificationMatch
	Mismatches  []PendingNotificationMismatch
	Matched     bool
}

// String summarizes the topic, the number of events found and at most eight
// mismatches. It names expected events but never prints other entries.
func (e PendingNotificationsEvaluation) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "pending events of topic %s, %d of %d in ", clip(e.Expectation.Baseline.Name), len(e.Matches), len(e.Expectation.Events))
	if e.Observed.Sampled {
		fmt.Fprintf(&b, "a sample of %d: ", len(e.Observed.Pending))
	} else {
		b.WriteString("no sample: ")
	}
	expectfmt.WriteMismatches(&b, e.Matched, e.Mismatches)
	return b.String()
}

// Evaluate checks one captured snapshot, from notification.Queue, without I/O
// or retry. The payload of a queue watch has no sample, and a watch gap has no
// payload to evaluate.
//
// A baseline without a name or with an ARN of another topic, no events or too
// many, an event without a required field, and two events that one entry could
// satisfy are ceph.ErrInvalidRequest. A snapshot whose topic, sample flag or
// entries contradict what notification.Queue returns is malformed and returns
// another error.
//
//purpose:observation
func (e PendingNotifications) Evaluate(observed notification.QueueSnapshot) (PendingNotificationsEvaluation, error) {
	if err := e.validate(); err != nil {
		return PendingNotificationsEvaluation{}, fmt.Errorf("%w: %w", ceph.ErrInvalidRequest, err)
	}
	if err := validateQueueSnapshot(observed); err != nil {
		return PendingNotificationsEvaluation{}, fmt.Errorf("malformed queue snapshot: %w", err)
	}
	e.Events = slices.Clone(e.Events)
	observed.Pending = slices.Clone(observed.Pending)
	result := PendingNotificationsEvaluation{Expectation: e, Observed: observed}
	result.Mismatches = topicMismatches(e.Baseline, observed.Topic)
	if len(result.Mismatches) == 0 {
		for _, event := range e.Events {
			result.find(event)
		}
	}
	result.Matched = len(result.Mismatches) == 0
	return result, nil
}

func (e *PendingNotificationsEvaluation) find(event PendingEvent) {
	match := PendingNotificationMatch{Event: event}
	var missing []string
	for _, entry := range e.Observed.Pending {
		same, omitted := event.compare(entry)
		switch {
		case !same:
		case len(omitted) != 0:
			if missing == nil {
				missing = omitted
			}
		default:
			if match.Entries == 0 {
				match.Entry = entry
			}
			match.Entries++
		}
	}
	if match.Entries != 0 {
		e.Matches = append(e.Matches, match)
		return
	}
	mismatch := PendingNotificationMismatch{Target: event.text(), Want: "1 entry", Observed: "0 of " + strconv.Itoa(len(e.Observed.Pending)) + " entries"}
	switch {
	case !e.Observed.Sampled:
		mismatch.Reason, mismatch.Observed = PendingNotificationMismatchNoSample, "no sample"
	case len(e.Observed.Pending) == 0:
		mismatch.Reason = PendingNotificationMismatchEmptySample
	case missing != nil:
		mismatch.Reason = PendingNotificationMismatchUnidentified
		mismatch.Want, mismatch.Observed = strings.Join(missing, ","), "omitted"
	default:
		mismatch.Reason = PendingNotificationMismatchNotSampled
	}
	e.Mismatches = append(e.Mismatches, mismatch)
}

// compare reports whether entry agrees with every field of p that both state,
// and names the fields that p requires and entry omits.
func (p PendingEvent) compare(entry notification.PendingEntry) (same bool, omitted []string) {
	if p.Bucket != entry.Bucket || p.EventName != entry.EventName || p.Key != entry.Key {
		return false, nil
	}
	for _, field := range []struct{ name, want, got string }{
		{"configuration-id", p.ConfigurationID, entry.ConfigurationID}, {"event-id", p.EventID, entry.EventID},
		{"version-id", p.VersionID, entry.VersionID}, {"sequencer", p.Sequencer, entry.Sequencer},
	} {
		switch field.want {
		case "", field.got:
		default:
			if field.got != "" {
				return false, nil
			}
			omitted = append(omitted, field.name)
		}
	}
	return true, omitted
}

// distinct reports that no single entry can satisfy both p and q.
func (p PendingEvent) distinct(q PendingEvent) bool {
	differ := func(a, b string) bool { return a != "" && b != "" && a != b }
	return p.Bucket != q.Bucket || p.ConfigurationID != q.ConfigurationID || p.EventName != q.EventName || p.Key != q.Key ||
		differ(p.EventID, q.EventID) || differ(p.VersionID, q.VersionID) || differ(p.Sequencer, q.Sequencer)
}

func (p PendingEvent) text() string {
	text := fmt.Sprintf("event %s of %s/%s by rule %s", clip(p.EventName), clip(p.Bucket), clip(p.Key), clip(p.ConfigurationID))
	for _, field := range []struct{ name, value string }{{"event-id", p.EventID}, {"version-id", p.VersionID}, {"sequencer", p.Sequencer}} {
		if field.value != "" {
			text += " " + field.name + "=" + clip(field.value)
		}
	}
	return text
}

// clip quotes native text that is not plainly printable and bounds it, since
// an object key alone can have 1024 bytes.
func clip(s string) string {
	const limit = 80
	suffix := ""
	if len(s) > limit {
		s, suffix = strings.ToValidUTF8(s[:limit], ""), "..."
	}
	if quoted := strconv.Quote(s); s == "" || quoted != `"`+s+`"` || strings.Contains(s, " ") {
		s = quoted
	}
	return s + suffix
}

func (e PendingNotifications) validate() error {
	if err := validateTopicIdentity(e.Baseline); err != nil {
		return fmt.Errorf("invalid topic baseline: %w", err)
	}
	if len(e.Events) == 0 || len(e.Events) > notification.MaxSampleEntries {
		return fmt.Errorf("pending notifications need 1 to %d events", notification.MaxSampleEntries)
	}
	for i, event := range e.Events {
		if event.Bucket == "" || event.ConfigurationID == "" || event.EventName == "" || event.Key == "" {
			return fmt.Errorf("event %d needs a bucket, configuration ID, event name and key", i)
		}
		for j, earlier := range e.Events[:i] {
			if !event.distinct(earlier) {
				return fmt.Errorf("one entry could satisfy events %d and %d: set differing event IDs, version IDs or sequencers", j, i)
			}
		}
	}
	return nil
}

func validateTopicIdentity(topic notification.Metadata) error {
	// arn:aws:sns:<zonegroup>:<tenant>:<name>
	parts := strings.Split(topic.ARN, ":")
	if topic.Name == "" || len(parts) != 6 || parts[0] != "arn" || parts[1] != "aws" || parts[2] != "sns" || parts[4] != topic.Tenant || parts[5] != topic.Name {
		return errors.New("topic name, tenant and ARN are missing or disagree")
	}
	return nil
}

func validateQueueSnapshot(s notification.QueueSnapshot) error {
	if err := validateTopicIdentity(s.Topic); err != nil {
		return err
	}
	if s.Sampled != (s.Pending != nil) || len(s.Pending) > notification.MaxSampleEntries {
		return errors.New("sample flag and entries disagree or the sample is oversized")
	}
	for i, entry := range s.Pending {
		if entry.EventName == "" || entry.Bucket == "" || entry.Key == "" {
			return fmt.Errorf("entry %d has no event name, bucket or key", i)
		}
	}
	return nil
}

func topicMismatches(want, got notification.Metadata) []PendingNotificationMismatch {
	var result []PendingNotificationMismatch
	for _, field := range []struct {
		reason    PendingNotificationMismatchReason
		want, got string
	}{
		{PendingNotificationMismatchTenant, want.Tenant, got.Tenant},
		{PendingNotificationMismatchTopic, want.Name, got.Name},
		{PendingNotificationMismatchARN, want.ARN, got.ARN},
		{PendingNotificationMismatchOwner, want.Owner, got.Owner},
		{PendingNotificationMismatchQueue, want.Queue, got.Queue},
	} {
		if field.want != field.got {
			result = append(result, PendingNotificationMismatch{Reason: field.reason, Target: "topic", Want: field.want, Observed: field.got})
		}
	}
	return result
}
