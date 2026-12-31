package expect

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/notification"
)

var topicBaseline = notification.Metadata{Name: "orders", Owner: "tc-user", ARN: "arn:aws:sns:default::orders", Queue: ":orders", MaxRetries: "None"}

func pendingEntry(key, version string) notification.PendingEntry {
	return notification.PendingEntry{EventID: "id-" + version, EventName: "ObjectCreated:Put", ConfigurationID: "queued", Bucket: "bucket", Key: key, VersionID: version}
}

func pendingEvent(key, version string) PendingEvent {
	return PendingEvent{Bucket: "bucket", ConfigurationID: "queued", EventName: "ObjectCreated:Put", Key: key, VersionID: version}
}

func queueSample(entries ...notification.PendingEntry) notification.QueueSnapshot {
	return notification.QueueSnapshot{Topic: topicBaseline, Stats: notification.Stats{Entries: uint64(len(entries))}, Pending: append([]notification.PendingEntry{}, entries...), Sampled: true}
}

func pendingReasons(e PendingNotificationsEvaluation) []PendingNotificationMismatchReason {
	var reasons []PendingNotificationMismatchReason
	for _, m := range e.Mismatches {
		reasons = append(reasons, m.Reason)
	}
	return reasons
}

// Two copies of version a hold as many rows as two writes, and a lookup by key
// alone finds the key for both.
func TestPendingNotificationsNeedOneEntryPerRepeatedKey(t *testing.T) {
	want := PendingNotifications{Baseline: topicBaseline, Events: []PendingEvent{pendingEvent("k", "a"), pendingEvent("k", "b")}}
	got, err := want.Evaluate(queueSample(pendingEntry("k", "b"), pendingEntry("k", "a")))
	if err != nil || !got.Matched || len(got.Matches) != 2 || got.Matches[0].Entry.VersionID != "a" || got.Matches[1].Entry.VersionID != "b" {
		t.Fatal(got, err)
	}
	got, err = want.Evaluate(queueSample(pendingEntry("k", "a"), pendingEntry("k", "a")))
	if err != nil || got.Matched || len(got.Matches) != 1 || got.Matches[0].Entries != 2 || !slices.Equal(pendingReasons(got), []PendingNotificationMismatchReason{PendingNotificationMismatchNotSampled}) {
		t.Fatal(got, err)
	}
	if text := got.String(); text != "pending events of topic orders, 1 of 2 in a sample of 2: event ObjectCreated:Put of bucket/k by rule queued version-id=b not-in-sample: want 1 entry, observed 0 of 2 entries" {
		t.Fatal(text)
	}
}

func TestPendingNotificationsMatchEveryFieldTogether(t *testing.T) {
	want := PendingNotifications{Baseline: topicBaseline, Events: []PendingEvent{pendingEvent("k", "a")}}
	for name, change := range map[string]func(*notification.PendingEntry){
		"bucket":  func(e *notification.PendingEntry) { e.Bucket = "other" },
		"rule":    func(e *notification.PendingEntry) { e.ConfigurationID = "direct" },
		"event":   func(e *notification.PendingEntry) { e.EventName = "ObjectCreated:Copy" },
		"key":     func(e *notification.PendingEntry) { e.Key = "./k" },
		"version": func(e *notification.PendingEntry) { e.VersionID = "b" },
	} {
		entry := pendingEntry("k", "a")
		change(&entry)
		got, err := want.Evaluate(queueSample(entry))
		if err != nil || got.Matched || !slices.Equal(pendingReasons(got), []PendingNotificationMismatchReason{PendingNotificationMismatchNotSampled}) {
			t.Errorf("%s: %v %v", name, got, err)
		}
	}
}

// Each kind of missing evidence has its own reason.
func TestPendingNotificationsExplainMissingEvidence(t *testing.T) {
	want := PendingNotifications{Baseline: topicBaseline, Events: []PendingEvent{pendingEvent("k", "a")}}
	unsampled := notification.QueueSnapshot{Topic: topicBaseline, Stats: notification.Stats{Entries: 1}}
	noVersion, noRule := pendingEntry("k", ""), pendingEntry("k", "a")
	noRule.ConfigurationID = ""
	for name, c := range map[string]struct {
		snapshot notification.QueueSnapshot
		want     PendingNotificationMismatchReason
	}{
		"unsampled":  {unsampled, PendingNotificationMismatchNoSample},
		"empty":      {queueSample(), PendingNotificationMismatchEmptySample},
		"others":     {queueSample(pendingEntry("other", "a")), PendingNotificationMismatchNotSampled},
		"no version": {queueSample(noVersion), PendingNotificationMismatchUnidentified},
		"no rule":    {queueSample(noRule), PendingNotificationMismatchUnidentified},
	} {
		got, err := want.Evaluate(c.snapshot)
		if err != nil || got.Matched || len(got.Matches) != 0 || !slices.Equal(pendingReasons(got), []PendingNotificationMismatchReason{c.want}) {
			t.Errorf("%s: %v %v", name, got, err)
		}
	}
	// An entry without the version does not hide a later complete one.
	if got, err := want.Evaluate(queueSample(noVersion, pendingEntry("k", "a"))); err != nil || !got.Matched || got.Matches[0].Entries != 1 {
		t.Error(got, err)
	}
}

func TestPendingNotificationsBindTheTopic(t *testing.T) {
	want := PendingNotifications{Baseline: topicBaseline, Events: []PendingEvent{pendingEvent("k", "a")}}
	for name, c := range map[string]struct {
		change func(*notification.Metadata)
		want   []PendingNotificationMismatchReason
	}{
		"tenant": {func(m *notification.Metadata) { m.Tenant, m.ARN = "team", "arn:aws:sns:default:team:orders" }, []PendingNotificationMismatchReason{PendingNotificationMismatchTenant, PendingNotificationMismatchARN}},
		"name":   {func(m *notification.Metadata) { m.Name, m.ARN = "other", "arn:aws:sns:default::other" }, []PendingNotificationMismatchReason{PendingNotificationMismatchTopic, PendingNotificationMismatchARN}},
		"arn":    {func(m *notification.Metadata) { m.ARN = "arn:aws:sns:group::orders" }, []PendingNotificationMismatchReason{PendingNotificationMismatchARN}},
		"owner":  {func(m *notification.Metadata) { m.Owner = "" }, []PendingNotificationMismatchReason{PendingNotificationMismatchOwner}},
		"queue":  {func(m *notification.Metadata) { m.Queue = "other" }, []PendingNotificationMismatchReason{PendingNotificationMismatchQueue}},
		"policy": {func(m *notification.Metadata) { m.MaxRetries = "3" }, nil},
	} {
		snapshot := queueSample(pendingEntry("k", "a"))
		c.change(&snapshot.Topic)
		got, err := want.Evaluate(snapshot)
		if err != nil || got.Matched != (c.want == nil) || c.want != nil && len(got.Matches) != 0 || !slices.Equal(pendingReasons(got), c.want) {
			t.Errorf("%s: %v %v", name, got, err)
		}
	}
}

func TestPendingNotificationsRefuseInvalidExpectations(t *testing.T) {
	sample := queueSample(pendingEntry("k", "a"))
	byID := pendingEvent("k", "")
	byID.EventID = "id-a"
	for name, c := range map[string]struct {
		topic  notification.Metadata
		events []PendingEvent
	}{
		"no baseline":            {notification.Metadata{}, []PendingEvent{pendingEvent("k", "a")}},
		"foreign ARN":            {notification.Metadata{Name: "orders", ARN: "arn:aws:sns:default:team:orders"}, []PendingEvent{pendingEvent("k", "a")}},
		"other service ARN":      {notification.Metadata{Name: "orders", ARN: "arn:aws:sqs:default::orders"}, []PendingEvent{pendingEvent("k", "a")}},
		"no events":              {topicBaseline, nil},
		"too many":               {topicBaseline, make([]PendingEvent, notification.MaxSampleEntries+1)},
		"no key":                 {topicBaseline, []PendingEvent{pendingEvent("", "a")}},
		"no rule":                {topicBaseline, []PendingEvent{{Bucket: "bucket", EventName: "ObjectCreated:Put", Key: "k"}}},
		"repeated key":           {topicBaseline, []PendingEvent{pendingEvent("k", ""), pendingEvent("k", "")}},
		"one version":            {topicBaseline, []PendingEvent{pendingEvent("k", "a"), pendingEvent("k", "")}},
		"equal version":          {topicBaseline, []PendingEvent{pendingEvent("k", "a"), pendingEvent("k", "a")}},
		"unrelated identifiers":  {topicBaseline, []PendingEvent{pendingEvent("k", "b"), byID}},
		"ambiguous after others": {topicBaseline, []PendingEvent{pendingEvent("k", "a"), pendingEvent("l", ""), pendingEvent("l", "")}},
	} {
		if got, err := (PendingNotifications{Baseline: c.topic, Events: c.events}).Evaluate(sample); !errors.Is(err, ceph.ErrInvalidRequest) || got.Matched {
			t.Errorf("%s: %v %v", name, got, err)
		}
	}
}

func TestPendingNotificationsRefuseMalformedSnapshots(t *testing.T) {
	want := PendingNotifications{Baseline: topicBaseline, Events: []PendingEvent{pendingEvent("k", "a")}}
	for name, change := range map[string]func(*notification.QueueSnapshot){
		"no topic":          func(s *notification.QueueSnapshot) { s.Topic = notification.Metadata{} },
		"other service ARN": func(s *notification.QueueSnapshot) { s.Topic.ARN = "arn:aws:sqs:default::orders" },
		"unsampled entries": func(s *notification.QueueSnapshot) { s.Sampled = false },
		"nil sample":        func(s *notification.QueueSnapshot) { s.Pending = nil },
		"nameless entry":    func(s *notification.QueueSnapshot) { s.Pending[0].EventName = "" },
		"oversized": func(s *notification.QueueSnapshot) {
			s.Pending = slices.Repeat(s.Pending, notification.MaxSampleEntries+1)
		},
	} {
		snapshot := queueSample(pendingEntry("k", "a"))
		change(&snapshot)
		if got, err := want.Evaluate(snapshot); err == nil || errors.Is(err, ceph.ErrInvalidRequest) || got.Matched {
			t.Errorf("%s: %v %v", name, got, err)
		}
	}
}

func TestPendingNotificationsBoundTopicValuesInText(t *testing.T) {
	want := PendingNotifications{Baseline: topicBaseline, Events: []PendingEvent{pendingEvent("k", "a")}}
	snapshot := queueSample(pendingEntry("k", "a"))
	long := strings.Repeat("q", 65536) + "\nend"
	snapshot.Topic.Queue, snapshot.Topic.Owner = long, "a\nb"
	got, err := want.Evaluate(snapshot)
	if err != nil || len(got.Mismatches) != 2 || got.Mismatches[1].Observed != long {
		t.Fatal("the mismatch lost the whole value", err)
	}
	if text := got.String(); len(text) > 512 || strings.Contains(text, "\n") || !strings.Contains(text, `observed "a\nb"`) {
		t.Fatalf("%d bytes: %.600q", len(text), text)
	}
}

func TestPendingNotificationsResultIsBoundedAndIndependent(t *testing.T) {
	events := make([]PendingEvent, 0, notification.MaxSampleEntries)
	for i := range notification.MaxSampleEntries {
		events = append(events, pendingEvent(fmt.Sprintf("%s%d\n", strings.Repeat("é", 500), i), "a"))
	}
	snapshot := queueSample(pendingEntry("UNRELATED", "a"))
	got, err := PendingNotifications{Baseline: topicBaseline, Events: events}.Evaluate(snapshot)
	if err != nil || len(got.Mismatches) != len(events) {
		t.Fatal(err)
	}
	before := got.String()
	if len(before) > 4096 || strings.Contains(before, "UNRELATED") || strings.Contains(before, "\n") || !strings.HasSuffix(before, "; 92 more") {
		t.Fatalf("%d bytes: %s", len(before), before)
	}
	events[0].Key, snapshot.Pending[0].Key = "changed", "changed"
	if got.String() != before || got.Expectation.Events[0].Key == "changed" || got.Observed.Pending[0].Key != "UNRELATED" {
		t.Fatal("result shares caller memory")
	}
}
