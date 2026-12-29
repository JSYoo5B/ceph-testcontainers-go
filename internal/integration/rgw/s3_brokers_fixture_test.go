package rgw_test

import (
	"strings"
	"testing"
)

func TestBrokerTransportRefusal(t *testing.T) {
	const reef = "<Error><Code>InvalidArgument</Code></Error>"
	const squid = "<ErrorResponse><Error><Code>InvalidArgument</Code><Message>Topic contains secrets that must be transmitted over a secure transport</Message></Error></ErrorResponse>"
	const reason = "1 endpoint validation error: sending secrets over insecure transport"
	before := transportRefusals([]string{reason})
	after := transportRefusals([]string{reason, "1 endpoint validation error: malformed endpoint URL: example"})
	if before != 1 || after != before || transportRefusals([]string{reason, reason}) != 2 {
		t.Fatal("wrong count of endpoint transport refusals")
	}
	for _, tc := range []struct {
		name, body string
		detailed   bool
		fresh      int
		want       bool
	}{
		{"Reef", reef, false, 1, true},
		{"Squid", squid, true, 0, true},
		{"empty", "", false, 1, false},
		{"malformed", reef[:len(reef)-1], false, 1, false},
		{"stale log", reef, false, after - before, false},
		{"ambiguous log", reef, false, 2, false},
		{"other error", strings.Replace(reef, "InvalidArgument", "InvalidRequest", 1), false, 1, false},
		{"other reason", strings.Replace(reef, "</Error>", "<Message>invalid name</Message></Error>", 1), false, 1, false},
		{"missing detail", reef, true, 1, false},
		{"wrong format", squid, false, 1, false},
		{"other code", strings.Replace(squid, "InvalidArgument", "InvalidRequest", 1), true, 0, false},
		{"unrelated transport", strings.Replace(squid, topicTransportMessage, "other secure transport", 1), true, 0, false},
	} {
		if got := topicTransportRefused([]byte(tc.body), tc.detailed, tc.fresh); got != tc.want {
			t.Errorf("%s: transport refusal = %t, want %t", tc.name, got, tc.want)
		}
	}
}
