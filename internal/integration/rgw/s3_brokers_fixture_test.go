package rgw_test

import (
	"strings"
	"testing"
)

func TestBrokerTransportRefusal(t *testing.T) {
	const quincy = "<Error><Code>InvalidInput</Code><RequestId>request</RequestId><HostId>host</HostId></Error>"
	const reef = "<Error><Code>InvalidArgument</Code><Message></Message></Error>"
	const squid = "<ErrorResponse><Error><Code>InvalidArgument</Code><Message>Topic contains secrets that must be transmitted over a secure transport</Message></Error></ErrorResponse>"
	const password = "1 endpoint validation error: sending password over insecure transport"
	const reason = "1 endpoint validation error: sending secrets over insecure transport"
	before := transportRefusals([]string{password})
	after := transportRefusals([]string{password, "1 endpoint validation error: malformed endpoint URL: example"})
	if before != 1 || after != before || transportRefusals([]string{password, reason}) != 2 {
		t.Fatal("wrong count of endpoint transport refusals")
	}
	for _, tc := range []struct {
		name, body, code string
		detailed         bool
		fresh            int
		want             bool
	}{
		{"Quincy", quincy, "InvalidInput", false, 1, true},
		{"Quincy stale log", quincy, "InvalidInput", false, after - before, false},
		{"Quincy unrelated response", "<Error><Code>InvalidRequest</Code></Error>", "InvalidInput", false, 1, false},
		{"Quincy trailing error", quincy + reef, "InvalidInput", false, 1, false},
		{"Quincy ambiguous log", quincy, "InvalidInput", false, 2, false},
		{"Quincy wrong code", reef, "InvalidInput", false, 1, false},
		{"Quincy wrong reason", "<Error><Code>InvalidInput</Code><Message>invalid name</Message></Error>", "InvalidInput", false, 1, false},
		{"Quincy duplicate code", "<Error><Code>Other</Code><Code>InvalidInput</Code></Error>", "InvalidInput", false, 1, false},
		{"Quincy wrong envelope", "<ErrorResponse><Error><Code>InvalidInput</Code></Error></ErrorResponse>", "InvalidInput", false, 1, false},
		{"Reef wrong code", quincy, "InvalidArgument", false, 1, false},
		{"Reef", reef, "InvalidArgument", false, 1, true},
		{"Squid", squid, "InvalidArgument", true, 0, true},
		{"empty", "", "InvalidArgument", false, 1, false},
		{"malformed", reef[:len(reef)-1], "InvalidArgument", false, 1, false},
		{"stale log", reef, "InvalidArgument", false, after - before, false},
		{"ambiguous log", reef, "InvalidArgument", false, 2, false},
		{"other error", strings.Replace(reef, "InvalidArgument", "InvalidRequest", 1), "InvalidArgument", false, 1, false},
		{"other reason", strings.Replace(reef, "</Message>", "invalid name</Message>", 1), "InvalidArgument", false, 1, false},
		{"missing detail", reef, "InvalidArgument", true, 1, false},
		{"wrong format", squid, "InvalidArgument", false, 1, false},
		{"other code", strings.Replace(squid, "InvalidArgument", "InvalidRequest", 1), "InvalidArgument", true, 0, false},
		{"unrelated transport", strings.Replace(squid, topicTransportMessage, "other secure transport", 1), "InvalidArgument", true, 0, false},
	} {
		if got := topicTransportRefused([]byte(tc.body), tc.code, tc.detailed, tc.fresh); got != tc.want {
			t.Errorf("%s: transport refusal = %t, want %t", tc.name, got, tc.want)
		}
	}
}
