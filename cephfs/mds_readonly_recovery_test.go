package cephfs

import (
	"strings"
	"testing"
)

func TestReadOnlyRetryReportsUnconfirmedRequest(t *testing.T) {
	_, ctr, active, _ := readOnlyFixture(t)
	ctr.lostReply = true
	fault, err := active.ForceReadOnly(t.Context())
	if err == nil || fault == nil {
		t.Fatal("expected an uncertain fault")
	}
	again, err := active.ForceReadOnly(t.Context())
	if again == nil || again.state != fault.state || err == nil || !strings.Contains(err.Error(), "requested but not confirmed") {
		t.Fatalf("retry after lost reply: fault=%v err=%v", again, err)
	}
}
