package integration_test

import (
	"encoding/json"
	"strings"
	"testing"
)

// The in-flight description is still undecoded. Only the identity and
// relevant events from the Reef operation dumps are retained here.
func TestLateAppendObservation(t *testing.T) {
	const pending = "osd_op(client.4262.0:1 2.0 2.f5014180 (undecoded) ondisk+write+known_if_redirected+supports_pool_eio e16)"
	const history = `{
		"description":"osd_op(client.4262.0:1 2.0 2:018280af:fixture::late:head [append 0~5] snapc 0=[] ondisk+write+known_if_redirected+supports_pool_eio e16)",
		"type_data":{"events":[
			{"event":"initiated","time":"2026-12-30T02:08:55.038442+0000"},
			{"event":"started","time":"2026-12-30T02:09:01.039353+0000"},
			{"event":"commit_sent","time":"2026-12-30T02:09:09.040736+0000"}
		]}}`
	decode := func(raw string) osdTrackedOp {
		t.Helper()
		var op osdTrackedOp
		if err := json.Unmarshal([]byte(raw), &op); err != nil {
			t.Fatal(err)
		}
		return op
	}
	record := decode(history)
	held := decode(history)
	held.Description = pending
	held.TypeData.Events = held.TypeData.Events[:1]
	receipt := lateAppendReceipt{
		Client: "client.4262", Sent: 1798596535.0380614, Completed: 1798596537.0383554,
		Return: -110, Callbacks: [][2]float64{{1798596537.038473, -110}}, Released: 1798596552.041986,
	}
	if !sameAppend(held, record, "2.0") {
		t.Fatal("lost the append across decoding")
	}
	if err := receipt.verify(record); err != nil {
		t.Fatal(err)
	}

	for _, change := range []struct{ from, to string }{
		{"client.4262", "client.42620"},
		{".0:1 ", ".0:12 "},
		{" 2.0 ", " 2.1 "},
		{"55.038442", "55.038443"},
		{"initiated", "unknown"},
	} {
		other := decode(strings.Replace(history, change.from, change.to, 1))
		if sameAppend(held, other, "2.0") {
			t.Errorf("accepted another request or incomplete identity: %+v", other)
		}
	}

	// A discarded append is the right request but cannot prove a commit.
	if !sameAppend(held, held, "2.0") || receipt.verify(held) == nil {
		t.Fatal("a matching undecoded write must fail the event check")
	}
	for _, change := range []struct{ from, to string }{
		{"initiated", "unknown"},
		{"02:08:55", "02:08:54"},
		{"02:08:55", "02:08:58"},
		{"started", "unknown"},
		{"commit_sent", "unknown"},
		{"02:09:01", "02:08:56"},
		{"02:09:09", "02:09:00"},
		{"02:09:09", "02:09:13"},
	} {
		if receipt.verify(decode(strings.Replace(history, change.from, change.to, 1))) == nil {
			t.Errorf("accepted missing or out-of-order evidence: %+v", change)
		}
	}
	wrong := receipt
	wrong.Return = 0
	if wrong.verify(record) == nil {
		t.Error("accepted a successful completion")
	}
	wrong = receipt
	wrong.Client = "client.42"
	if wrong.verify(record) == nil {
		t.Error("accepted a different writer's receipt")
	}
	for _, callbacks := range [][][2]float64{
		nil, {receipt.Callbacks[0], receipt.Callbacks[0]}, {{receipt.Completed, 0}}, {{receipt.Released, -110}},
	} {
		bad := receipt
		bad.Callbacks = callbacks
		if bad.verify(record) == nil {
			t.Errorf("accepted callbacks %v", callbacks)
		}
	}
}
