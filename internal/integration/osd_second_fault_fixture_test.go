//go:build all || (integration && (!ci || (ci_code && (!ci_batch || ci_batch_pure))))

//ci: timeout=20m job-timeout=30

package integration_test

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// secondFaultFakeRados stands in for the rados module with an in-memory store
// kept in a file, so the live writer's ledger and its oracle can be checked
// without a cluster. FAKE_MODE injects one failure at operation FAKE_AT:
// "before" raises a timeout without storing, "after" stores the object and then
// raises (a lost reply), "refuse" raises ENOSPC without storing. FAKE_CONNECT_DELAY
// (seconds) delays connect, as a slow child start would. It tests the writer's
// bookkeeping, not librados or Ceph behavior.
const secondFaultFakeRados = `import json, os, time

STORE = os.environ["FAKE_STORE"]
MODE = os.environ.get("FAKE_MODE", "")
AT = int(os.environ.get("FAKE_AT", "-1"))

class Error(Exception):
    def __init__(self, errno=0): self.errno = errno
class ObjectNotFound(Error): pass

def load():
    return json.load(open(STORE)) if os.path.exists(STORE) else {}

class Ioctx:
    writes = 0
    def __enter__(self): return self
    def __exit__(self, *a): return False
    def write_full(self, name, data):
        number = Ioctx.writes; Ioctx.writes += 1
        if number == AT and MODE == "before": raise Error(110)
        if number == AT and MODE == "refuse": raise Error(28)
        store = load(); store[name] = data.hex(); json.dump(store, open(STORE, "w"))
        if number == AT and MODE == "after": raise Error(110)
    def get_last_version(self): return 7
    def stat(self, name):
        store = load()
        if name not in store: raise ObjectNotFound(2)
        return len(store[name]) // 2, 0
    def read(self, name, length, offset): return bytes.fromhex(load()[name])

class Rados:
    def __init__(self, **kw): pass
    def connect(self): time.sleep(float(os.environ.get("FAKE_CONNECT_DELAY", "0")))
    def get_instance_id(self): return 4177
    def open_ioctx(self, pool): return Ioctx()
    def shutdown(self): pass
`

// secondFaultActorCommand is the actor on the fake rados module in dir.
func secondFaultActorCommand(t *testing.T, ctx context.Context, dir string, env []string, args ...string) *exec.Cmd {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "rados.py"), []byte(secondFaultFakeRados), 0o600); err != nil {
		t.Fatal(err)
	}
	argv := append([]string{"-I", "-c", "import sys; sys.path.insert(0, sys.argv.pop(1)); exec(sys.argv.pop(1))", dir, secondFaultActor}, args...)
	cmd := exec.CommandContext(ctx, "python3", argv...)
	cmd.Env = append(os.Environ(), append([]string{"FAKE_STORE=" + filepath.Join(dir, "store.json")}, env...)...)
	cmd.WaitDelay = 5 * time.Second
	return cmd
}

func runSecondFaultActor(t *testing.T, dir string, env []string, args ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if out, err := secondFaultActorCommand(t, ctx, dir, env, args...).CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
}

// secondFaultLedgerHasAck reports whether the ledger at path records an
// acknowledged operation. A missing file or a partly written last line is not
// yet one.
func secondFaultLedgerHasAck(path string) bool {
	data, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	for _, line := range strings.Split(string(data), "\n") {
		var event secondFaultEvent
		if json.Unmarshal([]byte(line), &event) == nil && event.Event == "ack" {
			return true
		}
	}
	return false
}

func readSecondFaultLedger(t *testing.T, path string) []secondFaultEvent {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var events []secondFaultEvent
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var event secondFaultEvent
		if err := json.Unmarshal([]byte(line), &event); err != nil {
			t.Fatal(err)
		}
		events = append(events, event)
	}
	return events
}

func TestSecondFaultWriterLedgerAndOracle(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("the writer's ledger check needs python3")
	}
	for name, tc := range map[string]struct {
		env     []string
		outcome string // outcome of operation 2
		present bool   // whether the fake store holds operation 2
	}{
		"all acknowledged":           {nil, opAcked, true},
		"reply lost after commit":    {[]string{"FAKE_MODE=after", "FAKE_AT=2"}, opUnknown, true},
		"timeout before commit":      {[]string{"FAKE_MODE=before", "FAKE_AT=2"}, opUnknown, false},
		"refused before application": {[]string{"FAKE_MODE=refuse", "FAKE_AT=2"}, opRefused, false},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			ledger := filepath.Join(dir, "ledger.jsonl")
			runSecondFaultActor(t, dir, tc.env, "actor", "pool", ledger, filepath.Join(dir, "stop"), "0.01", "5")
			events := readSecondFaultLedger(t, ledger)
			ops, err := secondFaultOps(events, true)
			if err != nil || len(ops) != 5 {
				t.Fatalf("%d operations: %v", len(ops), err)
			}
			intents := 0
			for _, event := range events {
				if event.Event == "intent" {
					intents++
				}
			}
			if intents != 5 {
				t.Fatalf("%d submissions, want 5 and no replay", intents)
			}
			for i, op := range ops {
				want := opAcked
				if i == 2 {
					want = tc.outcome
				}
				if op.Outcome != want || op.Seq != i {
					t.Fatalf("operation %d: %+v, want %s", i, op, want)
				}
			}
			names := make([]string, len(ops))
			for i, op := range ops {
				names[i] = op.Name
			}
			encoded, _ := json.Marshal(names)
			read := runSecondFaultReader(t, dir, string(encoded))
			if err := secondFaultVerify(ops, read); err != nil {
				t.Fatal(err)
			}
			if got := read[ops[2].Name]; got.Present == nil || *got.Present != tc.present {
				t.Fatalf("operation 2: readback %+v, want presence %t", got, tc.present)
			}
			mark := secondFaultCount(ops)
			wantAcked := 5
			if tc.outcome != opAcked {
				wantAcked = 4
			}
			if mark.Submitted != 5 || mark.Acked != wantAcked {
				t.Fatalf("watermark %+v", mark)
			}

			// Each corruption of the readback must fail the oracle.
			for what, mutate := range map[string]func(map[string]secondFaultObject){
				"acknowledged object missing": func(m map[string]secondFaultObject) { m[ops[0].Name] = secondFaultObject{} },
				"acknowledged object torn": func(m map[string]secondFaultObject) {
					o := m[ops[1].Name]
					o.SHA256, o.DataLen = "0000", o.DataLen-1
					m[ops[1].Name] = o
				},
				"acknowledged object replaced": func(m map[string]secondFaultObject) {
					o := m[ops[3].Name]
					o.SHA256 = "0000"
					m[ops[3].Name] = o
				},
				"object not read": func(m map[string]secondFaultObject) { delete(m, ops[4].Name) },
			} {
				broken := map[string]secondFaultObject{}
				for k, v := range read {
					broken[k] = v
				}
				mutate(broken)
				if secondFaultVerify(ops, broken) == nil {
					t.Errorf("%s was accepted", what)
				}
			}
			if tc.outcome == opUnknown {
				torn := map[string]secondFaultObject{}
				for k, v := range read {
					torn[k] = v
				}
				torn[ops[2].Name] = secondFaultObject{Present: new(true), Size: ops[2].Bytes, DataLen: ops[2].Bytes, SHA256: "0000"}
				if secondFaultVerify(ops, torn) == nil {
					t.Error("an unknown outcome that reads back torn was accepted")
				}
			}
			if tc.outcome == opRefused {
				present := map[string]secondFaultObject{}
				for k, v := range read {
					present[k] = v
				}
				present[ops[2].Name] = secondFaultObject{Present: new(true), Size: ops[2].Bytes, DataLen: ops[2].Bytes, SHA256: ops[2].SHA256}
				if secondFaultVerify(ops, present) == nil {
					t.Error("a refused write that is present was accepted")
				}
			}
		})
	}
}

func TestSecondFaultReadbackRequiresObservedPresence(t *testing.T) {
	for name, data := range map[string]string{
		"missing entry":   `{}`,
		"null entry":      `{"object":null}`,
		"empty entry":     `{"object":{}}`,
		"null field":      `{"object":{"present":null}}`,
		"observed absent": `{"object":{"present":false}}`,
	} {
		t.Run(name, func(t *testing.T) {
			var read map[string]secondFaultObject
			if err := json.Unmarshal([]byte(data), &read); err != nil {
				t.Fatal(err)
			}
			for _, outcome := range []string{opUnknown, opRefused} {
				err := secondFaultVerify([]secondFaultOp{{Name: "object", Outcome: outcome}}, read)
				if (err == nil) != (name == "observed absent") {
					t.Errorf("%s: %v", outcome, err)
				}
			}
		})
	}
}

func runSecondFaultReader(t *testing.T, dir, names string) map[string]secondFaultObject {
	t.Helper()
	argv := []string{"-I", "-c", "import sys; sys.path.insert(0, sys.argv.pop(1)); exec(sys.argv.pop(1))", dir, secondFaultActor, "read", "pool", names}
	cmd := exec.Command("python3", argv...)
	cmd.Env = append(os.Environ(), "FAKE_STORE="+filepath.Join(dir, "store.json"))
	out, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	var read map[string]secondFaultObject
	if err := json.Unmarshal(out, &read); err != nil {
		t.Fatalf("%s: %v", out, err)
	}
	return read
}

func TestSecondFaultWriterStopsOnItsStopFile(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("the writer's ledger check needs python3")
	}
	// The stop file is written only after the ledger records an acknowledged
	// operation, so the run has at least one whatever the child's start-up
	// time. The delayed connect is longer than any fixed stop timer this test
	// could use, and must still yield an acknowledged operation.
	for name, delay := range map[string]string{"prompt start": "0", "delayed start": "1.5"} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			ledger, stop := filepath.Join(dir, "ledger.jsonl"), filepath.Join(dir, "stop")
			const bound = 100000
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			cmd := secondFaultActorCommand(t, ctx, dir, []string{"FAKE_CONNECT_DELAY=" + delay},
				"actor", "pool", ledger, stop, "0.05", strconv.Itoa(bound))
			var out strings.Builder
			cmd.Stdout, cmd.Stderr = &out, &out
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			// Every exit from this subtest, Fatal included, cancels and reaps
			// the child before TempDir cleanup removes its ledger and stop
			// file. exited records that a branch already received from done.
			exited := false
			defer func() {
				if !exited {
					cancel()
					if err := <-done; err != nil {
						t.Logf("the actor stopped by cancellation: %v", err)
					}
				}
			}()
			poll := time.NewTicker(10 * time.Millisecond)
			defer poll.Stop()
			startup := time.NewTimer(30 * time.Second)
			defer startup.Stop()
			for !secondFaultLedgerHasAck(ledger) {
				select {
				case err := <-done:
					exited = true
					t.Fatalf("the actor exited before its first acknowledgement: %v: %s", err, out.String())
				case <-startup.C:
					cancel()
					err := <-done
					exited = true
					t.Fatalf("no acknowledged operation within 30 s: %v: %s", err, out.String())
				case <-poll.C:
				}
			}
			if err := os.WriteFile(stop, nil, 0o600); err != nil {
				t.Fatal(err)
			}
			err := <-done
			exited = true
			if err != nil {
				t.Fatalf("%v: %s", err, out.String())
			}
			events := readSecondFaultLedger(t, ledger)
			ops, err := secondFaultOps(events, true)
			if err != nil || len(ops) == 0 || len(ops) >= bound {
				t.Fatalf("%d operations: %v", len(ops), err)
			}
			last := events[len(events)-1]
			if last.Event != "stopped" || last.Seq != len(ops) || !last.StopFile {
				t.Fatalf("last record %+v for %d operations", last, len(ops))
			}
			if events[0].Event != "start" || events[0].Client != "client.4177" {
				t.Fatalf("first record %+v", events[0])
			}
			if mark := secondFaultCount(ops); mark.Acked != len(ops) {
				t.Fatalf("watermark %+v of %d operations", mark, len(ops))
			}
		})
	}
}

func TestSecondFaultLedgerRules(t *testing.T) {
	intent := func(seq int) secondFaultEvent {
		return secondFaultEvent{Event: "intent", Object: "live-" + strconv.Itoa(seq), Seq: seq, Bytes: 10, SHA256: "ab"}
	}
	ack := func(seq int) secondFaultEvent {
		return secondFaultEvent{Event: "ack", Object: "live-" + strconv.Itoa(seq)}
	}
	fail := func(seq, errno int) secondFaultEvent {
		return secondFaultEvent{Event: "error", Object: "live-" + strconv.Itoa(seq), Errno: errno}
	}
	start, stop := secondFaultEvent{Event: "start"}, secondFaultEvent{Event: "stopped"}
	for name, tc := range map[string]struct {
		events  []secondFaultEvent
		final   bool
		wantErr bool
		want    secondFaultMark
	}{
		"empty ledger":                  {nil, false, false, secondFaultMark{}},
		"open call, not final":          {[]secondFaultEvent{start, intent(0)}, false, false, secondFaultMark{Submitted: 1, Outstanding: 1}},
		"open call at the end is lost":  {[]secondFaultEvent{start, intent(0), stop}, true, false, secondFaultMark{Submitted: 1, Unknown: 1}},
		"acknowledged then refused":     {[]secondFaultEvent{start, intent(0), ack(0), intent(1), fail(1, 28), stop}, true, false, secondFaultMark{Submitted: 2, Acked: 1, Refused: 1}},
		"timeout stays unknown":         {[]secondFaultEvent{start, intent(0), fail(0, 110), stop}, true, false, secondFaultMark{Submitted: 1, Unknown: 1}},
		"error without an errno":        {[]secondFaultEvent{start, intent(0), fail(0, 0), stop}, true, false, secondFaultMark{Submitted: 1, Unknown: 1}},
		"replayed submission":           {[]secondFaultEvent{start, intent(0), fail(0, 110), intent(0)}, false, true, secondFaultMark{}},
		"terminal without a submission": {[]secondFaultEvent{start, ack(0)}, false, true, secondFaultMark{}},
		"two terminals":                 {[]secondFaultEvent{start, intent(0), ack(0), fail(0, 110)}, false, true, secondFaultMark{}},
		"overlapping submissions":       {[]secondFaultEvent{start, intent(0), intent(1)}, false, true, secondFaultMark{}},
		"sequence gap":                  {[]secondFaultEvent{start, intent(1)}, false, true, secondFaultMark{}},
		"final without a stop record":   {[]secondFaultEvent{start, intent(0), ack(0)}, true, true, secondFaultMark{}},
		"record after the stop":         {[]secondFaultEvent{start, stop, intent(0)}, true, true, secondFaultMark{}},
		"acknowledgment with an error":  {[]secondFaultEvent{start, intent(0), {Event: "ack", Object: "live-0", Ret: -5}}, false, true, secondFaultMark{}},
		"submission without a digest":   {[]secondFaultEvent{start, {Event: "intent", Object: "live-0", Bytes: 10}}, false, true, secondFaultMark{}},
		"second start":                  {[]secondFaultEvent{start, intent(0), start}, false, true, secondFaultMark{}},
		"unknown record kind":           {[]secondFaultEvent{start, {Event: "retry", Object: "live-0"}}, false, true, secondFaultMark{}},
	} {
		ops, err := secondFaultOps(tc.events, tc.final)
		if (err != nil) != tc.wantErr {
			t.Errorf("%s: error %v", name, err)
			continue
		}
		if err == nil && secondFaultCount(ops) != tc.want {
			t.Errorf("%s: watermark %+v, want %+v", name, secondFaultCount(ops), tc.want)
		}
	}
	// An operation still open at readback has no outcome to check against.
	open, _ := secondFaultOps([]secondFaultEvent{start, intent(0)}, false)
	if secondFaultVerify(open, map[string]secondFaultObject{"live-0": {}}) == nil {
		t.Error("an outstanding operation passed the oracle")
	}
}

func TestSecondFaultWriterAdvanceNeedsTheConfirmedBaseline(t *testing.T) {
	// Two acknowledgments arrived between the pre-stop read and the confirmed
	// outage, and nothing after it.
	pre, now := secondFaultMark{Acked: 3}, secondFaultMark{Acked: 5}
	if !secondFaultAdvanced(pre, now, 2) {
		t.Fatal("the control must show that the pre-stop baseline is satisfied by pre-outage acknowledgments")
	}
	mark := pre
	confirmed, after := secondFaultAfterConfirmation(func() { mark = now }, func() secondFaultMark { return mark }, func(baseline secondFaultMark) secondFaultMark {
		if secondFaultAdvanced(baseline, now, 2) {
			t.Fatal("only acknowledgments before the confirmed outage were accepted")
		}
		return secondFaultMark{Acked: now.Acked + 2}
	})
	if confirmed != now || !secondFaultAdvanced(confirmed, after, 2) {
		t.Fatalf("confirmed %+v, after %+v", confirmed, after)
	}
	if !secondFaultAdvanced(confirmed, secondFaultMark{Acked: 7}, 2) || secondFaultAdvanced(confirmed, secondFaultMark{Acked: 6}, 2) {
		t.Fatal("exactly two acknowledgments after the baseline are required")
	}
}

func TestSecondFaultReplicatedDispatchRequiresFreshUnfinishedTransfer(t *testing.T) {
	initial := newProgressSample()
	base, err := backfillHeld(initial.parse(t), 3)
	if err != nil {
		t.Fatal(err)
	}
	eligible := initial
	eligible.cursor, eligible.inFlight = "3:2c4b7d11::::live-0003:head", []string{"3:2c4b7d11::::live-0004:head"}
	completed, changed := eligible, eligible
	completed.cursor, changed.interval = "MAX", eligible.interval+1
	if verdict, why := backfillProgress(base, eligible.parse(t)); verdict != progressReached {
		t.Fatalf("earlier gate is not reached: %s: %s", verdict, why)
	}
	captured := secondFaultInstance{Running: true, Pid: 40, StartedAt: "t0"}
	for _, tc := range []struct {
		name    string
		fresh   progressSample
		current secondFaultInstance
		wantErr string
	}{
		{"still in progress", eligible, captured, ""},
		{"completed during the ledger read", completed, captured, "unfinished progress"},
		{"interval changed during the ledger read", changed, captured, "unfinished progress"},
		{"restarted during the progress query", eligible, secondFaultInstance{Running: true, Pid: 41, StartedAt: "t1"}, "post-query Stop admission"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := tc.fresh.json(t)
			queried, inspected, stopped := false, false, false
			err := secondFaultReplicatedDispatch(base, captured, func() ([]byte, error) {
				queried = true
				return doc, nil
			}, func() secondFaultInstance {
				if !queried {
					t.Fatal("instance checked before the fresh progress query")
				}
				inspected = true
				return tc.current
			}, func(admitted secondFaultInstance, raw []byte) error {
				if !inspected || admitted != captured || string(raw) != string(doc) {
					t.Fatalf("Stop lacks fresh admission or readback: %+v %s", admitted, raw)
				}
				stopped = true
				return nil
			})
			if tc.wantErr == "" {
				if err != nil || !stopped {
					t.Fatalf("eligible dispatch: stopped %t: %v", stopped, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantErr) || stopped {
				t.Fatalf("inadmissible dispatch: stopped %t: %v, want %q", stopped, err, tc.wantErr)
			}
		})
	}
}

func TestSecondFaultStopAdmission(t *testing.T) {
	running := secondFaultInstance{Running: true, Pid: 40, StartedAt: "t0"}
	if err := secondFaultAdmitStop(running, running); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct{ captured, now secondFaultInstance }{
		"already exited":         {running, secondFaultInstance{Pid: 0, StartedAt: "t0"}},
		"exited and OOM killed":  {running, secondFaultInstance{OOMKilled: true, StartedAt: "t0"}},
		"restarted":              {running, secondFaultInstance{Running: true, Pid: 41, StartedAt: "t1"}},
		"same pid, new start":    {running, secondFaultInstance{Running: true, Pid: 40, StartedAt: "t1"}},
		"captured while stopped": {secondFaultInstance{StartedAt: "t0"}, running},
		"captured without a pid": {secondFaultInstance{Running: true}, running},
	} {
		if secondFaultAdmitStop(tc.captured, tc.now) == nil {
			t.Errorf("%s was admitted", name)
		}
	}
}

func TestSecondFaultSettings(t *testing.T) {
	names := []string{"osd_op_queue", "osd_recovery_sleep", "osd_recovery_sleep_degraded"}
	for n := 0; n <= len(names); n++ {
		settings, err := secondFaultSettings(names[:n])
		if n < 2 {
			if err == nil {
				t.Errorf("accepted %v", names[:n])
			}
			continue
		}
		if err != nil || len(settings) != n {
			t.Fatalf("settings %v: %v", settings, err)
		}
		for i, setting := range settings {
			if setting.Name != names[i] || setting.Section != "osd" || setting.Value != []string{"wpq", "0.5", "0.5"}[i] {
				t.Errorf("wrong setting for %s", names[i])
			}
		}
	}
}
