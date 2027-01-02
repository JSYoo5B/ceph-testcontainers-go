package integration_test

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// The ledger lives in the client, outside the killed OSD. It is an observation
// channel, not part of the store whose durability the scenario inspects. Each
// mutation is submitted once; the actor never reconnects or retries it.
//
//go:embed scripts/abrupt_write.py
var abruptWriteScript string

// abruptWriteEvent is one ledger record. Events are "intent" (before the API
// call), "api_return" (the call returned, or raised Error), "completed" (the
// completion became observable, with its return code), "callback" (the
// completion callback was delivered) and "channel" (the writer ended and
// reports what it did not see). The writer never retries or resubmits.
type abruptWriteEvent struct {
	Event      string   `json:"event"`
	NS         int64    `json:"ns"`
	CallbackNS int64    `json:"callback_ns"`
	Object     string   `json:"object"`
	Client     string   `json:"client"`
	Ret        int      `json:"ret"`
	Seq        int      `json:"seq"`
	Bytes      int      `json:"bytes"`
	SHA256     string   `json:"sha256"`
	Error      string   `json:"error"`
	Via        string   `json:"via"`
	Pending    []string `json:"pending"`
	Callbacks  []string `json:"callbacks"`
	Stopped    bool     `json:"stopped"`
}

type abruptObjectState struct {
	Present bool   `json:"present"`
	Size    int    `json:"size"`
	SHA256  string `json:"sha256"`
	Version uint64 `json:"version"`
	Mtime   string `json:"mtime"`
	DataLen int    `json:"data_len"`
}

func abruptPhase(t *testing.T, ctx context.Context, cluster *ceph.Container, client testcontainers.Container, phase, pool, path string, out any) []byte {
	t.Helper()
	result, err := cluster.RunNativeCommand(ctx, client, abruptCommand(phase, pool, path))
	if err != nil || !result.Complete() || result.ExitCode != 0 {
		t.Fatalf("abrupt phase %s error=%v exit=%d complete=%t stdout=%s stderr=%s", phase, err, result.ExitCode, result.Complete(), result.Stdout, result.Stderr)
	}
	if out != nil {
		if err := json.Unmarshal(result.Stdout, out); err != nil {
			t.Fatalf("abrupt phase %s JSON %s: %v", phase, result.Stdout, err)
		}
	}
	return result.Stdout
}

func abruptCommand(phase, pool, path string) ceph.NativeCommand {
	return ceph.NativeCommand{Argv: []string{"python3", "-c", abruptWriteScript, phase, pool, path}, Timeout: 3 * time.Minute, MaxStdout: 1 << 20, MaxStderr: 1 << 20, Label: "abrupt write " + phase}
}

func abruptLedger(t *testing.T, ctx context.Context, cluster *ceph.Container, client testcontainers.Container, pool, path string) []abruptWriteEvent {
	t.Helper()
	var events []abruptWriteEvent
	abruptPhase(t, ctx, cluster, client, "ledger", pool, path, &events)
	return events
}

// abruptOverlap requires two distinct submissions whose intent and API return
// precede the kill request, and that no completion or callback is recorded
// before the observed exit. A completion inside the kill RPC is a race, not a
// passed window. A completion after the exit is the original outcome and a
// missing one stays unknown.
func abruptOverlap(events []abruptWriteEvent, beforeKill, afterExit int64) error {
	if beforeKill <= 0 || afterExit <= beforeKill {
		return fmt.Errorf("invalid kill clock interval")
	}
	intent, returned := map[string]bool{}, map[string]bool{}
	for _, event := range events {
		switch event.Event {
		case "intent":
			if event.NS <= 0 || event.NS >= beforeKill || intent[event.Object] || (event.Object != "fresh" && event.Object != "replacement") {
				return fmt.Errorf("invalid or repeated submission intent %+v", event)
			}
			intent[event.Object] = true
		case "api_return":
			if !intent[event.Object] || returned[event.Object] || event.NS >= beforeKill || event.Error != "" {
				return fmt.Errorf("submission did not return cleanly before the kill request %+v", event)
			}
			returned[event.Object] = true
		case "completed":
			if !returned[event.Object] || event.NS <= afterExit {
				return fmt.Errorf("completion preceded observed exit or raced with kill %+v", event)
			}
		case "callback":
			if !returned[event.Object] || event.CallbackNS <= afterExit {
				return fmt.Errorf("callback preceded observed exit or raced with kill %+v", event)
			}
		}
	}
	if len(returned) != 2 {
		return fmt.Errorf("need both submitted operations, got %d", len(returned))
	}
	return nil
}

// abruptChannel names the state of the writers' callback channels, apart from
// the outcome of any request: "complete" when both writers ended after seeing
// their completion and delivered callback, "incomplete" when a writer ended
// with its request outstanding or its callback missing, or only one reported,
// and "missing" when none reported (for example because they were killed).
func abruptChannel(events []abruptWriteEvent) string {
	reports, complete := 0, 0
	for _, event := range events {
		if event.Event != "channel" {
			continue
		}
		reports++
		if len(event.Pending) == 0 && len(event.Callbacks) == 1 {
			complete++
		}
	}
	switch {
	case reports == 0:
		return "missing"
	case reports == 2 && complete == 2:
		return "complete"
	}
	return "incomplete"
}

// abruptWitness is the native request of one writer client on a single-copy
// PG. The OSD does not mark such a write "waiting for sub ops". While a request
// is held in dispatch it is also still undecoded, so the OSD names neither the
// object nor the operations; the request is bound to its object by the client:
// each writer is a client of its own that submits exactly one request to one
// object, and the ledger records which. Its full request ID, flag point and
// events are kept. It does not show that the write is uncommitted or that it
// stays outstanding while the daemon is killed.
type abruptWitness struct {
	Object  string   `json:"object"`
	Client  string   `json:"client"`
	Request string   `json:"request"`
	Decoded bool     `json:"decoded"`
	Flag    string   `json:"flag_point"`
	Events  []string `json:"events"`
}

// abruptFindWitness returns the one write request of client in a
// dump_ops_in_flight output, bound to object. No request is not yet a witness.
// Several requests, an unreadable dump, a request to another PG, one that is
// not a write, or one that names another object once it is decoded refuse
// admission, because the phase would not be proven.
func abruptFindWitness(data []byte, object, client, pg string) (abruptWitness, bool, error) {
	var dump struct {
		Ops []heldOp `json:"ops"`
	}
	if err := json.Unmarshal(data, &dump); err != nil {
		return abruptWitness{}, false, fmt.Errorf("dump_ops_in_flight: %w", err)
	}
	var found []heldOp
	for _, op := range dump.Ops {
		if strings.HasPrefix(op.Description, "osd_op(") && strings.HasPrefix(op.Request(), client+".") {
			found = append(found, op)
		}
	}
	switch len(found) {
	case 0:
		return abruptWitness{}, false, nil
	case 1:
	default:
		return abruptWitness{}, false, fmt.Errorf("%d requests of %s are in flight, not one", len(found), client)
	}
	op := found[0]
	if !strings.Contains(op.Description, " "+pg+" ") || !strings.Contains(op.Description, "write") {
		return abruptWitness{}, false, fmt.Errorf("request %q of %s is not a write to PG %s", op.Request(), client, pg)
	}
	decoded := strings.Contains(op.Description, ":::")
	if decoded && !strings.Contains(op.Description, ":::"+object+":head") {
		return abruptWitness{}, false, fmt.Errorf("request %q of %s names another object than %s", op.Request(), client, object)
	}
	return abruptWitness{Object: object, Client: client, Request: op.Request(), Decoded: decoded, Flag: op.TypeData.FlagPoint, Events: op.Events()}, true, nil
}

// abruptWitness reads the OSD's in-flight operations once and returns the
// witness of client for object, if it has one. The daemon's process generation
// must be the same before and after the dump.
func abruptWitnessOf(t *testing.T, ctx context.Context, cluster *ceph.Container, docker *mobycl.Client, osd *ceph.OSDContainer, daemon, pg, object, client string) (abruptWitness, bool) {
	t.Helper()
	before := osdMemoryInspect(t, ctx, docker, osd.GetContainerID())
	data, err := harness.AdminSocket(ctx, cluster, daemon, "dump_ops_in_flight")
	if err != nil {
		t.Fatal("abrupt in-flight observation", err)
	}
	after := osdMemoryInspect(t, ctx, docker, osd.GetContainerID())
	if !before.State.Running || before.State.Pid != after.State.Pid || before.State.StartedAt != after.State.StartedAt {
		t.Fatalf("daemon generation changed while its requests were read: %+v then %+v", before.State, after.State)
	}
	witness, ok, err := abruptFindWitness(data, object, client, pg)
	if err != nil {
		t.Fatal("abrupt request witness refused", err)
	}
	abruptLastDump = abruptDescriptions(data)
	return witness, ok
}

// abruptLastDump is the latest dump's request descriptions, for the failure
// message of a phase that was not observed. It holds no object data.
var abruptLastDump []string

func abruptDescriptions(data []byte) []string {
	var dump struct {
		Ops []heldOp `json:"ops"`
	}
	_ = json.Unmarshal(data, &dump)
	var out []string
	for _, op := range dump.Ops {
		if len(out) == 8 {
			break
		}
		out = append(out, fmt.Sprintf("%s flag=%q events=%v", op.Description, op.TypeData.FlagPoint, op.Events()))
	}
	return out
}

func abruptDispatchDelay(t *testing.T, ctx context.Context, cluster *ceph.Container, osd string) func() {
	t.Helper()
	var handles []*override.ConfigHandle
	restore := func() {
		for i := len(handles) - 1; i >= 0; i-- {
			cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
			if err := handles[i].Restore(cleanup); err != nil {
				t.Error("dispatch delay restore", err)
			}
			cancel()
		}
		handles = nil
	}
	t.Cleanup(restore)
	for _, setting := range []ceph.ConfigSetting{
		{Section: osd, Name: "osd_debug_inject_dispatch_delay_duration", Value: "30"},
		{Section: osd, Name: "osd_debug_inject_dispatch_delay_probability", Value: "1"},
	} {
		handle, err := override.SetConfig(ctx, cluster, setting)
		if handle != nil {
			handles = append(handles, handle)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	// The central setting reaches a running daemon asynchronously. Require the
	// daemon's own value before any request is submitted, so that a request is
	// never counted against a delay that is not in effect yet.
	for _, setting := range []ceph.ConfigSetting{
		{Name: "osd_debug_inject_dispatch_delay_duration", Value: "30"},
		{Name: "osd_debug_inject_dispatch_delay_probability", Value: "1"},
	} {
		deadline := time.Now().Add(time.Minute)
		for {
			out, err := harness.AdminSocket(ctx, cluster, osd, "config", "get", setting.Name)
			var reply map[string]string
			if err == nil && json.Unmarshal(out, &reply) == nil && abruptSameNumber(reply[setting.Name], setting.Value) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("daemon %s did not apply %s=%s: %s %v", osd, setting.Name, setting.Value, out, err)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	return restore
}

// abruptSameNumber compares two decimal renderings, such as "30.000000" and "30".
func abruptSameNumber(a, b string) bool {
	x, errA := strconv.ParseFloat(a, 64)
	y, errB := strconv.ParseFloat(b, 64)
	return errA == nil && errB == nil && x == y
}

// abruptSuccesses returns the objects whose original request is known to have
// succeeded, from its completion record or, when the writer stopped before it
// could record one, from its callback's return code.
func abruptSuccesses(events []abruptWriteEvent) map[string]bool {
	known := map[string]bool{}
	for _, event := range events {
		if (event.Event == "completed" || event.Event == "callback") && event.Ret == 0 {
			known[event.Object] = true
		}
	}
	return known
}

// abruptVerifyOutcomes checks the recovered objects against the original
// outcomes. A known success must read back with exactly its submitted bytes;
// an unknown outcome is not checked here, because the read phase already
// accepts only the old or the submitted whole value.
func abruptVerifyOutcomes(events []abruptWriteEvent, recovered map[string]abruptObjectState) error {
	for object := range abruptSuccesses(events) {
		for _, submission := range events {
			if submission.Event != "intent" || submission.Object != object {
				continue
			}
			state := recovered[object]
			if !state.Present || state.SHA256 != submission.SHA256 || state.Size != submission.Bytes {
				return fmt.Errorf("a successful original request for %s lost its submitted bytes: %+v", object, state)
			}
		}
	}
	return nil
}
