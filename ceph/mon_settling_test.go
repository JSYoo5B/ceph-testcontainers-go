package ceph

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/testcontainers/testcontainers-go"
)

// settlingFake answers the commands of monitorSettling for two MONs, a and b.
// elections lists the election epoch that each quorum_status read returns in
// turn; barrierReaches lists the MONs that each barrier CLI logs reaching.
type settlingFake struct {
	t              *testing.T
	nonce          string
	elections      []int
	barrierReaches map[string][]string
	commands       []string
}

var settlingFakeIPs = map[string]string{"a": "10.0.0.1", "b": "10.0.0.2"}

func (f *settlingFake) settling() monitorSettling {
	return monitorSettling{command: f.command, commandResult: f.commandResult,
		commandIn: func(ctx context.Context, _ testcontainers.Container, argv ...string) ([]byte, error) {
			return f.command(ctx, argv...)
		}}
}

func (f *settlingFake) command(_ context.Context, argv ...string) ([]byte, error) {
	line := strings.Join(argv, " ")
	f.commands = append(f.commands, line)
	switch {
	case argv[0] == "sh":
		return []byte(f.nonce), nil
	case strings.Contains(line, "quorum_status"):
		if len(f.elections) == 0 {
			f.t.Fatal("unexpected quorum_status read")
		}
		election := f.elections[0]
		f.elections = f.elections[1:]
		var mons []string
		for _, name := range []string{"a", "b"} {
			mons = append(mons, fmt.Sprintf(`{"name":%q,"public_addrs":{"addrvec":[{"type":"v2","addr":"%s:3300","nonce":0}]}}`, name, settlingFakeIPs[name]))
		}
		return fmt.Appendf(nil, `{"election_epoch":%d,"quorum_names":["a","b"],"quorum_leader_name":"a","monmap":{"fsid":"9b2d8f1e-0c5a-4f3e-8a6b-1d2c3e4f5a6b","epoch":3,"mons":[%s]}}`, election, strings.Join(mons, ",")), nil
	case strings.Contains(line, " sessions "):
		return []byte(`[]`), nil
	case strings.Contains(line, "auth rm"):
		return nil, nil
	}
	f.t.Fatalf("unexpected command %q", line)
	return nil, nil
}

func (f *settlingFake) commandResult(_ context.Context, _, _ int, argv ...string) (supervised.Result, error) {
	line := strings.Join(argv, " ")
	f.commands = append(f.commands, line)
	if !strings.Contains(line, "auth add") {
		f.t.Fatalf("unexpected supervised command %q", line)
	}
	target := ""
	for name, ip := range settlingFakeIPs {
		if strings.Contains(line, "--mon_host_override [v2:"+ip+":3300]") {
			target = name
		}
	}
	var log []string
	for _, name := range f.barrierReaches[target] {
		log = append(log, fmt.Sprintf("monclient(hunting): picked mon.%s con 0x1 addr [v2:%s:3300/0]", name, settlingFakeIPs[name]))
	}
	return supervised.Result{Stderr: []byte(strings.Join(log, "\n"))}, nil
}

func nonceFiles(paths ...string) []mutationClient {
	var clients []mutationClient
	for _, path := range paths {
		clients = append(clients, mutationClient{containerFile: containerFile{path: path}})
	}
	return clients
}

func TestMonitorSettlingSkipsClientsThatNeverConnected(t *testing.T) {
	f := &settlingFake{t: t}
	if err := f.settling().settle(t.Context(), nonceFiles("/tmp/a.nonce", "/tmp/b.nonce")); err != nil {
		t.Fatal(err)
	}
	if len(f.commands) != 2 {
		t.Fatalf("a client that stored no nonce sent no command, so only its file is read; ran %q", f.commands)
	}
}

func TestMonitorSettlingPassesEveryMONAloneUnderOneQuorum(t *testing.T) {
	f := &settlingFake{t: t, nonce: "7", elections: []int{5, 5}, barrierReaches: map[string][]string{"a": {"a"}, "b": {"b"}}}
	if err := f.settling().settle(t.Context(), nonceFiles("/tmp/a.nonce")); err != nil {
		t.Fatal(err)
	}
	barriers := 0
	for _, line := range f.commands {
		if strings.Contains(line, "auth add") {
			barriers++
		}
	}
	if barriers != 2 {
		t.Fatalf("every MON needs its own barrier, ran %d", barriers)
	}
}

func TestMonitorSettlingRefusesAQuorumChange(t *testing.T) {
	f := &settlingFake{t: t, nonce: "7", elections: []int{5, 6}, barrierReaches: map[string][]string{"a": {"a"}, "b": {"b"}}}
	err := f.settling().settle(t.Context(), nonceFiles("/tmp/a.nonce"))
	if err == nil || !strings.Contains(err.Error(), "the quorum changed while settling") {
		t.Fatalf("an election during settling must refuse, got %v", err)
	}
}

func TestMonitorSettlingRefusesABarrierThatReachedAnotherMON(t *testing.T) {
	f := &settlingFake{t: t, nonce: "7", elections: []int{5}, barrierReaches: map[string][]string{"a": {"a", "b"}, "b": {"b"}}}
	err := f.settling().settle(t.Context(), nonceFiles("/tmp/a.nonce"))
	if err == nil || !strings.Contains(err.Error(), "did not reach mon.a alone") {
		t.Fatalf("a barrier that reached a second MON proves nothing, got %v", err)
	}
}

// Incomplete native replies cannot advance to an auth barrier. A later
// complete observation may settle the same stopped client.
func TestMonitorSettlingRequiresCompleteSessionEvidence(t *testing.T) {
	for _, data := range []string{`null`, `[{}]`, `[null]`, `[{"entity_name":"client.probe","con_type":"client","global_id":7,"addrs":{"addrvec":[{"nonce":"7"}]}}]`, `[{"entity_name":"client.probe","con_type":"client","global_id":7,"addrs":{"addrvec":[{"nonce":7}]}}]`} {
		t.Run(data, func(t *testing.T) {
			f := &settlingFake{t: t, nonce: "7", elections: []int{5, 5, 5}, barrierReaches: map[string][]string{"a": {"a"}, "b": {"b"}}}
			m := f.settling()
			command := m.command
			m.command = func(ctx context.Context, args ...string) ([]byte, error) {
				if strings.Contains(strings.Join(args, " "), " sessions ") {
					return []byte(data), nil
				}
				return command(ctx, args...)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
			defer cancel()
			if err := m.settle(ctx, nonceFiles("nonce")); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("incomplete/live session settled: %v", err)
			}
			for _, cmd := range f.commands {
				if strings.Contains(cmd, "auth add") {
					t.Fatal("barrier ran without complete closed sessions")
				}
			}
			m.command = command
			if err := m.settle(t.Context(), nonceFiles("nonce")); err != nil {
				t.Fatalf("valid empty observation did not recover: %v", err)
			}
		})
	}
}

// lateDeadlineContext has a deadline that passes before the context ends.
type lateDeadlineContext struct {
	context.Context
	deadline time.Time
}

func (c lateDeadlineContext) Deadline() (time.Time, bool) { return c.deadline, true }

// lateDeadline returns a context whose deadline passes after d but whose timer
// runs only 50 ms later, as one that the runtime delays. Use it in a synctest
// bubble, whose clock keeps the two apart.
func lateDeadline(parent context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(parent, d+50*time.Millisecond)
	return lateDeadlineContext{ctx, time.Now().Add(d)}, cancel
}

// failAtDeadline waits for the deadline of a lateDeadline context and returns
// what an operation that applies the deadline itself does, before ctx ends.
func failAtDeadline(ctx context.Context) error {
	deadline, _ := ctx.Deadline()
	time.Sleep(time.Until(deadline))
	return context.DeadlineExceeded
}

// The end of ctx can fall in the pause between two session listings or in a
// listing. Either way the error names the open session that the last complete
// listing showed, never one that no listing showed, and matches only the
// context error that ended the wait. The bubble's clock places the end.
func TestSessionWaitKeepsItsLastObservation(t *testing.T) {
	type listing func(ctx context.Context) ([]byte, error)
	open := func(context.Context) ([]byte, error) {
		return []byte(`[{"entity_name":"client.admin","con_type":"client","global_id":7,"addrs":{"addrvec":[{"nonce":7}]}}]`), nil
	}
	interrupted := func(ctx context.Context) ([]byte, error) { <-ctx.Done(); return nil, ctx.Err() }
	refused := func(context.Context) ([]byte, error) { return nil, errors.New("the MON refused the listing") }
	// The supervisor stops a command shortly before the caller's deadline, so
	// ctx has not ended yet when this error arrives.
	stopped := func(context.Context) ([]byte, error) {
		time.Sleep(50 * time.Millisecond)
		return nil, &supervised.ProcessTimeoutError{Label: authChangeLabel, ExitCode: -9}
	}
	// The deadline has passed, but the timer of ctx runs only later.
	early := func(ctx context.Context) ([]byte, error) { return nil, failAtDeadline(ctx) }
	const session, later = "still has a session", "a later session listing failed"
	timedOut := map[string]bool{"ends after the supervisor stopped one": true, "ends after a refusal and a stopped one": true}
	for name, tc := range map[string]struct {
		listings     []listing
		want, absent []string
	}{
		"ends in the pause":                         {[]listing{open, open}, []string{session}, []string{later}},
		"ends in a listing":                         {[]listing{open, interrupted}, []string{session, later}, nil},
		"ends after the supervisor stopped one":     {[]listing{open, stopped}, []string{session, later, "process timed out"}, nil},
		"ends in the pause after a failure":         {[]listing{open, refused}, []string{session, later, "refused the listing"}, nil},
		"ends in the first listing":                 {[]listing{interrupted}, nil, []string{session, later}},
		"ends in a listing after only a failure":    {[]listing{refused, interrupted}, []string{"refused the listing"}, []string{session, later}},
		"ends in a listing after only a timeout":    {[]listing{stopped, interrupted}, []string{"process timed out"}, []string{session, later}},
		"ends in a listing before ctx reports it":   {[]listing{refused, early}, []string{"refused the listing"}, []string{session, later}},
		"ends after a refusal and a stopped one":    {[]listing{refused, stopped}, []string{"refused the listing", "process timed out"}, []string{session, later}},
		"ends in the pause after a cleared failure": {[]listing{refused, open}, []string{session}, []string{"refused the listing", later}},
	} {
		for _, cancels := range []bool{false, true} {
			if cancels && name == "ends in a listing before ctx reports it" {
				continue // A cancellation has no deadline to pass.
			}
			t.Run(fmt.Sprintf("%s/cancel=%t", name, cancels), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					// The second listing starts at 200 ms, or at 250 ms after a
					// slow first one, and a third would start after the end.
					ctx, end := lateDeadline(t.Context(), 300*time.Millisecond)
					ended, other := context.DeadlineExceeded, context.Canceled
					if cancels {
						ctx, end = context.WithCancel(t.Context())
						time.AfterFunc(300*time.Millisecond, end)
						ended, other = other, ended
					}
					defer end()
					calls := 0
					m := monitorSettling{command: func(ctx context.Context, _ ...string) ([]byte, error) {
						calls++
						if calls > len(tc.listings) {
							t.Fatal("the wait listed the sessions after its end")
						}
						return tc.listings[calls-1](ctx)
					}}
					err := m.waitSessionsClosed(ctx, monitorRoute{name: "a"}, map[uint64]bool{7: true})
					if !errors.Is(err, ended) || calls != len(tc.listings) {
						t.Fatalf("after %d listings: %v", calls, err)
					}
					// A timeout that the last listing itself reported is the only
					// cause besides the end of ctx.
					if !timedOut[name] && errors.Is(err, other) {
						t.Errorf("the error also matches %v: %v", other, err)
					}
					for _, text := range tc.want {
						if !strings.Contains(err.Error(), text) {
							t.Errorf("the error lost %q: %v", text, err)
						}
					}
					for _, text := range tc.absent {
						if strings.Contains(err.Error(), text) {
							t.Errorf("the error claims %q: %v", text, err)
						}
					}
				})
			})
		}
	}
}

func TestMonitorSettlingRefusesAMalformedQuorumReport(t *testing.T) {
	member := func(name, ip string) string {
		return fmt.Sprintf(`{"name":%q,"public_addrs":{"addrvec":[{"type":"v2","addr":"%s:3300","nonce":0}]}}`, name, ip)
	}
	report := func(quorum, mons string) []byte {
		return []byte(`{"election_epoch":4,"quorum_names":` + quorum + `,"quorum_leader_name":"a","monmap":{"fsid":"9b2d8f1e-0c5a-4f3e-8a6b-1d2c3e4f5a6b","epoch":3,"mons":[` + mons + `]}}`)
	}
	for name, data := range map[string][]byte{
		"duplicate member":     report(`["a","b"]`, member("a", "10.0.0.1")+","+member("a", "10.0.0.2")+","+member("b", "10.0.0.3")),
		"unnamed member":       report(`["a"]`, member("a", "10.0.0.1")+","+member("", "10.0.0.2")),
		"quorum outside map":   report(`["a","c"]`, member("a", "10.0.0.1")+","+member("b", "10.0.0.2")),
		"duplicate quorum":     report(`["a","a"]`, member("a", "10.0.0.1")+","+member("b", "10.0.0.2")),
		"missing nonce":        report(`["a"]`, `{"name":"a","public_addrs":{"addrvec":[{"type":"v2","addr":"10.0.0.1:3300"}]}}`),
		"missing quorum names": []byte(`{"election_epoch":4,"quorum_leader_name":"a","monmap":{"fsid":"f","epoch":3,"mons":[` + member("a", "10.0.0.1") + `]}}`),
	} {
		t.Run(name, func(t *testing.T) {
			m := monitorSettling{command: func(context.Context, ...string) ([]byte, error) { return data, nil }}
			if view, err := m.view(t.Context()); err == nil {
				t.Fatalf("the settling barrier accepted the report: %+v", view)
			}
		})
	}
	good := monitorSettling{command: func(context.Context, ...string) ([]byte, error) {
		return report(`["a","b"]`, member("a", "10.0.0.1")+","+member("b", "10.0.0.2")), nil
	}}
	view, err := good.view(t.Context())
	if err != nil || view.election != 4 || view.epoch != 3 || len(view.mons) != 2 || view.mons[1].name != "b" || len(view.mons[1].logged) != 1 || view.mons[1].logged[0] != "v2:10.0.0.2:3300/0" {
		t.Fatalf("view = %+v, %v", view, err)
	}
}
