package rgw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/multisite"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// zoneLinkSync is one look at both directions during the cut: b's data sync
// from a, evaluated in b's sync status, and a's from b, evaluated in a's.
type zoneLinkSync struct {
	fromA, fromB expect.MultisiteDataSyncEvaluation
}

// zoneLinkObservation is one look at zone b catching up with zone a after
// the cut: b's answer for the object, b's sync status, the data log shards on
// which b's sync markers for a differ from a's data log, b's sync of the
// bucket and b's sync errors. Native text is kept as the CLI printed it.
type zoneLinkObservation struct {
	Object, Status, Bucket, Errors string
	// Lag is nil when LagError says why it could not be read.
	Lag      []harness.RGWShardLag
	LagError string
	// Done means that b served the object and its data sync from a and its
	// metadata sync were caught up.
	Done bool
}

func (o zoneLinkObservation) lag() string {
	if o.LagError != "" {
		return "error: " + o.LagError
	}
	return fmt.Sprintf("%+v", o.Lag)
}

// shards returns the data log shards of the lag.
func (o zoneLinkObservation) shards() []int {
	var shards []int
	for _, lag := range o.Lag {
		shards = append(shards, lag.Shard)
	}
	return shards
}

// zoneLinkObserve reads one zoneLinkObservation. A failed read is recorded
// in the observation rather than ending the test.
func zoneLinkObserve(ctx context.Context, fixture *multisite.Fixture, b harness.S3HTTPClient, bucket, key string, want []byte) zoneLinkObservation {
	var seen zoneLinkObservation
	code, body, err := zoneLinkGet(ctx, b, "/"+bucket+"/"+key)
	objectOK := err == nil && code == http.StatusOK && bytes.Equal(body, want)
	seen.Object = fmt.Sprintf("HTTP %d, %d bytes, payload matches %v, error %v", code, len(body), objectOK, err)
	status, err := fixture.SyncStatus(ctx, "b")
	var fromA expect.MultisiteDataSyncEvaluation
	if err == nil {
		fromA, err = expect.MultisiteDataSync{Zone: "b", Source: "a", State: expect.MultisiteDataSyncCaughtUp}.Evaluate(status)
	}
	if err == nil {
		seen.Status = fmt.Sprintf("metadata caught up %v, %v", status.Metadata.CaughtUp, fromA)
	} else {
		seen.Status = fmt.Sprintf("metadata caught up %v, data from a %+v, error %v", status.Metadata.CaughtUp, status.DataSources, err)
	}
	native := func(zone string, args ...string) string {
		out, err := fixture.ZoneAdmin(ctx, zone, args...)
		if err != nil {
			return fmt.Sprintf("%v failed: %v", args, err)
		}
		return strings.TrimSpace(string(out))
	}
	datalog, err := fixture.ZoneAdmin(ctx, "a", "datalog", "status")
	if err == nil {
		var markers []byte
		if markers, err = fixture.ZoneAdmin(ctx, "b", "data", "sync", "status", "--source-zone=a"); err == nil {
			seen.Lag, err = harness.RGWDataSyncLag(datalog, markers)
		}
	}
	if err != nil {
		seen.Lag, seen.LagError = nil, err.Error()
	}
	// The bucket status names the time it was read; leave it out so that
	// only a change of state is a new observation.
	var kept []string
	for line := range strings.SplitSeq(native("b", "bucket", "sync", "status", "--bucket="+bucket), "\n") {
		if !strings.HasPrefix(strings.TrimSpace(line), "current time ") {
			kept = append(kept, strings.TrimSpace(line))
		}
	}
	seen.Bucket = strings.Join(kept, "\n")
	seen.Errors = zoneLinkSyncErrors(native("b", "sync", "error", "list"))
	seen.Done = objectOK && err == nil && fromA.Matched && status.Metadata.CaughtUp
	return seen
}

// zoneLinkGet reads path from client without failing the test.
func zoneLinkGet(ctx context.Context, client harness.S3HTTPClient, path string) (int, []byte, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, client.Endpoint+path, nil)
	if err != nil {
		return 0, nil, err
	}
	client.Sign(request, nil, time.Now().UTC())
	response, err := client.HTTP.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	return response.StatusCode, body, err
}

// zoneLinkSyncErrors reduces `radosgw-admin sync error list`, one entry list
// per error log shard, to the shards that have entries; other output is kept
// as it is.
func zoneLinkSyncErrors(out string) string {
	var shards []struct {
		Shard   int               `json:"shard_id"`
		Entries []json.RawMessage `json:"entries"`
	}
	if err := json.Unmarshal([]byte(out), &shards); err != nil {
		return out
	}
	var found []string
	for _, shard := range shards {
		if len(shard.Entries) > 0 {
			found = append(found, fmt.Sprintf("shard %d: %s", shard.Shard, shard.Entries))
		}
	}
	if len(found) == 0 {
		return fmt.Sprintf("none in %d shards", len(shards))
	}
	return strings.Join(found, "; ")
}

// zoneLinkGateway is one look at zone b's gateway: its connections and sync
// state as text, and its log since the cut.
type zoneLinkGateway struct {
	text string
	log  zoneLinkLog
}

// lostLeases names the shards that lost their sync lease since the cut, or
// says that the log was not read.
func (g zoneLinkGateway) lostLeases() string { return g.log.lostLeases() }

// zoneLinkGatewayState reads, from zone b's gateway, its TCP connections to
// a's endpoint, as the probe in its namespace sees them, and its sync trace
// and coroutine dump from its admin sockets, each bounded.
func zoneLinkGatewayState(ctx context.Context, probe *harness.ZoneProbe, gateway testcontainers.Container, peer netip.AddrPort, since time.Time, bucket string, shards []int) zoneLinkGateway {
	sockets, err := probe.Exec(ctx, "ss", "-tnoi", "dst", peer.String())
	if err != nil {
		sockets = "ss failed: " + err.Error()
	}
	script := `for s in /var/run/ceph/*.asok; do echo "== $s sync trace show (data)"; ceph --admin-daemon "$s" sync trace show 2>&1 | grep '"status": "data' | head -c 40000; echo; echo "== $s cr dump (data and bucket sync stacks)"; ceph --admin-daemon "$s" cr dump 2>&1 | python3 -c "$1" | head -c 60000; echo; done`
	// The coroutine dump holds every sync stack; keep the stacks with a data
	// or bucket sync coroutine, one line per coroutine with its latest
	// status and history entry.
	summary := `import json, sys
try:
    dump = json.load(sys.stdin)
except Exception as e:
    print("cr dump is not JSON:", e); sys.exit()
for manager in dump.get("coroutine_managers", []):
    for context in manager.get("run_contexts", []):
        for stack in context.get("entries", []):
            ops = stack.get("ops", [])
            if not any("Data" in op.get("type", "") or "Bucket" in op.get("type", "") for op in ops):
                continue
            print("stack", stack.get("stack"), "run_count", stack.get("run_count"))
            for op in ops:
                history = op.get("history") or [{}]
                print("  ", op.get("type"), json.dumps(op.get("status")), json.dumps(history[-1]), "spawned", len(op.get("spawned", [])))`
	daemon, err := zoneLinkGatewayExec(ctx, gateway, script, summary)
	if err != nil {
		daemon += " (" + err.Error() + ")"
	}
	log := readZoneLinkLog(ctx, gateway, since)
	return zoneLinkGateway{log: log, text: fmt.Sprintf("TCP to %s:\n%s\n%s\n%s\nsync leases since the cut: %s", peer, sockets, daemon, log.sync(bucket, shards), log.leases())}
}

// zoneLinkGatewayExec runs a shell script in the gateway container with
// args and returns its exit status and output.
func zoneLinkGatewayExec(ctx context.Context, gateway testcontainers.Container, script string, args ...string) (string, error) {
	code, reader, err := gateway.Exec(ctx, append([]string{"sh", "-c", script, "sh"}, args...), tcexec.Multiplexed())
	if err != nil {
		return "", err
	}
	out, err := io.ReadAll(reader)
	return fmt.Sprintf("exit %d:\n%s", code, strings.TrimSpace(string(out))), err
}

// zoneLinkCatchUp observes zone b every five seconds until it serves the
// object written in zone a during the cut and its sync from a is caught up,
// logging every observation that differs from the one before, and fails
// and returns the last observation and false after limit, with the gateway's
// state at that time. gateway reads the gateway's own state for the lagging data log shards, which is logged with
// the first observation and when the limit passes.
func zoneLinkCatchUp(t *testing.T, ctx context.Context, fixture *multisite.Fixture, b harness.S3HTTPClient, bucket, key string, want []byte, limit time.Duration, gateway func(shards []int) zoneLinkGateway) (zoneLinkObservation, zoneLinkGateway, bool) {
	t.Helper()
	started := time.Now()
	waitCtx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	var last zoneLinkObservation
	for n := 0; ; n++ {
		probeCtx, probeCancel := context.WithTimeout(waitCtx, time.Minute)
		seen := zoneLinkObserve(probeCtx, fixture, b, bucket, key, want)
		probeCancel()
		elapsed := time.Since(started).Round(time.Second)
		if n == 0 && !seen.Done {
			t.Logf("zone b's gateway %s after Restore: %s", elapsed, gateway(seen.shards()).text)
		}
		if n == 0 || !reflect.DeepEqual(seen, last) {
			t.Logf("zone b %s after Restore: object %s; %s; data log shards behind a: %s; bucket sync status:\n%s\nsync errors: %s", elapsed, seen.Object, seen.Status, seen.lag(), seen.Bucket, seen.Errors)
		}
		last = seen
		if seen.Done {
			return seen, zoneLinkGateway{}, true
		}
		select {
		case <-waitCtx.Done():
			state := gateway(last.shards())
			t.Logf("zone b's gateway %v after Restore: %s", time.Since(started).Round(time.Second), state.text)
			return last, state, false
		case <-time.After(5 * time.Second):
		}
	}
}

// zoneLinkLog holds the lines of a gateway's log from one time on. A log that
// was not read has err instead, and every result names it.
type zoneLinkLog struct {
	since string
	lines []string
	err   error
}

// A daemon log line is "<time> <thread> <level> <text>".
var zoneLinkLogThread = regexp.MustCompile(`([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9:.]+[+-][0-9]{4}) ([0-9a-f]+) +-?[0-9]+ `)

var zoneLinkLogStamp = regexp.MustCompile(`[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}`)

var zoneLinkLostLease = regexp.MustCompile(`RGW-SYNC:data:sync:shard\[([0-9]+)\]: lease is lost, abort`)

func readZoneLinkLog(ctx context.Context, gateway testcontainers.Container, since time.Time) zoneLinkLog {
	reader, err := gateway.Logs(ctx)
	if err != nil {
		return zoneLinkLog{err: err}
	}
	data, err := io.ReadAll(reader)
	_ = reader.Close()
	if err != nil {
		return zoneLinkLog{err: err}
	}
	return parseZoneLinkLog(string(data), since)
}

// parseZoneLinkLog keeps the lines from one second before since on.
func parseZoneLinkLog(data string, since time.Time) zoneLinkLog {
	log := zoneLinkLog{since: since.UTC().Add(-time.Second).Format("2006-01-02T15:04:05")}
	for line := range strings.SplitSeq(data, "\n") {
		// A log frame may carry a stream header before the timestamp.
		if at := zoneLinkLogStamp.FindString(line); at != "" && at >= log.since {
			log.lines = append(log.lines, line)
		}
	}
	return log
}

func (l zoneLinkLog) unread() string { return "the gateway log was not read: " + l.err.Error() }

// sync returns the lines that name one of the data log shards or the bucket,
// report an ERROR or a WARNING, or are about a sync lease or lock: the first
// and the last 200 of them.
func (l zoneLinkLog) sync(bucket string, shards []int) string {
	if l.err != nil {
		return l.unread()
	}
	var kept []string
	for _, line := range l.lines {
		if strings.Contains(line, " beast: ") {
			continue
		}
		match := strings.Contains(line, "ERROR") || strings.Contains(line, "WARNING") || strings.Contains(line, "lease") || strings.Contains(line, "lock ") || strings.Contains(line, bucket)
		for _, shard := range shards {
			match = match || strings.Contains(line, fmt.Sprintf("shard[%d]", shard)) || strings.Contains(line, fmt.Sprintf("shard_id=%d ", shard))
		}
		if match {
			kept = append(kept, line)
		}
	}
	total := len(kept)
	if total > 400 {
		kept = append(kept[:200:200], append([]string{fmt.Sprintf("... %d lines left out ...", total-400)}, kept[total-200:]...)...)
	}
	return fmt.Sprintf("gateway log lines since %s naming bucket %s, shards %v, an ERROR, a WARNING or a lease (%d):\n%s", l.since, bucket, shards, total, strings.Join(kept, "\n"))
}

// leases returns the lines in which a sync shard found its lease lost or a
// lease renewal came late, at most 20. When a shard found its lease lost, it
// also returns the lines of that shard's thread around the longest pause of
// the thread, which shows what the thread did before it stopped renewing the
// leases.
func (l zoneLinkLog) leases() string {
	if l.err != nil {
		return l.unread()
	}
	var kept []string
	thread := ""
	for _, line := range l.lines {
		lost := strings.Contains(line, "lease is lost")
		if !lost && !strings.Contains(line, "did not renew lock") {
			continue
		}
		kept = append(kept, line)
		if m := zoneLinkLogThread.FindStringSubmatch(line); m != nil && thread == "" && lost {
			thread = m[2]
		}
	}
	out := fmt.Sprintf("%d lines\n%s", len(kept), strings.Join(kept[:min(len(kept), 20)], "\n"))
	if thread == "" {
		return out
	}
	var own []string
	var times []time.Time
	for _, line := range l.lines {
		m := zoneLinkLogThread.FindStringSubmatch(line)
		if m == nil || m[2] != thread {
			continue
		}
		at, err := time.Parse("2006-01-02T15:04:05.000-0700", m[1])
		if err != nil {
			continue
		}
		own, times = append(own, line), append(times, at)
	}
	gap := 0
	for i := 1; i < len(times); i++ {
		if times[i].Sub(times[i-1]) > times[gap].Sub(times[max(gap-1, 0)]) {
			gap = i
		}
	}
	if gap == 0 {
		return out
	}
	return fmt.Sprintf("%s\nthread %s paused %v; its lines before and after:\n%s", out, thread, times[gap].Sub(times[gap-1]),
		strings.Join(own[max(gap-30, 0):min(gap+5, len(own))], "\n"))
}

// lostLeases names the data log shards whose sync found its lease lost.
func (l zoneLinkLog) lostLeases() string {
	if l.err != nil {
		return l.unread()
	}
	lost := []int{}
	for _, line := range l.lines {
		if m := zoneLinkLostLease.FindStringSubmatch(line); m != nil {
			if shard, err := strconv.Atoi(m[1]); err == nil && !slices.Contains(lost, shard) {
				lost = append(lost, shard)
			}
		}
	}
	slices.Sort(lost)
	return fmt.Sprint(lost)
}
