package rgw_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/testcontainers/testcontainers-go"
)

const zoneLinkLogFixture = `2026-12-30T01:00:00.000+0000 7f01 20 RGW-SYNC:data:sync:shard[9]: lease is lost, abort
2026-12-30T01:00:10.000+0000 7f01 20 RGW-SYNC:data:sync:shard[3]: reading
2026-12-30T01:00:11.000+0000 7f02  1 beast: 0x7f: GET /zone-link lease HTTP/1.1
2026-12-30T01:00:12.000+0000 7f02 20 unrelated work
2026-12-30T01:00:40.000+0000 7f01 20 RGW-SYNC:data:sync:shard[3]: lease is lost, abort
2026-12-30T01:00:41.000+0000 7f01 20 RGW-SYNC:data:sync:shard[3]: lease is lost, abort
2026-12-30T01:00:42.000+0000 7f02  0 WARNING: did not renew lock datalog.sync-status.shard.1
2026-12-30T01:00:43.000+0000 7f02 20 RGW-SYNC:data:sync:shard[1]: lease is lost, abort
not a log line: lease is lost
`

func TestZoneLinkLogKeepsTheLinesSinceTheCut(t *testing.T) {
	log := parseZoneLinkLog(zoneLinkLogFixture, time.Date(2026, 12, 30, 1, 0, 11, 0, time.UTC))
	if len(log.lines) != 7 || log.since != "2026-12-30T01:00:10" {
		t.Fatalf("since %s: %d lines %q", log.since, len(log.lines), log.lines)
	}
	if got := log.lostLeases(); got != "[1 3]" {
		t.Fatalf("lost leases %s", got)
	}
	leases := log.leases()
	for _, want := range []string{"4 lines\n", "did not renew lock", "thread 7f01 paused 30s", "shard[3]: reading"} {
		if !strings.Contains(leases, want) {
			t.Fatalf("leases lack %q:\n%s", want, leases)
		}
	}
	sync := log.sync("zone-link", []int{3})
	if !strings.Contains(sync, "a lease (5):") || !strings.Contains(sync, "shard[3]: reading") || strings.Contains(sync, "beast") || strings.Contains(sync, "unrelated") {
		t.Fatalf("sync lines:\n%s", sync)
	}
	none := parseZoneLinkLog(zoneLinkLogFixture, time.Date(2026, 12, 30, 2, 0, 0, 0, time.UTC))
	if none.lostLeases() != "[]" || none.leases() != "0 lines\n" {
		t.Fatalf("no line since the cut: %s, %s", none.lostLeases(), none.leases())
	}
}

func TestZoneLinkLogBoundsTheSyncLines(t *testing.T) {
	var data strings.Builder
	for i := range 500 {
		fmt.Fprintf(&data, "2026-12-30T01:00:00.000+0000 7f01 20 shard[3]: step %d.\n", i)
	}
	got := parseZoneLinkLog(data.String(), time.Date(2026, 12, 30, 1, 0, 0, 0, time.UTC)).sync("bucket", []int{3})
	for _, want := range []string{"(500):", "... 100 lines left out ...", "step 199.", "step 300.", "step 499."} {
		if !strings.Contains(got, want) {
			t.Fatalf("lines lack %q", want)
		}
	}
	if strings.Contains(got, "step 200.") || strings.Contains(got, "step 299.") {
		t.Fatal("the middle was kept")
	}
}

type zoneLinkLogContainer struct {
	testcontainers.Container
	reader io.ReadCloser
	err    error
}

func (c zoneLinkLogContainer) Logs(context.Context) (io.ReadCloser, error) { return c.reader, c.err }

type zoneLinkBrokenLog struct{}

func (zoneLinkBrokenLog) Read([]byte) (int, error) { return 0, errors.New("stream reset") }
func (zoneLinkBrokenLog) Close() error             { return nil }

// A log that was not read is not a log without a lost lease.
func TestZoneLinkLogReportsAFailedRead(t *testing.T) {
	for _, gateway := range []zoneLinkLogContainer{{err: errors.New("stream reset")}, {reader: zoneLinkBrokenLog{}}} {
		log := readZoneLinkLog(t.Context(), gateway, time.Now())
		for _, got := range []string{log.lostLeases(), log.leases(), log.sync("bucket", nil)} {
			if got != "the gateway log was not read: stream reset" {
				t.Fatalf("result %q", got)
			}
		}
	}
}

func TestZoneLinkObservationKeepsShards(t *testing.T) {
	seen := zoneLinkObservation{Lag: []harness.RGWShardLag{{Shard: 12}, {Shard: 3}}}
	if got := seen.shards(); !slices.Equal(got, []int{12, 3}) {
		t.Fatalf("shards %v", got)
	}
	if got := (zoneLinkObservation{LagError: "refused"}).lag(); got != "error: refused" {
		t.Fatalf("lag %q", got)
	}
}
