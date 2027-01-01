package integration_test

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func runClientFencing(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	options := []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1))}
	if host {
		options = append(options, ceph.WithHostNetwork())
	}
	cluster, client := harness.NewServiceCluster(t, options...)
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "tc-fencing", Application: "rados", PGNum: 1}); err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	const other = "192.0.2.245:0/9999"
	harness.CephCommand(t, ctx, cluster, "osd", "blocklist", "add", other, "300")
	ranges, unrelated := 0, "entry"
	if harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityBlocklistRange) {
		harness.CephCommand(t, ctx, cluster, "osd", "blocklist", "range", "add", "198.51.100.0/24", "300")
		ranges, unrelated = 1, "entry and range"
	}
	prior, err := harness.ObserveCluster(cluster).BlocklistEntries(ctx)
	if err != nil || len(prior) != 1+ranges || prior[0].Range || prior[0].Address != other || ranges == 1 && !prior[1].Range {
		t.Fatalf("native entries and ranges: %+v %v; want %s and %d ranges", prior, err, other, ranges)
	}
	existing, err := override.AddBlocklist(ctx, cluster, other, time.Minute)
	if err == nil || existing == nil {
		t.Fatal("outside entry was adopted")
	}
	// A refused call returns a not-applied handle whose Restore is a no-op.
	if err := existing.Restore(ctx); err != nil {
		t.Fatal("restore of a not-applied handle:", err)
	}
	if err := client.CopyToContainer(ctx, []byte(clientFencingScript), "/tmp/tc-fencing.py", 0o600); err != nil {
		t.Fatal(err)
	}
	harness.FencingExec(t, ctx, client, []string{"sh", "-c", "python3 /tmp/tc-fencing.py >/tmp/tc-fencing.log 2>&1 &"})
	status := fencingWait(t, ctx, client, "ready")
	if len(status.Addresses) != 2 || status.Addresses[0] == status.Addresses[1] {
		t.Fatal("native clients did not have distinct session addresses")
	}
	change, err := override.AddBlocklist(ctx, cluster, status.Addresses[0], time.Minute)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := change.Restore(cleanup); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	fencingPhase(t, ctx, client, "fenced")
	status = fencingWait(t, ctx, client, "fenced")
	if status.ReturnCode != -108 || !status.OtherClientOK {
		t.Fatalf("native ESHUTDOWN/other session proof: %+v", status)
	}
	// Map evidence, apart from the client's own rejection above.
	held := fencingEntry(t, ctx, cluster, change, override.BlocklistEntryUnchanged)
	copy := *change
	if err := copy.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	if err := change.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := harness.ObserveCluster(cluster).BlocklistEntries(ctx)
	if err != nil || !slices.Equal(prior, after) {
		t.Fatal("restoration changed an unrelated exact entry or range")
	}
	if _, err := change.Status(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("a restored handle still reported an entry: %v", err)
	}
	fencingPhase(t, ctx, client, "restored")
	status = fencingWait(t, ctx, client, "restored")
	if status.ReturnCode != 0 || !status.OtherClientOK || !status.FreshClientOK {
		t.Fatalf("restored session/reconnect proof: %+v", status)
	}
	expires, err := override.AddBlocklist(ctx, cluster, status.Addresses[0], 12*time.Second)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := expires.Restore(cleanup); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	fencingPhase(t, ctx, client, "expiring")
	status = fencingWait(t, ctx, client, "expiring")
	if status.ReturnCode != -108 || !status.OtherClientOK {
		t.Fatalf("TTL fence proof: %+v", status)
	}
	fencingEntry(t, ctx, cluster, expires, override.BlocklistEntryUnchanged)
	deadline := time.Now().Add(40 * time.Second)
	for {
		entries, err := harness.ObserveCluster(cluster).BlocklistEntries(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(entries, func(entry ceph.BlocklistEntry) bool { return !entry.Range && entry.Address == expires.Address() }) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("native client blocklist did not expire")
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Second):
		}
	}
	expired := fencingEntry(t, ctx, cluster, expires, override.BlocklistEntryAbsent)
	if err := expires.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	fencingPhase(t, ctx, client, "expired")
	status = fencingWait(t, ctx, client, "expired")
	if !status.OtherClientOK || !status.FreshClientOK {
		t.Fatal("new session did not recover after native expiration")
	}
	final, err := harness.ObserveCluster(cluster).BlocklistEntries(ctx)
	if err != nil || !slices.Equal(prior, final) {
		t.Fatal("TTL reconciliation changed another native entry")
	}
	fencingOutsideRenewal(t, ctx, cluster)
	if final, err = harness.ObserveCluster(cluster).BlocklistEntries(ctx); err != nil || !slices.Equal(prior, final) {
		t.Fatal("the outside renewal control left another native entry")
	}
	fencingPhase(t, ctx, client, "finish")
	_ = fencingWait(t, ctx, client, "finish")
	t.Logf("native librados: exact nonzero nonce fenced one of two clients on the same host; ESHUTDOWN, unaffected second client, fresh nonce recovery, explicit restore and natural TTL expiry, unrelated %s preserved", unrelated)
	t.Logf("BLOCKLIST_STATUS held until %s: unchanged; expired from %s: absent", held.OriginalUntil, expired.OriginalUntil)
}

// fencingEntry requires state from the handle, and the same answer from the
// native listing that the CLI prints, which does not pass through the handle.
func fencingEntry(t *testing.T, ctx context.Context, cluster *ceph.Container, handle *override.BlocklistHandle, state override.BlocklistEntryState) override.BlocklistStatus {
	t.Helper()
	status, err := handle.Status(ctx)
	if err != nil || status.State != state || status.OriginalUntil.IsZero() {
		t.Fatalf("handle status %+v, %v; want %q", status, err, state)
	}
	until, listed := fencingListed(t, ctx, cluster, handle.Address())
	if listed != (state != override.BlocklistEntryAbsent) || !until.Equal(status.CurrentUntil) ||
		listed && until.Equal(status.OriginalUntil) != (state == override.BlocklistEntryUnchanged) {
		t.Fatalf("native listing has the entry %t until %s; handle status %+v", listed, until, status)
	}
	return status
}

// fencingListed reads the exact address from the CLI's own listing: a JSON
// array of entries, followed by one of ranges where Ceph supports them.
func fencingListed(t *testing.T, ctx context.Context, cluster *ceph.Container, address string) (time.Time, bool) {
	t.Helper()
	out, err := cluster.Ceph(ctx, "osd", "blocklist", "ls", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var entries []struct {
		Address string `json:"addr"`
		Until   string `json:"until"`
	}
	if err := json.NewDecoder(bytes.NewReader(out)).Decode(&entries); err != nil {
		t.Fatalf("native blocklist %q: %v", out, err)
	}
	for _, entry := range entries {
		if entry.Address != address {
			continue
		}
		until, err := time.Parse("2006-01-02T15:04:05.999999-0700", entry.Until)
		if err != nil {
			t.Fatal(err)
		}
		return until, true
	}
	return time.Time{}, false
}

// fencingOutsideRenewal renews a held entry behind its handle. No client uses
// the address: this is map evidence only.
func fencingOutsideRenewal(t *testing.T, ctx context.Context, cluster *ceph.Container) {
	t.Helper()
	const address = "192.0.2.246:0/4242"
	handle, err := override.AddBlocklist(ctx, cluster, address, 2*time.Minute)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		// The renewed entry is the test's own. Remove it before the handle
		// reconciles its absence.
		if _, err := cluster.Ceph(cleanup, "osd", "blocklist", "rm", address); err != nil {
			t.Log("remove the outside entry:", err)
		}
		if err := handle.Restore(cleanup); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	fencingEntry(t, ctx, cluster, handle, override.BlocklistEntryUnchanged)
	before, _ := fencingListed(t, ctx, cluster, address)
	// The OSDMap keeps the first expiration of a listed address, so a second
	// add alone renews nothing: the original entry must be removed first.
	harness.CephCommand(t, ctx, cluster, "osd", "blocklist", "add", address, "600")
	fencingEntry(t, ctx, cluster, handle, override.BlocklistEntryUnchanged)
	harness.CephCommand(t, ctx, cluster, "osd", "blocklist", "rm", address)
	harness.CephCommand(t, ctx, cluster, "osd", "blocklist", "add", address, "600")
	// Establish the edit natively before the handle is asked about it.
	renewed, listed := fencingListed(t, ctx, cluster, address)
	if !listed || !renewed.After(before) {
		t.Fatalf("the outside edit did not renew the entry: %s, then %s", before, renewed)
	}
	changed := fencingEntry(t, ctx, cluster, handle, override.BlocklistEntryChanged)
	if !changed.OriginalUntil.Equal(before) || !changed.CurrentUntil.Equal(renewed) {
		t.Fatalf("changed entry %+v, native %s then %s", changed, before, renewed)
	}
	if err := handle.Restore(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("Restore of a renewed entry: %v", err)
	}
	if survived, listed := fencingListed(t, ctx, cluster, address); !listed || !survived.Equal(renewed) {
		t.Fatal("the refused Restore changed the outside entry")
	}
	harness.CephCommand(t, ctx, cluster, "osd", "blocklist", "rm", address)
	fencingEntry(t, ctx, cluster, handle, override.BlocklistEntryAbsent)
	if err := handle.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	t.Logf("BLOCKLIST_STATUS outside renewal from %s to %s: changed, Restore refused, entry kept; explicit removal: absent", before, renewed)
}

type fencingStatus struct {
	Phase         string   `json:"phase"`
	Addresses     []string `json:"addresses"`
	ReturnCode    int      `json:"return_code"`
	OtherClientOK bool     `json:"other_client_ok"`
	FreshClientOK bool     `json:"fresh_client_ok"`
	Error         string   `json:"error"`
}

func fencingPhase(t *testing.T, ctx context.Context, client testcontainers.Container, phase string) {
	t.Helper()
	if err := client.CopyToContainer(ctx, []byte(phase), "/tmp/tc-fencing-command", 0o600); err != nil {
		t.Fatal(err)
	}
}

func fencingWait(t *testing.T, parent context.Context, client testcontainers.Container, phase string) fencingStatus {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, 50*time.Second)
	defer cancel()
	var status fencingStatus
	for {
		code, reader, err := client.Exec(ctx, []string{"cat", "/tmp/tc-fencing-state"}, tcexec.Multiplexed())
		if err == nil && code == 0 {
			data, readErr := io.ReadAll(reader)
			if readErr == nil && json.Unmarshal(data, &status) == nil {
				if status.Error != "" {
					t.Fatal(status.Error)
				}
				if status.Phase == phase {
					return status
				}
			}
		}
		select {
		case <-ctx.Done():
			diagnostics, stop := context.WithTimeout(context.WithoutCancel(parent), 10*time.Second)
			defer stop()
			log := harness.FencingExec(t, diagnostics, client, []string{"cat", "/tmp/tc-fencing.log"})
			t.Fatalf("native fencing phase %s not observed: %+v %v %s", phase, status, ctx.Err(), strings.TrimSpace(string(log)))
		case <-time.After(150 * time.Millisecond):
		}
	}
}

// This Linux-only consumer talks directly to the native C ABI using ctypes;
// the public Go module does not link a native library or import go-ceph.
//
//go:embed scripts/client_fencing.py
var clientFencingScript string
