package finalize

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics"
)

const kernelRecord = "11111111-1111-4111-8111-111111111111"

// kernelCollector replaces the kernel client collector: it records the
// event, the targets it got and returns report or err.
func (fx *finalizationFixture) kernelCollector(report *diagnostics.KernelClientReport, err error, got *[]diagnostics.KernelClientTarget) {
	fx.collectKernelClients = func(ctx context.Context, targets []diagnostics.KernelClientTarget, _ diagnostics.KernelClientConfig) (*diagnostics.KernelClientReport, error) {
		fx.event("kernel-clients")
		*got = slices.Clone(targets)
		return report, err
	}
}

func TestFinalizationArchivesKernelClientsBeforeTheirCleanup(t *testing.T) {
	fx := newFinalizationFixture(t, Config{Archive: true})
	var got []diagnostics.KernelClientTarget
	fx.kernelCollector(&diagnostics.KernelClientReport{SchemaVersion: 1, Complete: true, Targets: []diagnostics.KernelClientEvidence{
		{Name: "volume", RecordID: kernelRecord, State: diagnostics.KernelClientPresent, Complete: true},
	}}, nil, &got)
	fx.CollectKernelClient(diagnostics.KernelClientTarget{Name: "volume", RecordID: kernelRecord})
	fx.Cleanup("terminate the mapping", func(context.Context) error { fx.event("unmap"); return nil })
	fx.tb.failed = true
	fx.run()
	if want := []string{"crash", "diagnostics", "kernel-clients", "unmap", "terminate"}; !slices.Equal(fx.orderedEvents(), want) {
		t.Fatalf("events = %v, want %v", fx.events, want)
	}
	if len(got) != 1 || got[0].RecordID != kernelRecord {
		t.Fatalf("targets = %+v", got)
	}
	archive := fx.archives(t)[0]
	data, err := os.ReadFile(filepath.Join(archive, "kernel-clients.json"))
	if err != nil {
		t.Fatal(err)
	}
	var report diagnostics.KernelClientReport
	if err := json.Unmarshal(data, &report); err != nil || report.Targets[0].State != diagnostics.KernelClientPresent {
		t.Fatalf("kernel-clients.json = %s (%v)", data, err)
	}
	m := readManifest(t, archive)
	if len(m.Collectors) != 3 || m.Collectors[2].Name != "kernel-clients" || !m.Collectors[2].Complete || !m.Archive.Complete {
		t.Fatalf("collectors = %+v", m.Collectors)
	}
	if len(fx.tb.errors) != 0 {
		t.Fatalf("the collection changed the verdict: %v", fx.tb.errors)
	}
}

func TestFinalizationKernelClientErrorsDoNotSkipCleanup(t *testing.T) {
	const secret = "synthetic-kernel-secret"
	for name, tc := range map[string]struct {
		collect func(context.Context, []diagnostics.KernelClientTarget, diagnostics.KernelClientConfig) (*diagnostics.KernelClientReport, error)
		// archived is set when the collector returned a report to archive.
		archived bool
	}{
		"partial": {collect: func(context.Context, []diagnostics.KernelClientTarget, diagnostics.KernelClientConfig) (*diagnostics.KernelClientReport, error) {
			return &diagnostics.KernelClientReport{SchemaVersion: 1, Targets: []diagnostics.KernelClientEvidence{{Name: "volume", State: diagnostics.KernelClientUnknown}}},
				errors.New("kernel client \"volume\" helper: unavailable: removed; " + secret)
		}, archived: true},
		"none": {collect: func(context.Context, []diagnostics.KernelClientTarget, diagnostics.KernelClientConfig) (*diagnostics.KernelClientReport, error) {
			return nil, errors.New("Docker is gone")
		}},
		"panic": {collect: func(context.Context, []diagnostics.KernelClientTarget, diagnostics.KernelClientConfig) (*diagnostics.KernelClientReport, error) {
			panic("collector bug")
		}},
	} {
		t.Run(name, func(t *testing.T) {
			fx := newFinalizationFixture(t, Config{Archive: true, KernelClients: diagnostics.KernelClientConfig{RedactValues: []string{secret}}})
			fx.collectKernelClients = tc.collect
			fx.CollectKernelClient(diagnostics.KernelClientTarget{Name: "volume", RecordID: kernelRecord})
			fx.Cleanup("terminate the mapping", func(context.Context) error { fx.event("unmap"); return nil })
			fx.tb.failed = true
			fx.run()
			if n := len(fx.events); n < 2 || fx.events[n-2] != "unmap" || fx.events[n-1] != "terminate" {
				t.Fatalf("events = %v", fx.events)
			}
			m := readManifest(t, fx.archives(t)[0])
			receipt := m.Collectors[2]
			if receipt.Error == "" || receipt.Complete || m.Archive.Complete || strings.Contains(receipt.Error, secret) {
				t.Fatalf("receipt = %+v", receipt)
			}
			_, statErr := os.Stat(filepath.Join(fx.archives(t)[0], "kernel-clients.json"))
			if tc.archived != (statErr == nil) {
				t.Fatalf("kernel-clients.json written = %v, want %v", statErr == nil, tc.archived)
			}
			if len(fx.tb.errors) != 0 || len(m.Cleanups) != 1 || m.Cleanups[0].Error != "" {
				t.Fatalf("errors = %v, cleanups = %+v", fx.tb.errors, m.Cleanups)
			}
		})
	}
}

func TestFinalizationWithoutKernelClientsCollectsNone(t *testing.T) {
	fx := newFinalizationFixture(t, Config{Archive: true})
	var got []diagnostics.KernelClientTarget
	fx.kernelCollector(nil, nil, &got)
	fx.tb.failed = true
	fx.run()
	m := readManifest(t, fx.archives(t)[0])
	if slices.Contains(fx.events, "kernel-clients") || len(m.Collectors) != 2 {
		t.Fatalf("events = %v, collectors = %+v", fx.events, m.Collectors)
	}
}

func TestFinalizationRefusesLateOrExcessKernelClients(t *testing.T) {
	const secret = "synthetic-kernel-label-secret"
	fx := newFinalizationFixture(t, Config{KernelClients: diagnostics.KernelClientConfig{RedactValues: []string{secret}}})
	for range 64 {
		fx.CollectKernelClient(diagnostics.KernelClientTarget{RecordID: kernelRecord})
	}
	if len(fx.tb.errors) != 0 {
		t.Fatalf("errors = %v", fx.tb.errors)
	}
	fx.CollectKernelClient(diagnostics.KernelClientTarget{Name: "65th-" + secret})
	fx.run()
	fx.CollectKernelClient(diagnostics.KernelClientTarget{Name: "late-" + strings.Repeat("x", 300)})
	if len(fx.tb.errors) != 2 || !strings.Contains(fx.tb.errors[0], "exceeds 64") || !strings.Contains(fx.tb.errors[1], "after finalization started") {
		t.Fatalf("errors = %v", fx.tb.errors)
	}
	// The refusals name the target redacted and cut, as the archive would.
	if strings.Contains(fx.tb.errors[0], secret) || !strings.Contains(fx.tb.errors[0], "[REDACTED]") || strings.Contains(fx.tb.errors[1], strings.Repeat("x", 124)) {
		t.Fatalf("errors = %v", fx.tb.errors)
	}
	if _, err := newFinalization(&finalizationTB{}, Config{KernelClients: diagnostics.KernelClientConfig{MaxItems: -1}}); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("invalid kernel client limits: %v", err)
	}
}
