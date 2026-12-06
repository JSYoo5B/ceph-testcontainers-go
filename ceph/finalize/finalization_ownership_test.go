package finalize

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics"
)

// A caller that reuses its redaction slices after TerminateOnCleanup does not
// change what the finalization masks: the value configured at registration
// is masked before and after the reuse, and the reused one is not.
func TestFinalizationOwnsRedactValues(t *testing.T) {
	for name, configure := range map[string]func(values []string) Config{
		"diagnostics": func(values []string) Config { return Config{Diagnostics: diagnostics.Config{RedactValues: values}} },
		"crash metadata": func(values []string) Config {
			return Config{CrashMetadata: diagnostics.CrashMetadataConfig{RedactValues: values}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			values := []string{"opaque-before-4931"}
			fx := newFinalizationFixture(t, configure(values))
			if got := fx.redact("token opaque-before-4931"); got == "token opaque-before-4931" {
				t.Fatalf("control: the configured value is not masked: %q", got)
			}
			values[0] = "opaque-after-4931"
			if got := fx.redact("token opaque-before-4931"); got == "token opaque-before-4931" {
				t.Fatalf("the configured value is no longer masked after the caller reused its slice: %q", got)
			}
			if got := fx.redact("token opaque-after-4931"); got != "token opaque-after-4931" {
				t.Fatalf("a value the caller wrote after registration is masked: %q", got)
			}
		})
	}
}

// Replacing an element of the caller's target slices after
// TerminateOnCleanup changes neither collector's selection, and the
// collectors still get the caller's own container handles.
func TestFinalizationOwnsCollectorTargets(t *testing.T) {
	daemon, client := &crashTarget{id: "mirror-daemon"}, &crashTarget{id: "client"}
	diagnosticTargets := []diagnostics.Target{{Role: "rbd-mirror", Name: "a", Container: daemon}}
	crashTargets := []diagnostics.Target{{Role: "client", Name: "app", Container: client}}
	fx := newFinalizationFixture(t, Config{Archive: true,
		Diagnostics:   diagnostics.Config{AdditionalContainers: diagnosticTargets},
		CrashMetadata: diagnostics.CrashMetadataConfig{AdditionalContainers: crashTargets}})
	var mu sync.Mutex
	var gotDiagnostics, gotCrash []diagnostics.Target
	fx.collectDiagnostics = func(_ context.Context, config diagnostics.Config) (*diagnostics.Report, error) {
		mu.Lock()
		defer mu.Unlock()
		gotDiagnostics = config.AdditionalContainers
		return &diagnostics.Report{SchemaVersion: 1, Complete: true}, nil
	}
	fx.collectCrash = func(_ context.Context, config diagnostics.CrashMetadataConfig) (*diagnostics.CrashMetadataReport, error) {
		mu.Lock()
		defer mu.Unlock()
		gotCrash = config.AdditionalContainers
		return &diagnostics.CrashMetadataReport{SchemaVersion: 1, Complete: true}, nil
	}
	fx.Check("failing", func(context.Context) error { return errors.New("the workload failed") })
	diagnosticTargets[0] = diagnostics.Target{Role: "client", Name: "reused", Container: &crashTarget{id: "other"}}
	crashTargets[0] = diagnostics.Target{Role: "client", Name: "reused", Container: &crashTarget{id: "other"}}
	fx.run()
	if len(fx.archives(t)) != 1 {
		t.Fatalf("control: no archive; errors %v", fx.tb.errors)
	}
	if len(gotDiagnostics) != 1 || gotDiagnostics[0].Role != "rbd-mirror" || gotDiagnostics[0].Name != "a" || gotDiagnostics[0].Container != daemon {
		t.Errorf("diagnostics targets %+v", gotDiagnostics)
	}
	if len(gotCrash) != 1 || gotCrash[0].Role != "client" || gotCrash[0].Name != "app" || gotCrash[0].Container != client {
		t.Errorf("crash metadata targets %+v", gotCrash)
	}
}
