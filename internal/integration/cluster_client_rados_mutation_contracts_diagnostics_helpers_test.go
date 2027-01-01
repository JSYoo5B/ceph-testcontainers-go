package integration_test

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
)

const radosMutationTraceLimit = 32768

// This instrumentation is shared by the real embedded client and its fixture
// subprocesses. It never writes object bytes, xattr values or credentials.
//
//go:embed scripts/rados_mutation_diagnostics.py
var radosMutationDiagnosticsScript string

type radosMutationCheckpoint struct {
	Schema        int               `json:"schema"`
	ByteLimit     int               `json:"byte_limit"`
	EventLimit    int               `json:"event_limit"`
	CapturedBytes int               `json:"-"`
	Phase         string            `json:"phase"`
	Pool          string            `json:"pool"`
	Namespace     string            `json:"namespace"`
	Path          string            `json:"path"`
	Token         string            `json:"token"`
	PID           int               `json:"pid"`
	StartTicks    string            `json:"start_ticks"`
	Stage         string            `json:"stage"`
	Seq           int               `json:"seq"`
	Events        []json.RawMessage `json:"events"`
	Dropped       int               `json:"dropped_events"`
	WriteFailures int               `json:"write_failures"`
	Clients       []json.RawMessage `json:"clients"`
	Mutations     []json.RawMessage `json:"mutations"`
	CleanupErrors []json.RawMessage `json:"cleanup_errors"`
}

func decodeRadosMutationCheckpoint(raw []byte, phase, pool, namespace, path, token string) (*radosMutationCheckpoint, error) {
	if len(raw) > radosMutationTraceLimit {
		return nil, fmt.Errorf("checkpoint exceeds byte limit")
	}
	var got radosMutationCheckpoint
	if err := json.Unmarshal(raw, &got); err != nil {
		return nil, err
	}
	start, err := strconv.ParseUint(got.StartTicks, 10, 64)
	got.CapturedBytes = len(raw)
	if err != nil || start == 0 || got.PID <= 0 || got.Schema != 1 || got.ByteLimit != radosMutationTraceLimit || got.EventLimit != 48 || got.Phase != phase || got.Pool != pool || got.Namespace != namespace || got.Path != path || got.Token != token || token == "" || got.Seq < 0 || got.Dropped < 0 || got.WriteFailures < 0 || len(got.Events) > 48 || len(got.Mutations) > 3 {
		return nil, fmt.Errorf("checkpoint identity or bounds mismatch")
	}
	return &got, nil
}

func completeRadosMutationCheckpoint(got *radosMutationCheckpoint) error {
	if got == nil || got.Stage != "complete" || got.WriteFailures != 0 || len(got.CleanupErrors) != 0 || len(got.Mutations) != 3 {
		return fmt.Errorf("late checkpoint incomplete")
	}
	ids := map[uint64]bool{}
	for index, raw := range got.Clients {
		var client struct {
			Label      string `json:"label"`
			ID         uint64 `json:"client_id"`
			Timeout    string `json:"osd_timeout"`
			MonTimeout string `json:"mon_timeout"`
		}
		if err := json.Unmarshal(raw, &client); err != nil {
			return err
		}
		if index >= 3 || client.Label != []string{"writer", "reader", "late-writer"}[index] || client.ID == 0 || ids[client.ID] || client.MonTimeout != "10" || client.Timeout != []string{"10", "30", "2"}[index] {
			return fmt.Errorf("late client identity/config incomplete")
		}
		ids[client.ID] = true
	}
	if len(ids) != 3 {
		return fmt.Errorf("late clients missing")
	}
	for index, raw := range got.Mutations {
		var mutation struct {
			Operation string  `json:"operation"`
			Object    string  `json:"object"`
			Errno     int     `json:"errno"`
			Completed float64 `json:"completed"`
		}
		if err := json.Unmarshal(raw, &mutation); err != nil {
			return err
		}
		name := []string{"truncate", "remove", "compound"}[index]
		if mutation.Operation != name || mutation.Object != "late-"+name || mutation.Errno != 110 || mutation.Completed <= 0 {
			return fmt.Errorf("late mutation checkpoint contradicts timeout contract")
		}
	}
	if got.Dropped+len(got.Events) != got.Seq {
		return fmt.Errorf("trace loss counts do not join")
	}
	for _, raw := range got.Events {
		var event struct {
			Client   uint64 `json:"client_id"`
			Observed uint64 `json:"observed_client_id"`
			Changed  bool   `json:"client_generation_changed"`
			Error    string `json:"identity_error"`
		}
		if err := json.Unmarshal(raw, &event); err != nil {
			return err
		}
		if !ids[event.Client] || event.Observed != event.Client || event.Changed || event.Error != "" {
			return fmt.Errorf("trace client generation unavailable or changed")
		}
	}
	return nil
}

func allocateRadosMutationCheckpoint() (string, string, error) {
	nonce := make([]byte, 16)
	if _, err := rand.Read(nonce); err != nil {
		return "", "", err
	}
	token := hex.EncodeToString(nonce)
	return "/tmp/rados-mutation-" + token + ".json", token, nil
}

// capture reads only the owned file; failure is diagnostic unavailability. It
// never changes the primary command result or repeats a mutation.
func captureRadosMutationCheckpoint(ctx context.Context, client testcontainers.Container, phase, pool, namespace, path, token string) (*radosMutationCheckpoint, error) {
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("checkpoint unavailable: %w", err)
	}
	stream, err := client.CopyFileFromContainer(ctx, path)
	if err != nil {
		return nil, fmt.Errorf("checkpoint unavailable: %w", err)
	}
	if stream == nil {
		return nil, fmt.Errorf("checkpoint unavailable: no stream")
	}
	defer func() { _ = stream.Close() }()
	closed := make(chan struct{})
	stop := context.AfterFunc(ctx, func() { _ = stream.Close(); close(closed) })
	defer func() {
		if !stop() {
			<-closed
		}
	}()
	raw, readErr := io.ReadAll(io.LimitReader(stream, radosMutationTraceLimit+1))
	if err := ctx.Err(); err != nil {
		return nil, fmt.Errorf("checkpoint read incomplete: %w", err)
	}
	if readErr != nil {
		return nil, fmt.Errorf("checkpoint read incomplete: %w", readErr)
	}
	return decodeRadosMutationCheckpoint(raw, phase, pool, namespace, path, token)
}

func logRadosMutationCheckpoint(t *testing.T, got *radosMutationCheckpoint, err error) {
	t.Helper()
	if err != nil {
		t.Logf("RADOS_MUTATION_CHECKPOINT incomplete=%q", err)
		return
	}
	// Path/token are transport ownership fields rather than observations.
	copy := *got
	copy.Path = ""
	copy.Token = ""
	encoded, _ := json.Marshal(copy)
	t.Logf("RADOS_MUTATION_CHECKPOINT captured_bytes=%d byte_limit=%d %s", got.CapturedBytes, radosMutationTraceLimit, encoded)
}

// No new native process is launched after failure: its mandatory independent
// stop/inspection allowance can outlive the caller's diagnostic time budget.
// The pinned archive-copy API carries ctx into its HTTP body. Closing and
// joining the reader is still settlement, not a universal backend wall clock.
func captureRadosMutationFailure(t *testing.T, parent context.Context, client testcontainers.Container, pool, namespace, path, token string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 8*time.Second)
	defer cancel()
	got, err := captureRadosMutationCheckpoint(ctx, client, "late", pool, namespace, path, token)
	logRadosMutationCheckpoint(t, got, err)
}
