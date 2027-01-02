package ceph

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/containerd/errdefs"
	"github.com/moby/moby/api/types/container"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestAdoptAdminKeyringRejectsInvalidInputs(t *testing.T) {
	c := &Container{}
	c.bootstrap.recordKeyring([]byte("original"))
	images := ImageSet{All: "example.invalid/ceph:test"}
	for _, input := range []string{"[client.other]\nkey = private", "[client.admin]\nkey = private!", "[client.admin]\nkey = private\nkey = private"} {
		err := c.AdoptAdminKeyring(t.Context(), []byte(input), images)
		if !errors.Is(err, ErrInvalidRequest) || strings.Contains(err.Error(), "private") {
			t.Fatal("expected a redacted invalid request")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := c.AdoptAdminKeyring(ctx, nil, images); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled adoption: %v", err)
	}
	_, key := c.bootstrap.clones()
	if string(key) != "original" {
		t.Fatal("rejected adoption changed the bootstrap keyring")
	}
}

// adminProbeMon supplies only the verification and cleanup results.
// Output is deliberately sensitive even when the command fails.
type adminProbeMon struct {
	*osdKeyFileMon
	exit     int
	execErr  error
	state    *container.State
	stateErr error
}

func (m adminProbeMon) State(context.Context) (*container.State, error) {
	return m.state, m.stateErr
}

func (m adminProbeMon) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if args[0] == "rm" {
		return m.osdKeyFileMon.Exec(ctx, args, opts...)
	}
	return m.exit, strings.NewReader("private output"), m.execErr
}

func TestVerifyAdminKeyFailures(t *testing.T) {
	engine := errors.New("engine unavailable")
	for _, tc := range []struct {
		name             string
		copyErr, execErr error
		exit             int
		want             error
	}{
		{"stage", engine, nil, 0, ErrEnvironmentUnavailable},
		{"stage reply lost", errdefs.ErrConflict, nil, 0, errdefs.ErrConflict},
		{"probe reply lost", nil, errdefs.ErrNotFound, 0, errdefs.ErrNotFound},
		{"timeout", nil, context.DeadlineExceeded, 0, context.DeadlineExceeded},
		{"refused", nil, nil, 13, ErrNativeFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, files := newOSDKeyFileCluster(t)
			files.copyErr = tc.copyErr
			mon := adminProbeMon{osdKeyFileMon: files, exit: tc.exit, execErr: tc.execErr}
			err := verifyAdminKey(t.Context(), mon, []byte("private entry"))
			if !errors.Is(err, tc.want) || tc.copyErr != nil && !errors.Is(err, tc.copyErr) {
				t.Fatalf("missing cause or category: %v", err)
			}
			if errors.Is(err, ErrInvalidRequest) || strings.Contains(err.Error(), "private") || strings.Contains(err.Error(), "could not authenticate") != (tc.exit != 0) {
				t.Fatal("unsafe or misleading verification error")
			}
			if len(files.removed) != 1 || files.removed[0] != files.copied[0] {
				t.Fatal("staged file cleanup was not attempted")
			}
		})
	}
}

func TestAdminCLIStartErrorKeepsCause(t *testing.T) {
	cause := errors.New("pull failed")
	for _, tc := range []struct{ cause, want error }{{cause, ErrEnvironmentUnavailable}, {context.DeadlineExceeded, context.DeadlineExceeded}} {
		err := adminCLIStartError(t.Context(), nil, "example.invalid/ceph:test", "control", tc.cause)
		var startup *StartupFailure
		if !errors.Is(err, tc.cause) || !errors.Is(err, tc.want) || !errors.As(err, &startup) {
			t.Fatalf("lost startup classification: %v", err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := adminCLIStartError(ctx, nil, "example.invalid/ceph:test", "client", cause)
	if !errors.Is(err, context.Canceled) || !errors.Is(err, cause) || errors.Is(err, ErrEnvironmentUnavailable) {
		t.Fatalf("lost cancellation: %v", err)
	}
}

func TestAdoptAdminKeyringMonitorAdmission(t *testing.T) {
	running := &container.State{Running: true}
	const key = "bmV3"
	for _, tc := range []struct {
		name       string
		state      *container.State
		inspectErr error
		want       error
	}{
		{"stopped", &container.State{}, nil, ErrInvalidRequest},
		{"paused", &container.State{Running: true, Paused: true}, nil, ErrInvalidRequest},
		{"missing", nil, fmt.Errorf("%s: %w", key, errdefs.ErrNotFound), ErrInvalidRequest},
		{"engine", nil, errors.New("engine unavailable " + key), ErrEnvironmentUnavailable},
		{"canceled", nil, context.Canceled, context.Canceled},
		{"lost reply", running, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, files := newOSDKeyFileCluster(t)
			c.Container = adminProbeMon{osdKeyFileMon: files, state: tc.state, stateErr: tc.inspectErr, execErr: fmt.Errorf("%s: %w", key, errdefs.ErrConflict)}
			images := ImageSet{All: "example.invalid/ceph:test"}
			c.bootstrap.recordKeyring([]byte("original"))
			err := c.AdoptAdminKeyring(t.Context(), keyringEntry("client.admin", key), images)
			if err == nil || strings.Contains(err.Error(), key) || errors.Is(err, errdefs.ErrConflict) || errors.Is(err, errdefs.ErrNotFound) {
				t.Fatalf("expected a redacted error: %v", err)
			}
			if tc.want == nil {
				if classified(err) || len(files.copied) != 1 || len(files.removed) != 1 || files.removed[0] != files.copied[0] {
					t.Fatalf("lost verification reply: %v, copies %d, removals %d", err, len(files.copied), len(files.removed))
				}
			} else if !errors.Is(err, tc.want) || len(files.copied) != 0 || len(files.removed) != 0 {
				t.Fatalf("admission: %v, want %v before staging, copies %d, removals %d", err, tc.want, len(files.copied), len(files.removed))
			}
			_, got := c.bootstrap.clones()
			if string(got) != "original" {
				t.Fatal("failed verification changed the bootstrap keyring")
			}
		})
	}
}

// Verification succeeds. Removal fails first at the old toolkit (immediately
// after publication), then at control on the same fixture after toolkit removal.
func TestAdoptAdminKeyringInterruptedRemoval(t *testing.T) {
	c, files := newOSDKeyFileCluster(t)
	c.Container = adminProbeMon{osdKeyFileMon: files, state: &container.State{Running: true}}
	images := ImageSet{Essential: "example.invalid/essential:test", Client: "example.invalid/client:test"}
	c.settings.imageSet = &images
	c.bootstrap.recordKeyring(keyringEntry("client.admin", "b2xk"))
	const key = "bmV3"
	entry := keyringEntry("client.admin", key)
	failure := errors.New("lost removal reply " + key)
	toolkit := &controlStateFake{id: "toolkit", terminateErr: failure}
	control := &controlStateFake{id: "control", terminateErr: failure}
	c.controlPlane.publish(control, nil)
	c.toolkit.publish(toolkit)
	c.toolkit.markReady(true)
	for i, phase := range []string{"toolkit", "control"} {
		err := c.AdoptAdminKeyring(t.Context(), entry, images)
		if !errors.Is(err, ErrEnvironmentUnavailable) || strings.Contains(err.Error(), key) {
			t.Fatal(phase, "expected redacted engine failure")
		}
		_, got := c.bootstrap.clones()
		if string(got) != string(entry) || c.serviceAdminGeneration().ready || len(files.removed) != i+1 || files.removed[i] != files.copied[i] {
			t.Fatal(phase, "wrong published state or staging residue")
		}
		if control.terminations != i || toolkit.terminations != i+1 || c.controlPlane.current() != control || (i == 0 && c.toolkit.current() != toolkit) || (i == 1 && c.toolkit.current() != nil) {
			t.Fatal(phase, "incorrect CLI ownership")
		}
		toolkit.terminateErr = nil
	}
	control.terminateErr = nil
	if err := c.Terminate(t.Context()); err != nil || control.terminations != 2 || toolkit.terminations != 2 {
		t.Fatal("termination did not settle retained CLI handles")
	}
}

// Model a cancelled copy with an uncertain outcome. The cleanup must
// still get a live context and report a failed removal alongside cancellation.
func TestAdoptAdminKeyringStageCleanup(t *testing.T) {
	c, files := newOSDKeyFileCluster(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	files.rmExit = 1
	err := c.authLedger().placeDaemonKeyring(ctx, files, "client.admin", "bmV3", serviceAdminPath)
	if !errors.Is(err, context.Canceled) || !errors.Is(err, ErrNativeFailure) || !strings.Contains(err.Error(), "remove staged admin keyring") {
		t.Fatal("missing original cancellation or independent cleanup failure")
	}
	if len(files.copied) != 1 || len(files.removed) != 1 || files.removed[0] != files.copied[0] || !strings.HasPrefix(files.removed[0], serviceAdminPath+".tc-") {
		t.Fatal("cleanup did not target this attempt's staged file")
	}
}

func TestAdminKeyringStateRefusalsKeepDiagnosticsHidden(t *testing.T) {
	for _, c := range []*Container{nil, {}} {
		err := c.AdoptAdminKeyring(t.Context(), []byte("[client.admin]\nkey = YWJj"), ImageSet{All: "example.invalid/ceph:test"})
		if !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("adoption: %v", err)
		}
	}
	cause := fmt.Errorf("private: %w", errdefs.ErrConflict)
	if err := safeDispatchedAdminError(t.Context(), cause, "private"); err == nil || classified(err) || errors.Is(err, cause) || strings.Contains(err.Error(), "private") {
		t.Fatalf("unsafe dispatch error: %v", err)
	}
	for _, err := range []error{serviceAdminError(t.Context(), cause), safeAdminError(t.Context(), cause, "private")} {
		if !errors.Is(err, ErrInvalidRequest) || errors.Is(err, ErrEnvironmentUnavailable) || errors.Is(err, cause) || strings.Contains(err.Error(), "private") {
			t.Fatalf("unsafe refusal: %v", err)
		}
	}
}

// A wrong argument is refused while another operation holds the topology lock.
func TestAdoptAdminKeyringRefusalHappensBeforeLock(t *testing.T) {
	valid := keyringEntry("client.admin", "bmV3")
	all := ImageSet{All: "example.invalid/ceph:test"}
	for name, tc := range map[string]struct {
		keyring []byte
		images  ImageSet
	}{
		"no key":              {nil, all},
		"undecodable key":     {[]byte("[client.admin]\nkey = private!"), all},
		"no images":           {valid, ImageSet{}},
		"no client for split": {valid, ImageSet{Essential: "example.invalid/essential:new"}},
	} {
		t.Run(name, func(t *testing.T) {
			split := ImageSet{Essential: "example.invalid/essential:test", Client: "example.invalid/client:test"}
			c := &Container{settings: options{imageSet: &split, startupTimeout: time.Second}}
			c.mu.Lock()
			defer c.mu.Unlock()
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			if err := c.AdoptAdminKeyring(ctx, tc.keyring, tc.images); !errors.Is(err, ErrInvalidRequest) || ctx.Err() != nil {
				t.Fatalf("err %v, context %v", err, ctx.Err())
			}
		})
	}
}
