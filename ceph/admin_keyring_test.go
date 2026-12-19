package ceph

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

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
	exit    int
	execErr error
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
		{"timeout", nil, context.DeadlineExceeded, 0, context.DeadlineExceeded},
		{"refused", nil, nil, 13, ErrNativeFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, files := newOSDKeyFileCluster(t)
			files.copyErr = tc.copyErr
			mon := adminProbeMon{files, tc.exit, tc.execErr}
			err := verifyAdminKey(t.Context(), mon, []byte("private entry"))
			if !errors.Is(err, tc.want) || tc.copyErr != nil && !errors.Is(err, tc.copyErr) {
				t.Fatalf("missing cause or category: %v", err)
			}
			if strings.Contains(err.Error(), "private") || strings.Contains(err.Error(), "could not authenticate") != (tc.exit != 0) {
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
