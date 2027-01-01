package kernelmount

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"testing/synctest"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelowner"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestValidate(t *testing.T) {
	base := Config{Filesystem: &cephfs.Filesystem{FilesystemName: "fs"}, Client: &ceph.ClientConfig{}}
	config, err := validate("img", base)
	if err != nil || config.Root != "/" || config.Timeout != defaultTimeout {
		t.Fatalf("valid config: %+v, %v", config, err)
	}
	for name, mutate := range map[string]func(*Config){
		"unbounded flags":  func(c *Config) { c.RecoverSession = "clean,ro" },
		"no filesystem":    func(c *Config) { c.Filesystem = nil },
		"no client":        func(c *Config) { c.Client = nil },
		"relative root":    func(c *Config) { c.Root = "volumes" },
		"unclean root":     func(c *Config) { c.Root = "/volumes/../x" },
		"comma root":       func(c *Config) { c.Root = "/a,b" },
		"negative timeout": func(c *Config) { c.Timeout = -1 },
	} {
		c := base
		mutate(&c)
		if _, err := validate("img", c); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestMountFailure(t *testing.T) {
	config := Config{Filesystem: &cephfs.Filesystem{FilesystemName: "fs"}, Root: "/x"}
	for raw, want := range map[string]error{
		`{"errno": 2, "key_type": 1}`:   ceph.ErrInvalidRequest,
		`{"errno": 524, "key_type": 2}`: ceph.ErrEnvironmentUnavailable,
		`{"errno": 13, "key_type": 1}`:  ceph.ErrNativeFailure,
		`{"errno": 13, "key_type": 2}`:  ceph.ErrNativeFailure,
		`{"errno": 22, "key_type": 2}`:  ceph.ErrNativeFailure,
		`{"errno": 110, "key_type": 2}`: ceph.ErrNativeFailure,
	} {
		err := mountFailure(kernelowner.Reply{Status: kernelowner.StatusFailed, Raw: []byte(raw)}, config)
		if !errors.Is(err, want) {
			t.Errorf("%s: %v, want %v", raw, err, want)
		}
	}
}

func TestRunNeedsOneConfig(t *testing.T) {
	if _, err := Run(t.Context(), "img"); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "requires WithConfig") {
		t.Fatalf("Run without WithConfig: %v", err)
	}
	if _, err := Run(t.Context(), "img", WithConfig(Config{}), WithConfig(Config{})); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "more than one WithConfig") {
		t.Fatalf("Run with two WithConfig: %v", err)
	}
}

func TestRecoveryEvidence(t *testing.T) {
	refused := kernelowner.Reply{Status: kernelowner.StatusFailed, Raw: []byte(`{"errno":22,"key_type":1}`)}
	cfg := Config{Filesystem: &cephfs.Filesystem{FilesystemName: "fs"}, Root: "/"}
	if !errors.Is(mountFailure(refused, cfg), ceph.ErrNativeFailure) {
		t.Fatal("unexpected default classification")
	}
	cfg.RecoverSession = "clean"
	if !errors.Is(mountFailure(refused, cfg), ceph.ErrEnvironmentUnavailable) {
		t.Fatal("unsupported option accepted")
	}
	for _, tc := range []struct {
		policy, options string
		want            bool
	}{
		{"", "rw", true}, {"no", "ro", true}, {"no", "", false}, {"clean", "rw", false}, {"clean", "rw,recover_session=clean", true}, {"no", "rw,recover_session=clean", false}, {"clean", "rw,recover_session=no,recover_session=clean", false},
	} {
		if policyMatches(tc.policy, tc.options) != tc.want {
			t.Errorf("unexpected evidence %+v", tc)
		}
	}
}

// ambiguousHelper answers the unmount with an ambiguous outcome and counts
// the commands and its own removal.
type ambiguousHelper struct {
	testcontainers.Container
	umounts, terminated int
}

func (h *ambiguousHelper) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	if cmd := args[min(6, len(args)):]; clustertest.Supervised(args) && len(cmd) == 7 && cmd[4] == "umount" {
		h.umounts++
		reply := []byte(`{"status":"ok","outcome":"ambiguous","detail":"another mount covers the point"}`)
		return 0, bytes.NewReader(clustertest.QuorumEnvelope(reply, nil, 0, false, false)), nil
	}
	return 1, nil, errors.New("unexpected helper command")
}

func (h *ambiguousHelper) Terminate(context.Context, ...testcontainers.TerminateOption) error {
	h.terminated++
	return nil
}

// TestTerminateKeepsAmbiguousOutcome returns the ambiguous unmount of the
// Terminate that removed the helper again on a later call, without asking
// the removed helper again.
func TestTerminateKeepsAmbiguousOutcome(t *testing.T) {
	h := &ambiguousHelper{}
	c := &Container{Container: h, RecordID: "record", confirmed: true}
	first := c.Terminate(t.Context())
	second := c.Terminate(t.Context())
	if !errors.Is(first, kernelclient.ErrUnresolved) || second != first || h.umounts != 1 || h.terminated != 1 {
		t.Fatalf("first %v, second %v, %d unmounts, %d removals", first, second, h.umounts, h.terminated)
	}
}

func TestCanceledFixtureQueueKeepsTerminationRetryable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &ambiguousHelper{}
		c := &Container{Container: h, released: true}
		c.mu.Lock()
		var ctx context.Context
		for _, call := range []func() error{
			func() error { _, _, err := c.Observe(ctx); return err },

			func() error { return c.Terminate(ctx) },
		} {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(t.Context(), time.Second)
			err := call()
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("queued call: %v", err)
			}
		}
		c.mu.Unlock()
		if c.helperOff {
			t.Fatal("canceled termination consumed the helper")
		}
		if err := c.Terminate(t.Context()); err != nil || h.terminated != 1 {
			t.Fatalf("retry: %v", err)
		}
	})
}
