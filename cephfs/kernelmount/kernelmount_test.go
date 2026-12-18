package kernelmount

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelowner"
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
	if _, err := Run(t.Context(), "img"); err == nil {
		t.Fatal("Run without WithConfig succeeded")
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
