package krbd

import (
	"errors"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelowner"
)

func TestValidate(t *testing.T) {
	cluster, client := &ceph.Container{}, &ceph.ClientConfig{}
	base := Config{Cluster: cluster, Client: client, Pool: "krbd", Image: "subject"}
	config, err := validate("img", base)
	if err != nil || config.Timeout != defaultTimeout {
		t.Fatalf("valid config: %+v, %v", config, err)
	}
	for name, mutate := range map[string]func(*Config){
		"no cluster":         func(c *Config) { c.Cluster = nil },
		"no client":          func(c *Config) { c.Client = nil },
		"no pool":            func(c *Config) { c.Pool = "" },
		"image path":         func(c *Config) { c.Image = "a/b" },
		"bad namespace":      func(c *Config) { c.Namespace = "a/b" },
		"writable snapshot":  func(c *Config) { c.Snapshot = "s" },
		"exclusive readonly": func(c *Config) { c.Exclusive, c.ReadOnly = true, true },
		"negative timeout":   func(c *Config) { c.Timeout = -1 },
	} {
		c := base
		mutate(&c)
		if _, err := validate("img", c); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := validate("", base); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Errorf("no image: %v", err)
	}
	snapshot := base
	snapshot.Snapshot, snapshot.ReadOnly = "s", true
	if _, err := validate("img", snapshot); err != nil {
		t.Errorf("read-only snapshot: %v", err)
	}
}

func TestRunNeedsOneConfig(t *testing.T) {
	if _, err := Run(t.Context(), "img"); err == nil {
		t.Fatal("Run without WithConfig succeeded")
	}
	if _, err := Run(t.Context(), "img", WithConfig(Config{}), WithConfig(Config{})); err == nil {
		t.Fatal("Run with two WithConfig succeeded")
	}
}

func TestMapFailure(t *testing.T) {
	unsupported := kernelowner.Reply{Status: kernelowner.StatusFailed, Raw: []byte(`{"code": 6, "error": "rbd: sysfs write failed\nRBD image feature set mismatch. You can disable features unsupported by the kernel\nrbd: map failed: (6) No such device or address: unsupported features"}`)}
	if err := mapFailure(unsupported); !errors.Is(err, ceph.ErrUnsupported) {
		t.Errorf("unsupported features: %v", err)
	}
	other := kernelowner.Reply{Status: kernelowner.StatusFailed, Raw: []byte(`{"code": 1, "error": "rbd: map failed: (1) Operation not permitted"}`)}
	if err := mapFailure(other); !errors.Is(err, ceph.ErrNativeFailure) || !strings.Contains(err.Error(), "nothing was mapped") {
		t.Errorf("other failure: %v", err)
	}
}

func TestTerminateNil(t *testing.T) {
	var c *Container
	if err := c.Terminate(t.Context()); err != nil {
		t.Fatal(err)
	}
}
