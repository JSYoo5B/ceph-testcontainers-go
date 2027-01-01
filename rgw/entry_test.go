package rgw

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/testcontainers/testcontainers-go"
)

const testImage = "ghcr.io/jsyoo5b/ceph-testcontainers-all:official-20.2.6"

var _ testcontainers.Container = (*Gateway)(nil)

func TestGatewayOptionsRejectInvalidCompositionBeforeRuntime(t *testing.T) {
	for _, test := range []struct {
		name, want string
		opts       []testcontainers.ContainerCustomizer
	}{
		{"duplicate initial gateways", "duplicated", []testcontainers.ContainerCustomizer{WithGateways(Config{Name: "a"}, Config{Name: "a"})}},
		{"invalid initial gateway", "RGW name must use", []testcontainers.ContainerCustomizer{WithGateways(Config{Name: "invalid/name"})}},
		{"blank image", "image", []testcontainers.ContainerCustomizer{ceph.WithImageOptions(ceph.ImageOptions{}.WithRGWImage(" \t"))}},
		{"no initial OSDs/zero-last", "WithNoInitialOSDs requires no initial user pools", []testcontainers.ContainerCustomizer{WithGateways(), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs())}},
		{"no initial OSDs/zero-first", "WithNoInitialOSDs requires no initial user pools", []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs()), WithGateways()}},
		{"no initial managers/zero-last", "no initial", []testcontainers.ContainerCustomizer{WithGateways(), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialManagers())}},
		{"no initial managers/zero-first", "no initial", []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialManagers()), WithGateways()}},
	} {
		t.Run(test.name, func(t *testing.T) {
			var customizers atomic.Int32
			opts := append(test.opts, testcontainers.CustomizeRequestOption(func(*testcontainers.GenericContainerRequest) error { customizers.Add(1); return nil }))
			// Validation runs before the context is consulted, so a canceled
			// context separates a rejection from an attempt to start.
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			cluster, err := ceph.Run(ctx, testImage, opts...)
			if cluster != nil || !errors.Is(err, ceph.ErrInvalidRequest) || errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), test.want) || customizers.Load() != 0 {
				t.Fatalf("invalid gateway composition reached runtime: cluster=%v err=%v customizers=%d", cluster, err, customizers.Load())
			}
		})
	}
}

func TestDefaultGatewayAppliesOnlyWithoutExplicitGateways(t *testing.T) {
	for _, tc := range []struct {
		opts []ceph.Option
		want string
	}{
		{[]ceph.Option{defaultGateway()}, ""},
		{[]ceph.Option{WithGateways(Config{Name: "s3"}), defaultGateway()}, "s3"},
	} {
		services, err := testhelper.TestApply(tc.opts...)
		if err != nil || len(services) != 1 {
			t.Fatalf("bootstraps: %v %v", services, err)
		}
		if b, ok := services[0].(*rgwBootstrap); !ok || len(b.configs) != 1 || b.configs[0].Name != tc.want {
			t.Fatalf("gateways = %+v, want %q", services[0], tc.want)
		}
	}
}

func TestEntryPointsRejectMissingCluster(t *testing.T) {
	ctx := t.Context()
	if _, err := Start(ctx, nil, Config{}); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("nil cluster Start = %v, want ErrInvalidRequest", err)
	}
	if err := (&Gateway{GatewayName: "a"}).Remove(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("Remove without a cluster = %v, want ErrInvalidRequest", err)
	}
	if err := (*Gateway)(nil).Remove(ctx); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("nil gateway Remove = %v, want ErrInvalidRequest", err)
	}
	if _, err := Gateways(ctx, nil); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("nil cluster Gateways = %v, want ErrInvalidRequest", err)
	}
}

func TestSerializedGatewayMutationQueuedDeadline(t *testing.T) {
	operations := map[string]func(context.Context, *ceph.Container) error{
		"Remove": func(ctx context.Context, c *ceph.Container) error {
			return testGateway(c, nil, Config{Name: "queued"}).Remove(ctx)
		},
		"StartBridge": func(ctx context.Context, c *ceph.Container) error {
			_, err := Start(ctx, c, Config{Name: "queued"})
			return err
		},
		"StartHost": func(ctx context.Context, c *ceph.Container) error {
			gateway, err := Start(ctx, c, Config{SkipUserCreation: true})
			if gateway != nil {
				t.Error("busy host owner returned a gateway")
			}
			return err
		},
		"Gateways": func(ctx context.Context, c *ceph.Container) error { _, err := Gateways(ctx, c); return err },
	}
	for name, operation := range operations {
		t.Run(name, func(t *testing.T) {
			control := &clustertest.NativeCallCounter{}
			cluster := testCluster(control, testhelper.TestConfig{StartupTimeout: time.Second, HostNetwork: name == "StartHost", PublicAddress: "127.0.0.1"}, nil)
			clustertest.AssertContextLockQueued(t, testhelper.TestState(cluster).Mutex, func(ctx context.Context) error { return operation(ctx, cluster) })
			if control.Execs.Load() != 0 || testhelper.TestState(cluster).PortLeases != 0 || len(testhelper.TestServices(cluster)) != 0 || len(gateways(cluster).byName) != 0 {
				t.Fatal("queued caller created containers, port leases or gateway inventory")
			}
		})
	}
}

func TestGatewaySnapshotsCopyOwnedDescriptors(t *testing.T) {
	x, y := &Gateway{GatewayName: "x"}, &Gateway{GatewayName: "y"}
	cluster := testCluster(nil, testhelper.TestConfig{}, nil)
	gateways(cluster).byName["y"], gateways(cluster).byName["x"] = y, x
	snapshot, err := Gateways(t.Context(), cluster)
	if err != nil || len(snapshot) != 2 || snapshot[0] != x || snapshot[1] != y {
		t.Fatalf("gateway descriptors/order: %v %v", snapshot, err)
	}
	snapshot[0] = nil
	if gateways(cluster).byName["x"] != x || gateways(cluster).Sorted()[0] != x {
		t.Fatal("gateway snapshot modified ownership map")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Gateways(ctx, cluster); !errors.Is(err, context.Canceled) {
		t.Fatalf("expired context listed gateways: %v", err)
	}
	if registry := gateways(cluster); len(registry.Secrets()) != 4 || len(registry.ConfigTargets()) != 0 {
		t.Fatalf("descriptors without containers became config targets: %v", registry.ConfigTargets())
	}
}

func TestGatewayRegistryRetainsOwnedDiagnosticMetadata(t *testing.T) {
	cluster := testCluster(nil, testhelper.TestConfig{}, nil)
	registry := gateways(cluster)
	// Only descriptor identity is read here; no Docker operation is substituted.
	ctr := &rgwTestContainer{id: "owned-gateway"}
	registry.byName["a"] = &Gateway{Container: ctr, GatewayName: "a", AccessKey: "ak", SecretKey: "sk"}
	registry.byName["nil"] = nil
	if gateways(cluster) != registry {
		t.Fatal("owned gateway state was replaced")
	}
	if secrets := registry.Secrets(); len(secrets) != 2 || secrets[0] != "ak" || secrets[1] != "sk" {
		t.Fatalf("owned credential redaction metadata: %v", secrets)
	}
	if targets := registry.ConfigTargets(); len(targets) != 1 || targets["rgw.a"] != ctr {
		t.Fatalf("owned configuration targets: %v", targets)
	}
}

func TestGatewayImageOptionFillsMissingRoleInRunWithImageSet(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	cluster, err := ceph.Run(ctx, "", ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(ceph.ImageSet{Essential: "core", Client: "toolkit"}).WithRGWImage("service-image")), WithGateways())
	if cluster != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("service image option did not reach canceled admission: %v %v", cluster, err)
	}
}

// TestWithGatewaysCopiesItsConfigsWhenCalled changes the caller's slice and
// TLS bytes after WithGateways and before Run applies the option: Run sees
// the configs as they were when the option was created.
func TestWithGatewaysCopiesItsConfigsWhenCalled(t *testing.T) {
	material := testRGWTLSMaterial(t)
	certificate, key := bytes.Clone(material.CertificatePEM), bytes.Clone(material.PrivateKeyPEM)
	configs := []Config{{Name: "s3", TLS: material}}
	option := WithGateways(configs...)
	configs[0].Name = "changed"
	material.CertificatePEM[0], material.PrivateKeyPEM[0] = 'x', 'x'
	configs[0].TLS = nil
	services, err := testhelper.TestApply(option)
	if err != nil || len(services) != 1 {
		t.Fatalf("bootstraps: %v %v", services, err)
	}
	b, ok := services[0].(*rgwBootstrap)
	if !ok || len(b.configs) != 1 || b.configs[0].Name != "s3" || b.configs[0].TLS == nil ||
		!bytes.Equal(b.configs[0].TLS.CertificatePEM, certificate) || !bytes.Equal(b.configs[0].TLS.PrivateKeyPEM, key) {
		t.Fatalf("Run saw the caller's later changes: %+v", services)
	}
	if err := b.Prepare(nil, nil); err != nil {
		t.Fatalf("the captured TLS material no longer validates: %v", err)
	}
}
