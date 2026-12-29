package harness

import (
	"context"
	"path"
	"slices"
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// mirrorInitialSessionLabel is the label with which Testcontainers marks the
// containers of one test session.
const mirrorInitialSessionLabel = "org.testcontainers.sessionId"

type MirrorInitialDockerOracle struct {
	Client *mobycl.Client
	Engine string
	Before map[string]bool
}

func MirrorInitialNewDockerOracle(t *testing.T, ctx context.Context) MirrorInitialDockerOracle {
	t.Helper()
	client, engine, before := dockerBaseline(t, ctx)
	return MirrorInitialDockerOracle{Client: client, Engine: engine, Before: before}
}

func (o MirrorInitialDockerOracle) AssertPolicyOnly(t *testing.T, ctx context.Context, cliCount int, kind string) {
	t.Helper()
	ids := o.PolicyOnlyCLIIDs(t, ctx)
	if len(ids) != cliCount {
		t.Fatalf("zero construction resource graph: kind=%s new=%d want=%d ids=%v", kind, len(ids), cliCount, ids)
	}
	t.Logf("MIRROR_INITIAL_ZERO kind=%s engine=%s new_cli_containers=%d owned_daemons=0", kind, o.Engine, len(ids))
}

// PolicyOnlyCLIIDs returns the IDs of new idle CLIs in this Testcontainers
// session. Inspect stopped containers too so a failed startup cannot hide a
// mirror process. Other test processes on the same engine have distinct sessions.
func (o MirrorInitialDockerOracle) PolicyOnlyCLIIDs(t *testing.T, ctx context.Context) []string {
	t.Helper()
	info, err := o.Client.Info(ctx, mobycl.InfoOptions{})
	if err != nil || info.Info.ID != o.Engine {
		t.Fatal("original Docker engine changed", err)
	}
	listed, err := o.Client.ContainerList(ctx, mobycl.ContainerListOptions{All: true})
	if err != nil {
		t.Fatal(err)
	}
	var created []string
	for _, item := range listed.Items {
		if item.ID == "" {
			t.Fatal("empty native full container ID")
		}
		if o.Before[item.ID] || item.Labels[mirrorInitialSessionLabel] != testcontainers.SessionID() {
			continue
		}
		inspected, err := o.Client.ContainerInspect(ctx, item.ID, mobycl.ContainerInspectOptions{})
		if err != nil || inspected.Container.ID != item.ID || inspected.Container.Config == nil || inspected.Container.State == nil {
			t.Fatal("fresh exact-CID construction inspection unavailable", err)
		}
		config := inspected.Container.Config
		for _, entry := range config.Entrypoint {
			if path.Base(entry) == "rbd-mirror" || path.Base(entry) == "cephfs-mirror" {
				t.Fatal("zero construction launched a hidden mirror process")
			}
		}
		if !slices.Equal(config.Entrypoint, []string{"sleep"}) || !slices.Equal(config.Cmd, []string{"infinity"}) || !inspected.Container.State.Running {
			t.Fatal("unexpected construction container outside retained setup CLIs")
		}
		created = append(created, item.ID)
	}
	after, err := o.Client.Info(ctx, mobycl.InfoOptions{})
	if err != nil || after.Info.ID != o.Engine {
		t.Fatal("original Docker engine changed", err)
	}
	return created
}

func MirrorInitialPair(t *testing.T, host bool) (*ceph.Container, *ceph.Container, testcontainers.Container, testcontainers.Container) {
	t.Helper()
	opts := []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1))}
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	return NewMultiClusterPair(t, opts...)
}
