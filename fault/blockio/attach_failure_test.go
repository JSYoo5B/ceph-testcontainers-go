package blockio

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// registeringControl answers the commands that register osd.0. registered runs
// at the last of them, the removal of the key file.
type registeringControl struct {
	testcontainers.Container
	registered func()
}

func (c *registeringControl) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	if args[0] == "rm" && c.registered != nil {
		c.registered()
	}
	return clustertest.Reply(args, 0, []byte("0"))
}

func (c *registeringControl) CopyToContainer(context.Context, []byte, string, int64) error {
	return nil
}

func (c *registeringControl) Terminate(context.Context, ...testcontainers.TerminateOption) error {
	return nil
}

// newAttachFixture returns a ready backend and a cluster that can register an
// OSD on it.
func newAttachFixture(t *testing.T, registered func()) (*Container, *lifetimeReceipts, *ceph.Container) {
	t.Helper()
	b, m := newLifetimeFixture(t)
	b.device = faulthook.BlockDevice{HostPath: "/dev/mapper/" + b.name, Major: 253, Minor: 1, SizeBytes: b.size}
	return b, m, testhelper.TestCluster(&registeringControl{registered: registered}, testhelper.TestConfig{StartupTimeout: time.Minute})
}

// attachWithoutContainer requires AttachOSD to fail with a registered OSD that
// has no container.
func attachWithoutContainer(t *testing.T, ctx context.Context, b *Container, cluster *ceph.Container) error {
	t.Helper()
	osd, err := b.AttachOSD(ctx, cluster)
	if err == nil || osd == nil || osd.Container != nil {
		t.Fatalf("AttachOSD returned %+v, %v; want a registered OSD without a container", osd, err)
	}
	return err
}

// requireRetained requires Terminate to refuse with reason and to have removed
// nothing.
func requireRetained(t *testing.T, b *Container, m *lifetimeReceipts, reason string) {
	t.Helper()
	if err := b.Terminate(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), reason) {
		t.Fatalf("Terminate returned %v, want %s", err, reason)
	}
	if m.removeCalls != 0 || m.detachCalls != 0 || m.unlinkCalls != 0 || m.keeper.calls != 0 {
		t.Fatalf("a retained chain was released: remove=%d detach=%d unlink=%d keeper=%d", m.removeCalls, m.detachCalls, m.unlinkCalls, m.keeper.calls)
	}
}

func TestTerminateAfterAttachFailedBeforeTheContainer(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	b, m, cluster := newAttachFixture(t, cancel)
	if err := attachWithoutContainer(t, ctx, b, cluster); !errors.Is(err, context.Canceled) {
		t.Fatalf("AttachOSD: %v", err)
	}
	requireRetained(t, b, m, "retain-claim")
	if err := cluster.Terminate(t.Context()); err != nil {
		t.Fatal(err)
	}
	m.opens = 1
	requireRetained(t, b, m, "retain-busy")
	m.opens = 0
	if err := b.Terminate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if m.removeCalls != 1 || m.detachCalls != 1 || m.actualUnlinks != 1 || m.keeper.calls != 1 || !b.released {
		t.Fatalf("released=%t remove=%d detach=%d unlink=%d keeper=%d", b.released, m.removeCalls, m.detachCalls, m.actualUnlinks, m.keeper.calls)
	}
}

// lossyEngine is an engine that accepts every creation and drops its reply. It
// counts the creations and lists no container or network.
// testcontainers resolves the engine once per process, so the server stays for
// the process; no other test of this package reaches an engine.
type lossyEngine struct {
	url       string
	creations atomic.Int32
}

var startLossyEngine = sync.OnceValue(func() *lossyEngine {
	e := &lossyEngine{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Api-Version", "1.45")
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/containers/create"):
			e.creations.Add(1)
			panic(http.ErrAbortHandler)
		case strings.HasSuffix(r.URL.Path, "/containers/json"), strings.HasSuffix(r.URL.Path, "/networks"):
			_, _ = io.WriteString(w, "[]")
		case strings.Contains(r.URL.Path, "/images/"):
			_, _ = io.WriteString(w, `{"Config":{}}`)
		default:
			_, _ = io.WriteString(w, "{}")
		}
	}))
	e.url = "tcp://" + server.Listener.Addr().String()
	return e
})

// The cluster cannot confirm the removal of a container whose create reply was
// lost, so its claim keeps the device.
func TestTerminateRetainsTheDeviceAfterALostCreateReply(t *testing.T) {
	engine := startLossyEngine()
	t.Setenv("DOCKER_HOST", engine.url)
	t.Setenv("TESTCONTAINERS_RYUK_DISABLED", "true")
	before := engine.creations.Load()
	b, m, cluster := newAttachFixture(t, nil)
	err := attachWithoutContainer(t, t.Context(), b, cluster)
	if engine.creations.Load() == before {
		t.Fatalf("the engine saw no creation: %v", err)
	}
	if err := cluster.Terminate(t.Context()); err == nil || !strings.Contains(err.Error(), "claims retained") {
		t.Fatalf("cluster Terminate: %v", err)
	}
	requireRetained(t, b, m, "retain-claim")
}
