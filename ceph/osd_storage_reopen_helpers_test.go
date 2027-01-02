package ceph

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/containerd/errdefs"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// reopenFault forwards the real runner unchanged and calls after once the
// runner has returned a container without an error, so that the fault lands
// after creation and readiness. An error of after replaces the reply. It never
// replaces a failure of the runtime, retries a creation or changes the
// customizers of the request.
type reopenFault struct {
	next     func(context.Context, string, ...testcontainers.ContainerCustomizer) (testcontainers.Container, error)
	after    func() error
	calls    int
	observed testcontainers.Container
}

func (f *reopenFault) run(ctx context.Context, image string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
	f.calls++
	ctr, err := f.next(ctx, image, opts...)
	if err != nil || ctr == nil {
		return ctr, err
	}
	f.observed = ctr
	if err := f.after(); err != nil {
		return nil, err
	}
	return ctr, nil
}

// reopenCluster is a cluster whose only OSD is detached and holds the only
// copy of an object. The tests of it are in package ceph because they replace
// its private container runner.
type reopenCluster struct {
	*Container
	docker   *mobycl.Client
	client   testcontainers.Container
	image    string
	pool     string
	volume   string
	oldID    string
	osd      int
	detached *DetachedOSD
	// since is the time of the engine right before the reopen.
	since      string
	terminated bool
}

func newReopenCluster(t *testing.T, ctx context.Context, pool string) *reopenCluster {
	t.Helper()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = docker.Close() })
	image := cmp.Or(os.Getenv("CEPH_TEST_ESSENTIAL_IMAGE"), os.Getenv("CEPH_TEST_IMAGE"), testImage)
	images := ImageSet{Essential: image, Client: cmp.Or(os.Getenv("CEPH_TEST_CLIENT_IMAGE"), image)}
	c, err := Run(ctx, image, WithImageOptions(ImageOptions{}.WithImageSet(images)), WithClusterConfig(ClusterConfig{}.WithNoInitialOSDs()), WithOSDStorage(OSDStorage{}.WithVolume().WithStartupBenchmark(OSDBenchmarkSkip)))
	r := &reopenCluster{Container: c, docker: docker.Client, image: image, pool: pool}
	if c != nil {
		t.Cleanup(func() {
			if r.terminated {
				return
			}
			cleanup, done := context.WithTimeout(context.Background(), 3*time.Minute)
			defer done()
			if err := c.Terminate(cleanup); err != nil {
				t.Error("module cleanup after a failure", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	original, err := c.AddOSD(ctx)
	if err != nil {
		t.Fatal(err)
	}
	r.osd, r.oldID, r.volume = original.ID, original.GetContainerID(), c.fleet.stores.volume.name
	if _, err := c.CreatePool(ctx, PoolConfig{Name: pool, Application: "rados", Replicas: 1, MinSize: 1, PGNum: 1}); err != nil {
		t.Fatal(err)
	}
	if err := observeWaitCluster(c).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	if r.client, err = c.featureClient().startedContainer(ctx); err != nil {
		t.Fatal(err)
	}
	r.bytes(t, ctx, "seed")
	// The cluster is new, so noout is unset; the flag is set and cleared
	// directly because a test of package ceph cannot import package override.
	if _, err := c.Ceph(ctx, "osd", "set", string(OSDFlagNoOut)); err != nil {
		t.Fatal(err)
	}
	if r.detached, err = original.Detach(ctx); err != nil {
		t.Fatal(err)
	}
	r.requireGone(t, ctx, r.oldID)
	if !c.native.calls.fenced[r.oldID] {
		t.Fatal("detached instance lost its fence")
	}
	r.since = r.clock(t, ctx)
	return r
}

// inject makes after follow the next creation of a container by the OSD
// stores, and returns the fault and what ends it.
func (r *reopenCluster) inject(t *testing.T, after func() error) (*reopenFault, func()) {
	t.Helper()
	fault, previous := &reopenFault{next: runContainer, after: after}, r.fleet.stores.runner
	restore := func() { r.fleet.stores.runner = previous }
	r.fleet.stores.runner = fault.run
	t.Cleanup(restore)
	return fault, restore
}

// requireConsumed requires that the reopen used up the detached handle, that
// the cluster holds the candidate in its place, and that the engine created
// one container, the one that the runner returned.
func (r *reopenCluster) requireConsumed(t *testing.T, ctx context.Context, candidate *OSDContainer, fault *reopenFault) {
	t.Helper()
	if r.fleet.osdHandles.get(r.osd) != candidate || !r.detached.reopened || r.fleet.osdHandles.detachedOf(r.osd) != nil {
		t.Fatal("the reopen lost its consumed ownership")
	}
	if fault.calls != 1 || fault.observed == nil {
		t.Fatal("no successful creation was observed")
	}
	id := fault.observed.GetContainerID()
	if id == r.oldID {
		t.Fatal("runtime reused the removed instance")
	}
	if created := r.created(t, ctx, r.clock(t, ctx)); len(created) != 1 || created[0] != id {
		t.Fatal("native creation inventory differs", created)
	}
}

func (r *reopenCluster) requireNoRetry(t *testing.T, ctx context.Context) {
	t.Helper()
	if again, err := r.detached.Reopen(ctx); err == nil || again != nil || !strings.Contains(err.Error(), "already reopened") {
		t.Fatal("consumed detached handle admitted retry", err)
	}
}

// requireRecovered requires the original OSD and cluster with their data.
func (r *reopenCluster) requireRecovered(t *testing.T, ctx context.Context) {
	t.Helper()
	if err := (osdMap{r.conn()}).waitUp(ctx, []int{r.osd}); err != nil {
		t.Fatal(err)
	}
	state, err := r.osdFleet().removalOSDState(ctx, r.osd)
	if err != nil || state.UUID != r.detached.UUID() || !state.Up || !state.In {
		t.Fatal("native reopened registration differs", state, err)
	}
	fsid, err := osdMap{r.conn()}.fsid(ctx)
	if err != nil || fsid != r.detached.ClusterFSID() {
		t.Fatal("native cluster FSID changed", err)
	}
	if err := observeWaitCluster(r.Container).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	r.bytes(t, ctx, "readback")
	if _, err := r.Ceph(ctx, "osd", "unset", string(OSDFlagNoOut)); err != nil {
		t.Fatal(err)
	}
}

// terminate requires that the cluster removes these containers and the volume.
func (r *reopenCluster) terminate(t *testing.T, ctx context.Context, containers ...string) {
	t.Helper()
	if err := r.Terminate(ctx); err != nil {
		t.Fatal("module cleanup", err)
	}
	r.terminated = true
	r.requireGone(t, ctx, containers...)
	if _, err := r.docker.VolumeInspect(ctx, r.volume, mobycl.VolumeInspectOptions{}); !errdefs.IsNotFound(err) {
		t.Fatal("owned retained volume remains", err)
	}
}

func (r *reopenCluster) requireGone(t *testing.T, ctx context.Context, containers ...string) {
	t.Helper()
	for _, id := range containers {
		if _, err := r.docker.ContainerInspect(ctx, id, mobycl.ContainerInspectOptions{}); !errdefs.IsNotFound(err) {
			t.Fatal("container remains", id, err)
		}
	}
}

func (r *reopenCluster) bytes(t *testing.T, ctx context.Context, phase string) {
	t.Helper()
	data, err := command(ctx, r.client, "python3", "-c", `import rados,sys
pool,phase=sys.argv[1:]
payload=bytes((i*13+3)%251 for i in range(1048583))
with rados.Rados(conffile='/etc/ceph/ceph.conf',name='client.admin',conf={'client_mount_timeout':'10','rados_mon_op_timeout':'10','rados_osd_op_timeout':'30'}) as c:
    with c.open_ioctx(pool) as io:
        if phase=='seed':io.write_full('known-payload',payload)
        size,_=io.stat('known-payload')
        assert size==len(payload) and io.read('known-payload',size)==payload
print('verified')`, r.pool, phase)
	if err != nil || string(data) != "verified\n" {
		t.Fatal("independent known-byte oracle", err, string(data))
	}
	t.Logf("OSD_REOPEN_BYTES phase=%s bytes=1048583 verified=true", phase)
}

func (r *reopenCluster) clock(t *testing.T, ctx context.Context) string {
	t.Helper()
	info, err := r.docker.Info(ctx, mobycl.InfoOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return info.Info.SystemTime
}

// created lists the containers of the cluster that the engine created since
// the reopen began.
func (r *reopenCluster) created(t *testing.T, ctx context.Context, until string) []string {
	t.Helper()
	stream := r.docker.Events(ctx, mobycl.EventsListOptions{Since: r.since, Until: until, Filters: make(mobycl.Filters).Add("type", "container").Add("event", "create").Add("label", fmt.Sprintf("%s=%s", clusterOwnerLabel, r.startup.ownerID()))})
	var ids []string
	for {
		select {
		case event := <-stream.Messages:
			ids = append(ids, event.Actor.ID)
		case err := <-stream.Err:
			if !errors.Is(err, io.EOF) {
				t.Fatal("native creation events", err)
			}
			return ids
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}
