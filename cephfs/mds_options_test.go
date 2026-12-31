package cephfs

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fsbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

const otherMDSImage = "example.invalid/ceph:other"

func TestResolveMDSOptions(t *testing.T) {
	for name, test := range map[string]struct {
		in   []MDSOptions
		want string
	}{
		"none":        {nil, testMDSImage},
		"zero values": {[]MDSOptions{{}, {}}, testMDSImage},
		"image":       {[]MDSOptions{{}, MDSOptions{}.WithImage(otherMDSImage)}, otherMDSImage},
		"later call":  {[]MDSOptions{MDSOptions{}.WithImage("a:1").WithImage("b:2")}, "b:2"},
	} {
		got, err := resolveMDSOptions(test.in)
		if err != nil || got.imageOr(testMDSImage) != test.want {
			t.Errorf("%s: %+v, %v", name, got, err)
		}
	}
	for name, test := range map[string]struct {
		in   []MDSOptions
		want string
	}{
		"empty":      {[]MDSOptions{MDSOptions{}.WithImage("")}, "empty"},
		"space":      {[]MDSOptions{MDSOptions{}.WithImage(" a:1")}, "whitespace"},
		"control":    {[]MDSOptions{MDSOptions{}.WithImage("a:\x00")}, "control"},
		"two values": {[]MDSOptions{MDSOptions{}.WithImage("a:1"), MDSOptions{}.WithImage("a:1")}, "more than one"},
	} {
		if _, err := resolveMDSOptions(test.in); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// addMDSFixture is a ready filesystem "tenant" with one active MDS. start
// registers each new daemon as a standby in the native map.
type addMDSFixture struct {
	fs       *Filesystem
	control  *poolFixtureContainer
	standbys []string
	images   []string
	startErr error
	noHandle bool
}

func newAddMDSFixture(t *testing.T, standby int) *addMDSFixture {
	t.Helper()
	pool := `{"pool_id":%d,"pool_name":%q,"type":1,"size":2,"min_size":1,"pg_num":8,"crush_rule":0,"pg_autoscale_mode":"off","erasure_code_profile":"","flags_names":"","quota_max_bytes":0,"quota_max_objects":0}`
	r := &addMDSFixture{control: &poolFixtureContainer{Output: map[string]string{
		"osd pool ls detail --format json": "[" + fmt.Sprintf(pool, 1, "metadata") + "," + fmt.Sprintf(pool, 2, "data") + "]",
		"auth ls --format json":            `{"auth_dump":[]}`,
	}}}
	cluster := poolFixtureCluster(r.control, 2)
	testhelper.TestSetCephFSImage(cluster, testMDSImage)
	first := &mdsScaleFixtureContainer{id: "first"}
	r.fs = newFilesystem(cluster, Config{Name: "tenant", MetadataPool: ceph.PoolConfig{Name: "metadata"}, DataPool: ceph.PoolConfig{Name: "data"}, ActiveMDS: 1, StandbyMDS: standby}, nil)
	r.fs.Container = first
	r.fs.base().ReplaceNative(&fsbase.NativeIdentity{ID: 7, MetadataPool: 1, DefaultPool: 2})
	r.fs.mds.roster = mdsRoster{nextIndex: 1, daemons: []*MDS{{Container: first, ID: "tenant-0", FilesystemName: "tenant"}}}
	filesystems(cluster).byName = map[string]*Filesystem{"tenant": r.fs}
	setServices(cluster, map[string]testcontainers.Container{"mds.tenant-0": first})
	r.publishMap()
	return r
}

func (r *addMDSFixture) publishMap() {
	var standbys []string
	for i, name := range r.standbys {
		standbys = append(standbys, fmt.Sprintf(`{"name":%q,"gid":%d,"rank":-1,"state":"up:standby","join_fscid":7}`, name, 30+i))
	}
	r.control.Output["fs dump --format json"] = `{"standbys":[` + strings.Join(standbys, ",") + `],"filesystems":[{"id":7,"mdsmap":{"fs_name":"tenant","max_mds":1,"metadata_pool":1,"data_pools":[2],"info":{"gid_20":{"name":"tenant-0","gid":20,"rank":0,"state":"up:active","join_fscid":7}}}}]}`
}

func (r *addMDSFixture) start(_ context.Context, name, image string, _ ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
	r.images = append(r.images, image)
	if r.noHandle {
		return nil, r.startErr
	}
	if r.startErr == nil {
		r.standbys = append(r.standbys, strings.TrimPrefix(name, "mds."))
		r.publishMap()
	}
	return &mdsScaleFixtureContainer{id: name}, r.startErr
}

func (r *addMDSFixture) called(call string) bool {
	return slices.ContainsFunc(r.control.Calls, func(args []string) bool { return strings.Join(args, " ") == call })
}

// The override reaches one container; the next MDS starts from the cluster's
// image again and no recorded image changes.
func TestAddMDSStartsOneStandbyFromTheSelectedImage(t *testing.T) {
	r := newAddMDSFixture(t, 0)
	first, err := r.fs.fleet().addMDS(t.Context(), MDSOptions{}.WithImage(otherMDSImage), r.start)
	if err != nil || first == nil || first.Image() != otherMDSImage || first.DaemonName != "tenant-1" || r.fs.config.StandbyMDS != 1 || !r.called("fs set tenant standby_count_wanted 1") {
		t.Fatalf("first standby %+v, %v, config %+v", first, err, r.fs.config)
	}
	second, err := r.fs.fleet().addMDS(t.Context(), MDSOptions{}, r.start)
	if err != nil || second.Image() != testMDSImage || first.Image() != otherMDSImage || r.fs.config.StandbyMDS != 2 || r.fs.config.ActiveMDS != 1 {
		t.Fatalf("second standby %+v, %v, config %+v", second, err, r.fs.config)
	}
	if !slices.Equal(r.images, []string{otherMDSImage, testMDSImage}) || r.fs.fleet().clusterImage() != testMDSImage {
		t.Fatalf("started images %q", r.images)
	}
}

// After RemoveStopped the requested standby is missing. AddMDS starts exactly
// one daemon and does not raise the count.
func TestAddMDSFillsAMissingStandby(t *testing.T) {
	r := newAddMDSFixture(t, 1)
	if _, err := r.fs.fleet().addMDS(t.Context(), MDSOptions{}, r.start); err != nil || len(r.images) != 1 || r.fs.config.StandbyMDS != 1 {
		t.Fatalf("starts %q, config %+v, %v", r.images, r.fs.config, err)
	}
}

func TestAddMDSRefusesBeforeAnyStart(t *testing.T) {
	for _, fault := range []string{"empty image", "malformed image", "nil filesystem", "unregistered", "stopped member", "unfinished scale", "canceled"} {
		t.Run(fault, func(t *testing.T) {
			r := newAddMDSFixture(t, 0)
			fs, ctx, options := r.fs, t.Context(), MDSOptions{}
			switch fault {
			case "empty image":
				options = options.WithImage("")
			case "malformed image":
				options = options.WithImage("a b")
			case "nil filesystem":
				fs = nil
			case "unregistered":
				delete(filesystems(fs.base().Cluster()).byName, "tenant")
			case "stopped member":
				r.fs.Container.(*mdsScaleFixtureContainer).stopped = true
			case "unfinished scale":
				r.fs.config.ActiveMDS = 2
			case "canceled":
				canceled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = canceled
			}
			daemon, err := fs.AddMDS(ctx, options)
			if daemon != nil || err == nil || (fault != "canceled" && fault != "nil filesystem" && !errors.Is(err, ceph.ErrInvalidRequest)) {
				t.Fatalf("AddMDS = %+v, %v", daemon, err)
			}
			if strings.HasSuffix(fault, "image") && len(r.control.Calls) != 0 {
				t.Fatalf("an invalid image reached the cluster: %q", r.control.Calls)
			}
			for _, call := range r.control.Calls {
				if slices.Contains(call, "get-or-create") || slices.Contains(call, "set") {
					t.Fatalf("a refusal changed the cluster: %q", call)
				}
			}
			if r.fs.mds.roster.nextIndex != 1 || r.fs.config.StandbyMDS != 0 {
				t.Fatal("a refusal reserved a name or changed the counts")
			}
		})
	}
}

// A start without a container leaves the counts, so the filesystem stays
// ready. A partial container stays owned and counted for cleanup.
func TestAddMDSStartFailure(t *testing.T) {
	cause := errors.New("start failed")
	for _, noHandle := range []bool{true, false} {
		r := newAddMDSFixture(t, 0)
		r.startErr, r.noHandle = cause, noHandle
		daemon, err := r.fs.fleet().addMDS(t.Context(), MDSOptions{}.WithImage(otherMDSImage), r.start)
		owned := 1 + btoi(!noHandle)
		if !errors.Is(err, cause) || (daemon == nil) != noHandle || len(r.fs.MDSs()) != owned || r.fs.config.StandbyMDS != owned-1 {
			t.Fatalf("no handle %t: %+v, %v, config %+v", noHandle, daemon, err, r.fs.config)
		}
		if daemon != nil && daemon.Image() != otherMDSImage {
			t.Fatalf("partial MDS reports image %q", daemon.Image())
		}
	}
}

func TestMDSReplacementImage(t *testing.T) {
	r := newReplacementMDSFixture(t)
	if _, err := r.old.StartReplacement(t.Context(), MDSOptions{}.WithImage("")); !errors.Is(err, ceph.ErrInvalidRequest) || len(r.n.calls) != 0 {
		t.Fatalf("empty image: %v, calls %q", err, r.n.calls)
	}
	r.assertNoAttempt(t)
	r.options, r.wantImage = MDSOptions{}.WithImage(otherMDSImage), otherMDSImage
	replacement, err := r.add(t.Context())
	if err != nil || replacement.Image() != otherMDSImage || r.old.Image() != testMDSImage {
		t.Fatalf("replacement %+v, %v", replacement, err)
	}
	for _, options := range []MDSOptions{r.options, {}} {
		if again, err := r.fs.fleet().addMDSReplacement(t.Context(), r.old, options, r.start); err != nil || again != replacement {
			t.Fatalf("retry with %+v = %+v, %v", options, again, err)
		}
	}
	again, err := r.fs.fleet().addMDSReplacement(t.Context(), r.old, MDSOptions{}.WithImage(testMDSImage), r.start)
	if again != replacement || !errors.Is(err, ceph.ErrInvalidRequest) || r.starts != 1 || replacement.Image() != otherMDSImage {
		t.Fatalf("retry with another image = %+v, %v, %d starts", again, err, r.starts)
	}
}

// Without an option the replacement keeps the image of the MDS it replaces,
// not the cluster's.
func TestMDSReplacementKeepsTheStoppedImage(t *testing.T) {
	r := newReplacementMDSFixture(t)
	r.old.identity.image, r.wantImage = otherMDSImage, otherMDSImage
	if replacement, err := r.add(t.Context()); err != nil || replacement.Image() != otherMDSImage {
		t.Fatalf("replacement %+v, %v", replacement, err)
	}
}

// versionExec answers an admin socket command with a fixed reply.
type versionExec struct {
	testcontainers.Container
	reply string
}

func (v *versionExec) Exec(context.Context, []string, ...tcexec.ProcessOption) (int, io.Reader, error) {
	return 0, bytes.NewReader(clustertest.QuorumEnvelope([]byte(v.reply), nil, 0, false, false)), nil
}

func TestMDSVersionAndImageHandles(t *testing.T) {
	_, _, handle, old, other := stoppedMDSFixture(t)
	exec := &versionExec{reply: `{"version":"21.2.2","release":"umbrella","release_type":"stable"}`}
	old.Container = exec
	if _, err := handle.Version(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("stopped MDS: %v", err)
	}
	old.state = other.state
	if got, err := handle.Version(t.Context()); err != nil || got != "21.2.2" {
		t.Fatalf("Version = %q, %v", got, err)
	}
	exec.reply = `{}`
	if got, err := handle.Version(t.Context()); err == nil || got != "" || !strings.Contains(err.Error(), "mds.target-0") {
		t.Fatalf("reply without a version = %q, %v", got, err)
	}
	if _, err := (*MDS)(nil).Version(t.Context()); err == nil || (*MDS)(nil).Image() != "" || (&MDS{}).Image() != "" {
		t.Fatal("a handle without a daemon reported a version or an image")
	}
}

// customizedStart applies every customizer to a request, as testcontainers.Run
// does, and records the requests.
func customizedStart(requests *[]testcontainers.GenericContainerRequest, start startFunc) startFunc {
	return func(ctx context.Context, name, image string, opts ...testcontainers.ContainerCustomizer) (testcontainers.Container, error) {
		req := testcontainers.GenericContainerRequest{ContainerRequest: testcontainers.ContainerRequest{Image: image}}
		for _, opt := range opts {
			if err := opt.Customize(&req); err != nil {
				return nil, err
			}
		}
		*requests = append(*requests, req)
		return start(ctx, name, image, opts...)
	}
}

// The filesystem's customizers apply to every MDS and may select an image. A
// per-daemon choice wins over them, the rest of them still applies, and Image
// reports what the container runs in each case.
func TestMDSImageWinsOverStoredCustomizers(t *testing.T) {
	const stored = "example.invalid/ceph:original"
	opts := []testcontainers.ContainerCustomizer{testcontainers.WithImage(stored), testcontainers.WithLabels(map[string]string{"suite": "mds"})}
	check := func(t *testing.T, daemon *MDS, req testcontainers.GenericContainerRequest, want string) {
		t.Helper()
		if req.Image != want || daemon.Image() != want || req.Labels["suite"] != "mds" {
			t.Fatalf("request image %q, Image %q, labels %v, want %q", req.Image, daemon.Image(), req.Labels, want)
		}
	}
	t.Run("add", func(t *testing.T) {
		r := newAddMDSFixture(t, 0)
		r.fs.mds.roster.opts = opts
		var requests []testcontainers.GenericContainerRequest
		start := customizedStart(&requests, r.start)
		for i, test := range []struct {
			options MDSOptions
			want    string
		}{{MDSOptions{}, stored}, {MDSOptions{}.WithImage(otherMDSImage), otherMDSImage}} {
			daemon, err := r.fs.fleet().addMDS(t.Context(), test.options, start)
			if err != nil {
				t.Fatal(err)
			}
			check(t, daemon, requests[i], test.want)
		}
	})
	for name, test := range map[string]struct {
		options         MDSOptions
		inherited, want string
	}{
		"replacement/override":           {MDSOptions{}.WithImage(otherMDSImage), stored, otherMDSImage},
		"replacement/inherited":          {MDSOptions{}, stored, stored},
		"replacement/inherited override": {MDSOptions{}, otherMDSImage, otherMDSImage},
	} {
		t.Run(name, func(t *testing.T) {
			r := newReplacementMDSFixture(t)
			r.fs.mds.roster.opts, r.old.identity.image, r.wantImage = opts, test.inherited, test.want
			var requests []testcontainers.GenericContainerRequest
			daemon, err := r.fs.fleet().addMDSReplacement(t.Context(), r.old, test.options, customizedStart(&requests, r.start))
			if err != nil {
				t.Fatal(err)
			}
			check(t, daemon, requests[0], test.want)
		})
	}
	t.Run("built image", func(t *testing.T) {
		image := ""
		req := testcontainers.GenericContainerRequest{ContainerRequest: testcontainers.ContainerRequest{FromDockerfile: testcontainers.FromDockerfile{Context: "."}}}
		if err := (MDSOptions{}).settleImage(&image)(&req); err != nil || image != "" || req.Context != "." {
			t.Fatalf("a build without an override changed: %q, %+v, %v", image, req.FromDockerfile, err)
		}
		if err := (MDSOptions{}).WithImage(otherMDSImage).settleImage(&image)(&req); err != nil || image != otherMDSImage || req.Image != otherMDSImage || req.Context != "" {
			t.Fatalf("the override did not replace the build: %q, %+v, %v", image, req, err)
		}
	})
}
