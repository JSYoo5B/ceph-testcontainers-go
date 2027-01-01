package rbd

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"math/rand/v2"
	"os"
	"runtime"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/containerd/errdefs"
	mobycl "github.com/moby/moby/client"
)

// archiveReceiver unpacks the one file of a container copy and keeps its
// checksum, or fails the copy after the header.
type archiveReceiver struct {
	fail    func() error
	name    string
	size    int64
	content []byte
}

func (r *archiveReceiver) CopyToContainer(_ context.Context, _ string, options mobycl.CopyToContainerOptions) (mobycl.CopyToContainerResult, error) {
	archive := tar.NewReader(options.Content)
	header, err := archive.Next()
	if err != nil {
		return mobycl.CopyToContainerResult{}, err
	}
	if r.fail != nil {
		return mobycl.CopyToContainerResult{}, r.fail()
	}
	sum := sha256.New()
	r.name = header.Name
	r.size, err = io.Copy(sum, archive)
	r.content = sum.Sum(nil)
	return mobycl.CopyToContainerResult{}, err
}

func (*archiveReceiver) Close() error { return nil }

func (r *archiveReceiver) open(context.Context) (archiveDocker, error) { return r, nil }

func (backupClient) GetContainerID() string { return "backup-client" }

func TestRestoreMemoryDoesNotGrowWithTheArchive(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	restore := func(size int64) uint64 {
		t.Helper()
		sum := sha256.New()
		// Random data does not compress, so a buffered copy needs its full size.
		archive := io.TeeReader(io.LimitReader(rand.NewChaCha8([32]byte{}), size), sum)
		docker := &archiveReceiver{}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		err := restoreRBDArchive(t.Context(), backupClient{}, "rbd/restore", archive, false, docker.open)
		runtime.ReadMemStats(&after)
		if err != nil || docker.size != size || !bytes.Equal(docker.content, sum.Sum(nil)) {
			t.Fatalf("restored %d of %d bytes to %s: %v", docker.size, size, docker.name, err)
		}
		return after.TotalAlloc - before.TotalAlloc
	}
	const large = 64 << 20
	small := restore(1 << 20)
	if got := restore(large); got > small+large/8 {
		t.Fatalf("a restore of %d bytes allocated %d bytes, one of 1 MiB %d", large, got, small)
	}
}

// failingExport exports the archive and then fails to copy it out.
type failingExport struct {
	backupClient
	fail func() error
}

func (c *failingExport) CopyFileFromContainer(context.Context, string) (io.ReadCloser, error) {
	return nil, c.fail()
}

func TestBackupTransferErrorsAreClassified(t *testing.T) {
	restore := func(ctx context.Context, open func(context.Context) (archiveDocker, error)) error {
		return restoreRBDArchive(ctx, backupClient{}, "rbd/restore", bytes.NewReader(make([]byte, 1<<20)), false, open)
	}
	openFails := func(ctx context.Context, fail func() error) error {
		return restore(ctx, func(context.Context) (archiveDocker, error) { return nil, fail() })
	}
	copyFails := func(ctx context.Context, fail func() error) error {
		return restore(ctx, (&archiveReceiver{fail: fail}).open)
	}
	exportFails := func(ctx context.Context, fail func() error) error {
		return ExportBackup(ctx, &failingExport{fail: fail}, "rbd/disk", io.Discard)
	}
	engine := errors.New("engine is gone")
	for _, tc := range []struct {
		name       string
		call       func(context.Context, func() error) error
		err        error
		cancel     bool
		categories []error
	}{
		{"restore client", openFails, engine, false, []error{ceph.ErrEnvironmentUnavailable}},
		{"restore copy", copyFails, engine, false, []error{ceph.ErrEnvironmentUnavailable}},
		{"restore into a missing container", copyFails, errdefs.ErrNotFound, false, nil},
		{"export copy", exportFails, engine, false, []error{ceph.ErrEnvironmentUnavailable}},
		{"export from a missing container", exportFails, errdefs.ErrNotFound, false, []error{ceph.ErrInvalidRequest}},
		{"restore client canceled", openFails, engine, true, []error{context.Canceled}},
		{"restore copy canceled", copyFails, engine, true, []error{context.Canceled}},
		{"export copy canceled", exportFails, engine, true, []error{context.Canceled}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			directory := t.TempDir()
			t.Setenv("TMPDIR", directory)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			err := tc.call(ctx, func() error {
				if tc.cancel {
					cancel()
				}
				return tc.err
			})
			if !errors.Is(err, tc.err) {
				t.Fatalf("the cause is lost: %v", err)
			}
			for _, category := range []error{ceph.ErrEnvironmentUnavailable, ceph.ErrInvalidRequest, context.Canceled} {
				if errors.Is(err, category) != slices.Contains(tc.categories, category) {
					t.Errorf("errors.Is(%v, %v) is wrong", err, category)
				}
			}
			if left, err := os.ReadDir(directory); err != nil || len(left) != 0 {
				t.Errorf("the spool is left: %v %v", left, err)
			}
		})
	}
}
