package rbd

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/faulthook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/multicluster"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/internal/resourcename"

	"github.com/google/uuid"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// ExportBackup writes a CLI-generated format-2 archive to destination. The
// archive includes image metadata and snapshots. No mirror daemon is required.
// The caller owns the writer and decides where to retain the backup.
//
// client is any container that has the rbd CLI and credentials for its own
// cluster, such as ceph.Container.ClientContainer or a container attached
// with WithClient, and image is an image spec such as volumes/disk or
// volumes/tenant-a/disk; it must not be empty, start with - or contain NUL,
// CR or LF. The archive is written to a temporary file under
// /tmp in the client container and removed afterwards. The backup functions
// never close the caller's reader or writer, and they check cancellation
// between reads, so a reader or writer that can block indefinitely must
// support its own cancellation. The rbd command runs under the process
// supervisor that ceph.Container.RunNativeCommand uses: a call whose ctx ends
// stops it before returning, and a stop that cannot be confirmed returns a
// *ceph.NativeCommandUnstoppedError, whose Stop retries it.
//
// The export loads no encryption: an encrypted image is archived as its raw
// LUKS header and ciphertext, and the restored image opens only with that
// image's own secret. Flatten a clone formatted with its own secret, with
// its whole chain loaded, before exporting it: the export reads the parent's
// ciphertext raw, and the child secret cannot decrypt that.
//
//purpose:observation,native
func ExportBackup(ctx context.Context, client testcontainers.Container, image string, destination io.Writer) error {
	return exportRBDArchive(ctx, client, image, "", destination)
}

// ExportIncremental writes the CLI diff from fromSnapshot to image (which
// can include @snapshot). Restore requires the matching baseline snapshot.
// fromSnapshot is a bare snapshot name. With image@snapshot the diff ends at
// that snapshot, and restoring it creates that snapshot on the target. The
// client and stream rules are those of ExportBackup.
//
//purpose:observation,native
func ExportIncremental(ctx context.Context, client testcontainers.Container, image, fromSnapshot string, destination io.Writer) error {
	if fromSnapshot == "" || strings.ContainsAny(fromSnapshot, "/@\x00\r\n") || strings.HasPrefix(fromSnapshot, "-") {
		return servicehook.Invalid(errors.New("incremental backup requires a valid baseline snapshot name"))
	}
	return exportRBDArchive(ctx, client, image, fromSnapshot, destination)
}

// RestoreBackup imports a format-2 archive into a new image on the client's
// own cluster. Pool creation and archive retention belong to the caller. It
// first spools the reader into a private temporary file on the test host,
// because the copy into the container must announce its size, then streams
// that file into the container. It holds no whole archive in memory; the
// client and stream rules are those of ExportBackup.
//
// A failed or canceled restore can leave an image under the destination name.
// Once rbd import has started, a call that ctx ends kills it, and a killed
// import cannot remove what it created: the image can be missing, hold part of
// the data and snapshots, or be complete. An import that fails by itself tries
// to remove its new image. RestoreBackup never deletes the destination,
// because it cannot prove that the image is its own: when the name was already
// taken, the import fails and that image stays as it was. After an error,
// first stop a command that is reported as a *ceph.NativeCommandUnstoppedError.
// Then inspect the destination and remove it if this restore created it, or
// restore again under a new name.
//
//purpose:construction,native
func RestoreBackup(ctx context.Context, client testcontainers.Container, image string, archive io.Reader) error {
	return restoreRBDArchive(ctx, client, image, archive, false, openArchiveDocker)
}

// RestoreIncremental applies a CLI diff to an existing image. Ceph checks
// that its baseline snapshot exists; this function does not invent a
// baseline. The check is by snapshot name only: nothing proves that the
// baseline has the same content.
//
// A failed or canceled restore can leave the image partly changed. rbd
// import-diff writes into the existing image and undoes nothing when it fails
// or is killed: the size and any part of the data can already be those of the
// diff. It creates the diff's end snapshot, if the diff has one, after the
// data. That snapshot proves a complete diff only if this import created it:
// the image may already have had one of the same name, and a call that failed
// before the import started changed nothing. The baseline snapshot is not
// changed. RestoreIncremental neither rolls back nor deletes the image.
//
// After an error, first stop a command that is reported as a
// *ceph.NativeCommandUnstoppedError. Then inspect the image. The diff is
// complete if the end snapshot exists and the image had no snapshot of that
// name before the call. If that is not known, verify the content. Otherwise
// roll the image back to the baseline snapshot before applying the diff again,
// or restore the full archive under a new name, or under the same one after
// removing the image.
//
//purpose:construction,native
func RestoreIncremental(ctx context.Context, client testcontainers.Container, image string, archive io.Reader) error {
	return restoreRBDArchive(ctx, client, image, archive, true, openArchiveDocker)
}

func validateRBDArchiveClient(client testcontainers.Container, image string) error {
	if client == nil {
		return servicehook.Invalid(errors.New("RBD archive operation requires a client container"))
	}
	if !resourcename.Valid(image, resourcename.Spec) {
		return servicehook.Invalid(errors.New("RBD archive operation requires a valid image specification"))
	}
	return nil
}

func exportRBDArchive(ctx context.Context, client testcontainers.Container, image, fromSnapshot string, destination io.Writer) (result error) {
	if err := validateRBDArchiveClient(client, image); err != nil {
		return err
	}
	if destination == nil {
		return servicehook.Invalid(errors.New("RBD archive destination writer is required"))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	path := "/tmp/tc-rbd-archive-" + uuid.NewString()
	defer func() { result = errors.Join(result, removeRBDArchive(client, path)) }()
	command := []string{"rbd", "export", image, path, "--export-format", "2", "--no-progress"}
	if fromSnapshot != "" {
		command = []string{"rbd", "export-diff", "--from-snap", fromSnapshot, image, path, "--no-progress"}
	}
	if _, err := multicluster.Exec(ctx, client, command...); err != nil {
		return fmt.Errorf("export RBD archive: %w", err)
	}
	reader, err := client.CopyFileFromContainer(ctx, path)
	if err != nil {
		return fmt.Errorf("read RBD archive: %w", faulthook.ClassifyDocker(ctx, err))
	}
	_, copyErr := io.Copy(destination, contextArchiveReader{ctx: ctx, reader: reader})
	return errors.Join(copyErr, reader.Close())
}

// archiveDocker is the part of the Docker client that copies an archive into
// a container.
//
//testdouble:dependency-port
type archiveDocker interface {
	CopyToContainer(context.Context, string, mobycl.CopyToContainerOptions) (mobycl.CopyToContainerResult, error)
	Close() error
}

func openArchiveDocker(ctx context.Context) (archiveDocker, error) {
	return testcontainers.NewDockerClientWithOpts(ctx)
}

func restoreRBDArchive(ctx context.Context, client testcontainers.Container, image string, archive io.Reader, incremental bool,
	openDocker func(context.Context) (archiveDocker, error)) (result error) {
	if err := validateRBDArchiveClient(client, image); err != nil {
		return err
	}
	if archive == nil {
		return servicehook.Invalid(errors.New("RBD archive reader is required"))
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// The tar header of the container copy precedes the data and needs its
	// size, which only a complete copy of the reader fixes.
	file, err := os.CreateTemp("", "tc-rbd-restore-*")
	if err != nil {
		return fmt.Errorf("create RBD archive spool: %w", err)
	}
	defer func() {
		_ = file.Close()
		if err := os.Remove(file.Name()); err != nil && !errors.Is(err, os.ErrNotExist) {
			result = errors.Join(result, fmt.Errorf("remove RBD archive spool: %w", err))
		}
	}()
	size, err := io.Copy(file, contextArchiveReader{ctx: ctx, reader: archive})
	if err == nil {
		_, err = file.Seek(0, io.SeekStart)
	}
	if err != nil {
		return fmt.Errorf("spool RBD archive: %w", err)
	}
	path := "/tmp/tc-rbd-archive-" + uuid.NewString()
	defer func() { result = errors.Join(result, removeRBDArchive(client, path)) }()
	if err := sendRBDArchive(ctx, openDocker, client.GetContainerID(), path, file, size); err != nil {
		return fmt.Errorf("transfer RBD restore archive: %w", servicehook.ClassifyExec(ctx, err))
	}
	command := []string{"rbd", "import", path, image, "--export-format", "2", "--no-progress"}
	if incremental {
		command = []string{"rbd", "import-diff", path, image, "--no-progress"}
	}
	if _, err := multicluster.Exec(ctx, client, command...); err != nil {
		return fmt.Errorf("restore RBD archive: %w", err)
	}
	return nil
}

// sendRBDArchive streams size bytes of content to path in the container. The
// CopyFileToContainer method of testcontainers would compress the whole file
// in memory before it sends anything.
func sendRBDArchive(ctx context.Context, openDocker func(context.Context) (archiveDocker, error), containerID, path string, content io.Reader, size int64) error {
	docker, err := openDocker(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = docker.Close() }()
	reader, writer := io.Pipe()
	written := make(chan error, 1)
	go func() {
		archive := tar.NewWriter(writer)
		err := archive.WriteHeader(&tar.Header{Name: strings.TrimPrefix(path, "/"), Mode: 0o600, Size: size})
		if err == nil {
			_, err = io.Copy(archive, content)
		}
		if err == nil {
			err = archive.Close()
		}
		_ = writer.CloseWithError(err)
		written <- err
	}()
	_, err = docker.CopyToContainer(ctx, containerID, mobycl.CopyToContainerOptions{DestinationPath: "/", Content: reader})
	// Closing the reader ends a writer whose data nobody reads any more.
	_ = reader.Close()
	writeErr := <-written
	if err == nil && !errors.Is(writeErr, io.ErrClosedPipe) {
		// Docker may confirm the copy before it reads the end of the stream.
		return writeErr
	}
	return err
}

// Cancellation is checked between reads. A caller-supplied reader or writer
// that can block indefinitely must provide its own way to cancel blocked I/O.
type contextArchiveReader struct {
	ctx    context.Context
	reader io.Reader
}

func (r contextArchiveReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.reader.Read(p)
}

func removeRBDArchive(client testcontainers.Container, path string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := multicluster.Exec(ctx, client, "rm", "-f", path); err != nil {
		return fmt.Errorf("remove RBD temporary archive: %w", err)
	}
	return nil
}
