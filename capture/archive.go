package capture

import (
	"context"
	"errors"
	"io"
	"os"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
)

// CaptureFile opens the settled session's original, caller-owned output for
// read-only archive copying. The size and SHA256 identify all retrieved bytes,
// not merely the structural validator's prefix. It does not stop the session
// or transfer ownership of its file. Close the returned reader.
//
// finalize.Finalization.CaptureWithFile is the explicit consent to archive
// these raw, unsanitized packets; ordinary Finalization.Capture never opens
// this source.
// The archive copies only for a failure: it verifies EOF, the exact size and
// the full SHA256 before it publishes the copy as
// capture-<registration>-<name>.pcap, refuses a symlink or other non-regular
// source, and fails verification when the file changed after retrieval.
// Keep the file and its directory until the finalization returns: a
// t.TempDir registered after finalize.TerminateOnCleanup is removed first, so create
// it before registering the finalization or use t.ArtifactDir.
//
// Deprecated: As of v1.3.0, use OpenCaptureFile. The legacy finalize.CaptureFileSource
// interface requires this method. Session will stop satisfying it when the
// method is removed.
//
//purpose:evidence
func (s *Session) CaptureFile(ctx context.Context) (io.ReadCloser, int64, string, error) {
	f, err := s.OpenCaptureFile(ctx)
	return f.Reader, f.Size, f.SHA256, err
}

// ArchiveFile identifies the full settled capture. Close Reader after copying.
type ArchiveFile struct {
	Reader io.ReadCloser
	Size   int64
	SHA256 string
}

// OpenCaptureFile opens the original settled output for read-only copying.
// Check the copied byte count and digest against Size and SHA256, then close
// Reader. Raw packets are sensitive and require explicit archive consent.
//
//purpose:evidence
func (s *Session) OpenCaptureFile(ctx context.Context) (ArchiveFile, error) {
	if err := ctx.Err(); err != nil {
		return ArchiveFile{}, err
	}
	if s == nil {
		return ArchiveFile{}, nshelper.InvalidRequest("capture file unavailable")
	}
	if !s.mu.TryLock() {
		return ArchiveFile{}, nshelper.InvalidRequest("capture source is busy")
	}
	defer s.mu.Unlock()
	if !s.finished || !s.report.Retrieved || s.report.RetrievedSHA256 == "" {
		return ArchiveFile{}, nshelper.InvalidRequest("capture file has no settled retrieval identity")
	}
	// Lstat plus SameFile refuses symlinks and replacements between inspection
	// and open. The archive independently checks size and digest on this handle.
	before, err := os.Lstat(s.request.Output)
	if err != nil || !before.Mode().IsRegular() || !os.SameFile(before, s.outputInfo) {
		return ArchiveFile{}, errors.New("capture source is not an accessible regular file")
	}
	file, err := os.Open(s.request.Output)
	if err != nil {
		return ArchiveFile{}, errors.New("capture source cannot be opened")
	}
	after, err := file.Stat()
	if err != nil || !after.Mode().IsRegular() || !os.SameFile(before, after) || after.Size() != s.report.RetrievedBytes {
		_ = file.Close()
		return ArchiveFile{}, errors.New("capture source identity changed")
	}
	return ArchiveFile{Reader: file, Size: s.report.RetrievedBytes, SHA256: s.report.RetrievedSHA256}, nil
}
