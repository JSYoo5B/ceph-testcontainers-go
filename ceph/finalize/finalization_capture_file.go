package finalize

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidence"
)

// CaptureFileSource is a settled capture with a read-only local file. CaptureFile
// returns a reader, the complete retrieved byte count and its SHA256. The
// descriptor must remain the settlement's frozen identity even if the file is
// later edited. It must not start or settle a capture, change or delete the
// caller's file, or expose a host path in errors. Opening and reading must honor
// ctx; Finalization waits for operations to return rather than abandoning them.
type CaptureFileSource interface {
	CaptureSettler
	CaptureFile(ctx context.Context) (io.ReadCloser, int64, string, error)
}

const (
	captureArchiveBytes = 64 << 20
	captureArchiveFiles = 16
)

// CaptureWithFile registers a capture with explicit consent to copy its raw,
// unsanitized packet payloads and endpoint identifiers into the failure archive.
// Use Capture for metadata alone. Registration requires a positive maxBytes of
// at most 64 MiB. All registered captures settle. When archiving, only the first
// 16 file registrations are eligible, in order, and published copies share a
// 64 MiB budget. Registration reserves no space. There is no
// implicit truncation. Settlement, copying, archive retention and later upload
// are separate outcomes. A passing run settles without opening the source.
// Local filesystem calls may finish after a deadline (for example on a stalled
// filesystem); no background copying is abandoned underneath cleanup.
//
// Each copy shares ArchiveTimeout, checks it between reads, verifies the complete retrieved size/SHA256
// and publishes atomically. Invalid/partial pcap structure does not prevent
// preserving its exact retrieved bytes. The caller retains its original file
// and must keep it and its directory available until finalization returns. If
// cleanup produces the first failure, copying runs after cleanup and reports
// an unavailable source rather than recovering bytes that were removed.
//
//purpose:evidence
func (f *Finalization) CaptureWithFile(name string, session CaptureFileSource, maxBytes int64) {
	if f == nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if evidence.IsNil(session) || f.started || maxBytes <= 0 || maxBytes > captureArchiveBytes {
		f.t.Errorf("ceph finalization: CaptureWithFile %q has an invalid source, limit or registration phase", name)
		return
	}
	f.captures = append(f.captures, finalizationCapture{name: name, session: session, fileLimit: maxBytes})
}

func captureFileSource(c finalizationCapture) CaptureFileSource {
	if c.fileLimit == 0 {
		return nil
	}
	source, _ := c.session.(CaptureFileSource)
	return source
}

// finalizationCaptureFile separates raw-copy identity/outcome from structural
// validation, metadata settlement and archive retention.
type finalizationCaptureFile struct {
	Registration   int    `json:"registration"`
	Name           string `json:"name"`
	Limit          int64  `json:"limit"`
	ExpectedBytes  int64  `json:"expected_bytes"`
	ExpectedSHA256 string `json:"expected_sha256,omitempty"`
	Bytes          int64  `json:"bytes"`
	SHA256         string `json:"sha256,omitempty"`
	Copied         bool   `json:"copied"`
	Error          string `json:"error,omitempty"`
}

// archiveCaptureFiles copies the file captures of reports, in order, until
// the copies used up budget bytes.
func (f *Finalization) archiveCaptureFiles(ctx context.Context, directory string, reports []finalizationCaptureReport, budget int64, m *finalizationManifest) {
	var used int64
	count := 0
	for _, report := range reports {
		if report.source == nil {
			continue
		}
		outcome := finalizationCaptureFile{Registration: report.sequence, Name: fmt.Sprintf("capture-%d-%s.pcap", report.sequence, artifactName(report.name)), Limit: report.fileLimit}
		count++
		switch {
		case count > captureArchiveFiles:
			outcome.Error = "capture file count limit exceeded"
		case used >= budget:
			outcome.Error = "capture archive byte limit exhausted"
		default:
			outcome = copyCaptureFile(ctx, directory, report.source, outcome, budget-used)
			used += outcome.Bytes
		}
		m.CaptureFiles = append(m.CaptureFiles, outcome)
		m.Files = append(m.Files, finalizationFile{Name: outcome.Name, Bytes: int(outcome.Bytes), Error: outcome.Error})
	}
}

// copyCaptureFile copies one source into directory under out's name and
// returns out with the identity and the outcome of the copy. remaining is what
// the earlier copies left of the archive's byte budget.
func copyCaptureFile(ctx context.Context, directory string, source CaptureFileSource, out finalizationCaptureFile, remaining int64) (result finalizationCaptureFile) {
	result = out
	// Providers are application code. A panic must not skip the remaining
	// captures or finalization cleanup; arbitrary provider errors are not kept.
	defer func() {
		if recover() != nil {
			result.Error = "capture source panicked"
		}
	}()
	if err := result.copyFrom(ctx, directory, source, remaining); err != nil {
		result.Error = err.Error()
	}
	return result
}

var errCaptureArchiveExpired = errors.New("capture archive deadline expired")

// copyFrom copies through a temporary file in directory, which it removes
// unless the verified copy was published. It closes the source once.
func (c *finalizationCaptureFile) copyFrom(ctx context.Context, directory string, source CaptureFileSource, remaining int64) error {
	if ctx.Err() != nil {
		return errCaptureArchiveExpired
	}
	reader, err := c.open(ctx, source, remaining)
	if err != nil {
		return err
	}
	closeReader := sync.OnceValue(reader.Close)
	defer func() { _ = closeReader() }()
	temp, err := os.CreateTemp(directory, ".capture-*")
	if err != nil {
		return errors.New("capture destination unavailable")
	}
	defer func() { _ = temp.Close(); _ = os.Remove(temp.Name()) }()
	if err := c.copyVerified(ctx, temp, reader); err != nil {
		return err
	}
	if closeReader() != nil {
		return errors.New("capture source close failed")
	}
	return c.publish(temp, directory)
}

// open opens the source and records its identity. It refuses, and closes, a
// source with an invalid identity or one that exceeds the limits.
func (c *finalizationCaptureFile) open(ctx context.Context, source CaptureFileSource, remaining int64) (_ io.ReadCloser, err error) {
	reader, size, digest, openErr := source.CaptureFile(ctx)
	defer func() {
		if err != nil && reader != nil {
			_ = reader.Close()
		}
	}()
	if openErr != nil {
		return nil, errors.New("capture source unavailable")
	}
	if reader == nil {
		return nil, errors.New("capture source has no reader")
	}
	decoded, hashErr := hex.DecodeString(digest)
	if size < 0 || hashErr != nil || len(decoded) != sha256.Size {
		return nil, errors.New("capture source identity invalid")
	}
	c.ExpectedBytes, c.ExpectedSHA256 = size, hex.EncodeToString(decoded)
	if size > c.Limit || size > remaining {
		return nil, errors.New("capture file byte limit exceeded")
	}
	return reader, nil
}

// copyVerified copies reader to temp, checking ctx between reads, and
// requires the recorded size and digest.
func (c *finalizationCaptureFile) copyVerified(ctx context.Context, temp io.Writer, reader io.Reader) error {
	hash := sha256.New()
	destination := io.MultiWriter(temp, hash)
	// One byte more than expected shows a source that has grown.
	limited := io.LimitReader(reader, c.ExpectedBytes+1)
	buffer := make([]byte, 32<<10)
	var written int64
	for {
		if ctx.Err() != nil {
			return errCaptureArchiveExpired
		}
		n, readErr := limited.Read(buffer)
		if written+int64(n) > c.ExpectedBytes {
			return errors.New("capture source size changed")
		}
		if n > 0 {
			if _, err := destination.Write(buffer[:n]); err != nil {
				return errors.New("capture destination write failed")
			}
			written += int64(n)
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return errors.New("capture source read failed")
		}
		if n == 0 {
			return errors.New("capture source made no progress")
		}
	}
	if written != c.ExpectedBytes || hex.EncodeToString(hash.Sum(nil)) != c.ExpectedSHA256 {
		return errors.New("capture source size or digest changed")
	}
	if ctx.Err() != nil {
		return errCaptureArchiveExpired
	}
	return nil
}

// publish closes the verified copy and gives it its final name. Names are
// unique registration identities inside a new execution archive.
func (c *finalizationCaptureFile) publish(temp *os.File, directory string) error {
	if temp.Close() != nil {
		return errors.New("capture destination close failed")
	}
	if os.Rename(temp.Name(), filepath.Join(directory, c.Name)) != nil {
		return errors.New("capture destination publish failed")
	}
	c.Bytes, c.SHA256, c.Copied = c.ExpectedBytes, c.ExpectedSHA256, true
	return nil
}
