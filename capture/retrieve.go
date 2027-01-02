package capture

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strconv"

	"github.com/JSYoo5B/ceph-testcontainers-go/capture/internal/pcapfile"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/containerd/errdefs"
)

func (s *Session) closeOutput() error {
	err := s.output.Close()
	s.output = nil
	return err
}

// checkOutputIdentity compares the caller's path with the file reserved at Start.
// All writes use the held descriptor even if the path moves after this check.
func (s *Session) checkOutputIdentity() error {
	info, err := os.Lstat(s.request.Output)
	if err != nil {
		return err
	}
	if s.outputInfo == nil {
		s.outputInfo, err = s.output.Stat()
		if err != nil {
			return fmt.Errorf("stat the reserved capture output: %w", err)
		}
	}
	if !os.SameFile(info, s.outputInfo) {
		return nshelper.InvalidRequest("capture output path no longer names the reserved file")
	}
	return nil
}

// classifyRetrieval classifies a failure to open the helper's file. A missing
// or non-regular capture is an observed artifact failure; transport failures
// and cancellation retain their own category.
func classifyRetrieval(ctx context.Context, err error) error {
	if observed(ctx, err) && (errdefs.IsNotFound(err) || errors.Is(err, errCaptureNotRegular)) {
		return fmt.Errorf("%w: retrieve the capture file: %w", ErrFailed, err)
	}
	return fmt.Errorf("retrieve the capture file: %w", classifyDocker(ctx, err))
}

// copyBounded copies at most limit bytes of src to dst. When it copied limit
// bytes it reads one byte more and returns it as beyond, without writing it:
// a nonempty beyond only shows that src is longer than limit. The end of src
// is not an error; any other read or write error is returned.
func copyBounded(dst io.Writer, src io.Reader, limit int64) (written int64, beyond []byte, err error) {
	written, err = io.Copy(dst, io.LimitReader(src, limit))
	if err != nil || written != limit {
		return written, nil, err
	}
	var extra bytes.Buffer
	_, err = io.Copy(&extra, io.LimitReader(src, 1))
	return written, extra.Bytes(), err
}

// retrieve delivers the helper's file into Output and checks it.
func (s *Session) retrieve(ctx context.Context) (err error) {
	defer func() {
		if closeErr := s.closeOutput(); closeErr != nil {
			s.report.Retrieved, s.report.RetrievedSHA256 = false, ""
			err = errors.Join(err, closeErr)
		}
	}()
	content, err := s.backend.copy(ctx, s.helper, capturePath)
	if err != nil {
		return classifyRetrieval(ctx, err)
	}
	if err := s.checkOutputIdentity(); err != nil {
		return errors.Join(err, content.Close())
	}
	if err := s.output.Truncate(0); err != nil {
		return errors.Join(err, content.Close())
	}
	digest := sha256.New()
	written, beyond, copyErr := copyBounded(io.MultiWriter(s.output, digest), content, s.report.MaxBytes)
	s.report.RetrievedBytes = written
	if err := errors.Join(copyErr, content.Close(), s.checkOutputIdentity()); err != nil {
		return fmt.Errorf("retrieve the capture file: %w", err)
	}
	s.report.Retrieved = true
	s.report.RetrievedSHA256 = fmt.Sprintf("%x", digest.Sum(nil))
	// Validate the same descriptor used for delivery, including the first byte
	// beyond the configured limit when the helper exceeded it.
	delivered := io.NewSectionReader(s.output, 0, written)
	checked, err := pcapfile.Validate(io.MultiReader(delivered, bytes.NewReader(beyond)),
		pcapfile.Limits{MaxFileBytes: s.report.MaxBytes, MaxRecordBytes: uint32(s.request.SnapLen)})
	if err != nil {
		return fmt.Errorf("check the capture file: %w", err)
	}
	s.report.File = fileReport(checked)
	if s.report.File.Status != FileValid {
		return fmt.Errorf("%w: the capture file is %s: %s", ErrFailed, s.report.File.Status, s.report.File.Reason)
	}
	return nil
}

func fileReport(r pcapfile.Report) FileReport {
	status := FileStatus(r.Status)
	if r.Status == pcapfile.RecordLimitExceeded {
		// The record bound is the requested SnapLen. A longer record breaks
		// the request's structure even when the file declares no snaplen or a
		// larger one; it says nothing about the file's size.
		status = FileMalformed
	}
	return FileReport{
		Status: status, Reason: r.Reason, ByteOrder: r.ByteOrder, TimestampUnit: r.TimestampUnit,
		VersionMajor: r.VersionMajor, VersionMinor: r.VersionMinor, SnapLen: r.SnapLen, LinkType: r.LinkType,
		Packets: r.Packets, TruncatedPackets: r.TruncatedPackets, BytesRead: r.BytesRead, SHA256: r.SHA256, Complete: r.Complete,
	}
}

var statistic = regexp.MustCompile(`(?m)^([0-9]+) packets? (captured|received by filter|dropped by kernel|dropped by interface)\s*$`)

// parseStatistics reads tcpdump's counters; a counter it did not print
// stays nil.
func parseStatistics(stderr []byte) Statistics {
	var stats Statistics
	for _, match := range statistic.FindAllStringSubmatch(string(stderr), -1) {
		value, err := strconv.ParseUint(match[1], 10, 64)
		if err != nil {
			continue
		}
		switch match[2] {
		case "captured":
			stats.Captured = &value
		case "received by filter":
			stats.ReceivedByFilter = &value
		case "dropped by kernel":
			stats.DroppedByKernel = &value
		case "dropped by interface":
			stats.DroppedByInterface = &value
		}
	}
	return stats
}
