// Package pcapfile checks the structure of a classic pcap capture file with
// bounded reads. It never interprets the packets: a structurally valid file
// is not evidence that the intended traffic was captured, that nothing was
// dropped, or that any protocol message in it is valid.
package pcapfile

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
)

// Status is the structural verdict on one file.
type Status string

const (
	// Valid means every record header and its declared data fit the file.
	// A valid file can hold zero packets.
	Valid Status = "valid"
	// Unsupported means a recognized format or variant that this package
	// does not check, such as pcapng or another classic pcap version.
	Unsupported Status = "unsupported"
	// Malformed means the input is not a classic pcap file or breaks its
	// structure, including a final record that was cut off.
	Malformed Status = "malformed"
	// LimitExceeded means the file is larger than the requested bound; the
	// part that was read is reported, the rest was not checked.
	LimitExceeded Status = "limit_exceeded"
	// RecordLimitExceeded means a record's captured length fits the file's
	// own snaplen and the record's original length but exceeds
	// Limits.MaxRecordBytes. The records before it are reported; the rest of
	// the file was not checked.
	RecordLimitExceeded Status = "record_limit_exceeded"
)

// Limits bound one check. Zero fields take the defaults.
type Limits struct {
	// MaxFileBytes bounds the bytes read from the file.
	MaxFileBytes int64
	// MaxRecordBytes bounds one record's captured length, independent of
	// the snaplen that the file declares.
	MaxRecordBytes uint32
}

// defaultLimits read up to 1 GiB, with records up to 256 KiB: libpcap's
// largest default snaplen.
var defaultLimits = Limits{MaxFileBytes: 1 << 30, MaxRecordBytes: 262144}

// CutKind names the structure that the input ended in.
type CutKind string

const (
	// CutFileHeader means that the input ended inside the file header.
	CutFileHeader CutKind = "file_header"
	// CutRecordHeader means that the input ended inside a record header.
	CutRecordHeader CutKind = "record_header"
	// CutRecordData means that the input ended inside a record's data.
	CutRecordData CutKind = "record_data"
)

// Cut locates the end of an input that stopped inside a structure.
type Cut struct {
	Kind CutKind `json:"kind"`
	// Record is the 1-based number of the cut record, or 0 for the file header.
	Record int `json:"record,omitempty"`
	// Read is how many of the structure's Size bytes the input held.
	Read int64 `json:"read"`
	Size int64 `json:"size"`
}

// Report is what one check found. Counts cover the records that were read
// completely before the verdict.
type Report struct {
	Status Status `json:"status"`
	// Reason explains any status other than Valid.
	Reason string `json:"reason,omitempty"`
	// Cut is set when the input is Malformed because it ended too early.
	Cut Cut `json:"cut,omitzero"`
	// ByteOrder is "little" or "big"; TimestampUnit is "microsecond" or
	// "nanosecond". Both are empty when the header is not classic pcap.
	ByteOrder     string `json:"byte_order,omitempty"`
	TimestampUnit string `json:"timestamp_unit,omitempty"`
	VersionMajor  uint16 `json:"version_major,omitempty"`
	VersionMinor  uint16 `json:"version_minor,omitempty"`
	SnapLen       uint32 `json:"snaplen,omitempty"`
	// LinkType is the header's link-layer field as written.
	LinkType uint32 `json:"link_type,omitempty"`
	Packets  int    `json:"packets"`
	// TruncatedPackets counts records whose captured length is smaller than
	// their original length: snaplen truncation, not a malformed file.
	TruncatedPackets int `json:"truncated_packets"`
	// BytesRead is how much of the input was read and SHA256 is of exactly
	// those bytes. Complete reports that reading reached the end of the
	// input within the bound, so that SHA256 identifies the whole file. An
	// early verdict, a read error or the bound leave it false: the digest
	// then covers only the prefix that was read.
	BytesRead int64  `json:"bytes_read"`
	SHA256    string `json:"sha256"`
	Complete  bool   `json:"complete"`
}

const (
	fileHeaderBytes   = 24
	recordHeaderBytes = 16
	magicMicro        = 0xa1b2c3d4
	magicNano         = 0xa1b23c4d
	magicPCAPNG       = 0x0a0d0d0a
)

// Validate checks a classic pcap stream. It reads at most
// limits.MaxFileBytes+1 bytes and never allocates a record's declared size.
// The error reports only a failure of r; structural findings, including
// input that ends early, are in the report.
func Validate(r io.Reader, limits Limits) (Report, error) {
	if limits.MaxFileBytes <= 0 {
		limits.MaxFileBytes = defaultLimits.MaxFileBytes
	}
	if limits.MaxRecordBytes == 0 {
		limits.MaxRecordBytes = defaultLimits.MaxRecordBytes
	}
	v := &validator{sum: sha256.New(), limit: limits.MaxFileBytes}
	// One byte past the bound shows that the file is larger; it is read
	// but neither hashed nor decoded, so SHA256 covers exactly BytesRead.
	// No input can exceed the largest bound, which needs no lookahead.
	lookahead := r
	if limits.MaxFileBytes < math.MaxInt64 {
		lookahead = io.LimitReader(r, limits.MaxFileBytes+1)
	}
	v.in.Reader = io.TeeReader(lookahead, &boundedWriter{w: v.sum, left: limits.MaxFileBytes})
	report, err := v.run(limits)
	report.BytesRead = min(v.read, limits.MaxFileBytes)
	report.SHA256 = hex.EncodeToString(v.sum.Sum(nil))
	report.Complete = err == nil && v.ended && !v.capped()
	if report.Status == "" && err == nil {
		// Only the bound stops a check without a verdict.
		report.Status = LimitExceeded
		report.Reason = fmt.Sprintf("file is larger than %d bytes", limits.MaxFileBytes)
	}
	return report, err
}

type validator struct {
	in    errorRecordingReader
	sum   hash.Hash
	read  int64
	limit int64
	// ended records that a read reached the end of the input.
	ended bool
}

// errorRecordingReader retains errors returned alongside the exact bytes
// requested by io.ReadFull or io.CopyN, which can otherwise discard them.
type errorRecordingReader struct {
	io.Reader
	err error
}

func (r *errorRecordingReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err != nil && err != io.EOF {
		r.err = err
	}
	return n, err
}

// boundedWriter passes on at most left bytes and drops the rest.
type boundedWriter struct {
	w    io.Writer
	left int64
}

func (b *boundedWriter) Write(p []byte) (int, error) {
	n := len(p)
	if int64(len(p)) > b.left {
		p = p[:b.left]
	}
	b.left -= int64(len(p))
	if _, err := b.w.Write(p); err != nil {
		return 0, err
	}
	return n, nil
}

// errShort marks input that ended inside a structure.
var errShort = errors.New("input ended")

// fill reads exactly len(buf) bytes. It returns errShort, with the count
// read, when the input ends first, and a read error as is.
func (v *validator) fill(buf []byte) (int, error) {
	n, err := io.ReadFull(&v.in, buf)
	v.read += int64(n)
	if v.in.err != nil {
		return n, v.in.err
	}
	switch {
	case err == nil:
		return n, nil
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		v.ended = true
		return n, errShort
	default:
		return n, err
	}
}

// capped reports whether the read reached past the file bound, so that an
// early end is the bound's, not the file's.
func (v *validator) capped() bool { return v.read > v.limit }

// skip consumes n bytes, through the hash, without holding them.
func (v *validator) skip(n int64) (int64, error) {
	copied, err := io.CopyN(io.Discard, &v.in, n)
	v.read += copied
	if v.in.err != nil {
		return copied, v.in.err
	}
	if errors.Is(err, io.EOF) {
		v.ended = true
		return copied, errShort
	}
	return copied, err
}

func (v *validator) run(limits Limits) (Report, error) {
	report := Report{}
	header := make([]byte, fileHeaderBytes)
	n, err := v.fill(header)
	if err != nil && !errors.Is(err, errShort) {
		return report, err
	}
	// The lookahead byte only shows that the input exceeds the bound; it is
	// never decoded.
	if v.capped() {
		return report, nil
	}
	if n >= 4 && binary.LittleEndian.Uint32(header) == magicPCAPNG {
		return verdict(report, Unsupported, "pcapng is not classic pcap"), nil
	}
	if errors.Is(err, errShort) {
		if n < 4 {
			report.Cut = Cut{Kind: CutFileHeader, Read: int64(n), Size: fileHeaderBytes}
			return verdict(report, Malformed, fmt.Sprintf("file has %d bytes, too short for a pcap magic number", n)), nil
		}
	}
	var order binary.ByteOrder
	switch {
	case binary.LittleEndian.Uint32(header) == magicMicro:
		order, report.ByteOrder, report.TimestampUnit = binary.LittleEndian, "little", "microsecond"
	case binary.BigEndian.Uint32(header) == magicMicro:
		order, report.ByteOrder, report.TimestampUnit = binary.BigEndian, "big", "microsecond"
	case binary.LittleEndian.Uint32(header) == magicNano:
		order, report.ByteOrder, report.TimestampUnit = binary.LittleEndian, "little", "nanosecond"
	case binary.BigEndian.Uint32(header) == magicNano:
		order, report.ByteOrder, report.TimestampUnit = binary.BigEndian, "big", "nanosecond"
	default:
		return verdict(report, Malformed, fmt.Sprintf("unknown magic number %#08x", binary.BigEndian.Uint32(header))), nil
	}
	if errors.Is(err, errShort) {
		report.Cut = Cut{Kind: CutFileHeader, Read: int64(n), Size: fileHeaderBytes}
		return verdict(report, Malformed, fmt.Sprintf("file header cut off after %d of %d bytes", n, fileHeaderBytes)), nil
	}
	report.VersionMajor, report.VersionMinor = order.Uint16(header[4:]), order.Uint16(header[6:])
	report.SnapLen, report.LinkType = order.Uint32(header[16:]), order.Uint32(header[20:])
	if report.VersionMajor != 2 || report.VersionMinor != 4 {
		return verdict(report, Unsupported, fmt.Sprintf("pcap version %d.%d is not 2.4", report.VersionMajor, report.VersionMinor)), nil
	}
	fraction := uint32(1_000_000)
	if report.TimestampUnit == "nanosecond" {
		fraction = 1_000_000_000
	}
	record := make([]byte, recordHeaderBytes)
	for {
		n, err := v.fill(record)
		// A reader may return bytes together with an error: the error comes
		// first, so that the bound never hides an I/O failure.
		if err != nil && !errors.Is(err, errShort) {
			return report, err
		}
		if v.capped() {
			return report, nil
		}
		if errors.Is(err, errShort) {
			if n == 0 {
				return verdict(report, Valid, ""), nil
			}
			report.Cut = Cut{Kind: CutRecordHeader, Record: report.Packets + 1, Read: int64(n), Size: recordHeaderBytes}
			return verdict(report, Malformed, fmt.Sprintf("record %d header cut off after %d of %d bytes", report.Packets+1, n, recordHeaderBytes)), nil
		}
		index := report.Packets + 1
		subsecond, captured, original := order.Uint32(record[4:]), order.Uint32(record[8:]), order.Uint32(record[12:])
		switch {
		case subsecond >= fraction:
			return verdict(report, Malformed, fmt.Sprintf("record %d timestamp fraction %d is not below %d", index, subsecond, fraction)), nil
		case report.SnapLen != 0 && captured > report.SnapLen:
			return verdict(report, Malformed, fmt.Sprintf("record %d captured length %d exceeds snaplen %d", index, captured, report.SnapLen)), nil
		case captured > original:
			return verdict(report, Malformed, fmt.Sprintf("record %d captured length %d exceeds its original length %d", index, captured, original)), nil
		case captured > limits.MaxRecordBytes:
			return verdict(report, RecordLimitExceeded, fmt.Sprintf("record %d captured length %d exceeds the %d-byte record bound", index, captured, limits.MaxRecordBytes)), nil
		}
		copied, err := v.skip(int64(captured))
		if errors.Is(err, errShort) {
			if v.capped() {
				return report, nil
			}
			report.Cut = Cut{Kind: CutRecordData, Record: index, Read: copied, Size: int64(captured)}
			return verdict(report, Malformed, fmt.Sprintf("record %d data cut off after %d of %d bytes", index, copied, captured)), nil
		}
		if err != nil {
			return report, err
		}
		if v.capped() {
			// The record extends past the bound: it was not read whole.
			return report, nil
		}
		report.Packets++
		if captured < original {
			report.TruncatedPackets++
		}
	}
}

func verdict(report Report, status Status, reason string) Report {
	report.Status, report.Reason = status, reason
	return report
}
