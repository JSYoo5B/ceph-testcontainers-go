// Package expect checks the evidence reported for one capture segment.
// The caller owns workload timing, packet interpretation and the service verdict.
package expect

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/capture"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/expectfmt"
)

// Endpoint pins the nonempty fields of the endpoint joined at readiness.
// ContainerID alone selects a container across restarts. To select a generation,
// supply ContainerID, SandboxID and TargetStartedAt together. Namespace is
// optional even then because the engine can reuse a namespace inode.
type Endpoint struct {
	ContainerID     string
	Network         string
	Interface       string
	MACAddress      string
	SandboxID       string
	TargetStartedAt string
	Namespace       string
}

// Segment selects facts to check in one capture.Report. False, zero and
// empty fields skip their checks. Select at least one requirement.
type Segment struct {
	// Ready requires reported readiness. AtReady also pins the endpoint.
	// Both require Stop to have begun at or after readiness. Start can record
	// ReadyAt before confirming the target and return a session for cleanup.
	Ready   bool
	AtReady Endpoint
	// Unchanged requires Stop's comparison with the joined generation
	// to report TargetUnchanged, independently of any caller pin.
	Unchanged bool
	// UntilStop requires Ready and EndStopped. A successful packet limit
	// ends the segment early even if the file is valid.
	UntilStop bool

	// Retrieved checks delivery alone. ValidFile checks the structural
	// verdict alone, even if closing the output failed.
	Retrieved bool
	ValidFile bool
	// WholeFile requires retrieval, a complete read and agreement of the
	// reported lengths and SHA-256 digests. A malformed file can agree.
	WholeFile bool
	// MinPackets and FullPackets each require WholeFile and ValidFile.
	// FullPackets rejects snaplen truncation. Set MinPackets as well
	// when an empty file would be insufficient.
	MinPackets  int
	FullPackets bool

	// CapturedMatches requires the captured counter and equality with
	// the record count of a complete, structurally valid file.
	CapturedMatches bool
	// ReceivedByFilter requires the counter to be present. Its difference
	// from Captured says nothing about drops.
	ReceivedByFilter bool
	// Each drop requirement needs an explicit zero from that source.
	NoKernelDrops    bool
	NoInterfaceDrops bool
}

// Reason classifies a mismatch on one reported field.
type Reason string

const (
	// Unavailable means the required evidence is absent or unknown.
	Unavailable Reason = "unavailable"
	// Different means the reported identity, state or verdict differs.
	Different Reason = "different"
	// Inconsistent means two reported observations disagree.
	Inconsistent Reason = "inconsistent"
	// TooFewPackets means the sample falls below the requested count.
	TooFewPackets Reason = "too-few-packets"
	// Truncated means some records contain less than the original length.
	Truncated Reason = "truncated"
	// Dropped means a requested drop counter is positive.
	Dropped Reason = "dropped"
)

// Mismatch names the report field and describes the unmet requirement.
// Identity values and digests are withheld.
type Mismatch struct {
	Reason         Reason
	Field          string
	Want, Observed string
}

// String describes one unmet requirement.
func (m Mismatch) String() string {
	return fmt.Sprintf("%s %s (want %s, observed %s)", m.Field, m.Reason, m.Want, m.Observed)
}

// Evaluation holds independent explanations in check order. Matched means
// only that the selected facts agree with the report.
type Evaluation struct {
	Matched    bool
	Mismatches []Mismatch
}

// String summarizes the evaluation with at most eight mismatches.
func (e Evaluation) String() string {
	var b strings.Builder
	expectfmt.WriteMismatches(&b, e.Matched, e.Mismatches)
	return b.String()
}

func (e *Evaluation) add(reason Reason, field, want, observed string) {
	e.Mismatches = append(e.Mismatches, Mismatch{Reason: reason, Field: field, Want: want, Observed: observed})
}

// Evaluate compares one segment without I/O or retaining the input. It
// accepts partial reports, including those returned with a Stop error.
// A match says nothing about the current file, particular traffic or
// uninterrupted coverage. Handle the original Stop error separately.
//
// An empty expectation, negative minimum or incomplete generation pin
// matches ceph.ErrInvalidRequest. An unsupported report schema, unknown
// enum spelling, contradictory outcome, impossible count or malformed digest
// returns a separate error. Either error leaves the evaluation without a verdict.
//
//purpose:evidence
func (s Segment) Evaluate(r capture.Report) (Evaluation, error) {
	p := s.AtReady
	generation := p.SandboxID != "" || p.TargetStartedAt != "" || p.Namespace != ""
	switch {
	case s == (Segment{}):
		return Evaluation{}, fmt.Errorf("%w: select at least one capture requirement", ceph.ErrInvalidRequest)
	case s.MinPackets < 0:
		return Evaluation{}, fmt.Errorf("%w: negative packet minimum", ceph.ErrInvalidRequest)
	case generation && (p.ContainerID == "" || p.SandboxID == "" || p.TargetStartedAt == ""):
		return Evaluation{}, fmt.Errorf("%w: pin container, sandbox and target start together", ceph.ErrInvalidRequest)
	}
	if err := validateReport(r); err != nil {
		return Evaluation{}, err
	}
	var result Evaluation
	s.checkSession(&result, r)
	s.checkFile(&result, r)
	s.checkCounters(&result, r)
	result.Matched = len(result.Mismatches) == 0
	return result, nil
}

func validateReport(r capture.Report) error {
	if r.SchemaVersion != 1 {
		return errors.New("unsupported capture report schema")
	}
	switch r.End {
	case capture.EndStopped, capture.EndPacketLimit, capture.EndPremature:
		if r.ExitCode != 0 {
			return errors.New("successful capture exit with nonzero status")
		}
	case capture.EndFailed, capture.EndKilled, capture.EndUnknown:
	default:
		return errors.New("invalid capture end reason")
	}
	switch r.Target {
	case capture.TargetUnchanged, capture.TargetChanged, capture.TargetGone, capture.TargetUnknown:
	default:
		return errors.New("invalid capture target state")
	}
	f := r.File
	switch f.Status {
	case "", capture.FileLimitExceeded:
		if f.Complete {
			return errors.New("complete capture validation without a whole-file verdict")
		}
	case capture.FileValid, capture.FileMalformed, capture.FileUnsupported:
	default:
		return errors.New("invalid capture file status")
	}
	if r.SnapLen < 0 || r.SnapLen > capture.MaxSnapLen || r.MaxPackets < 0 || r.MaxBytes < 0 || r.MaxBytes > capture.MaxFileBytes ||
		r.RetrievedBytes < 0 || r.RetrievedBytes > capture.MaxFileBytes || f.BytesRead < 0 || f.BytesRead > capture.MaxFileBytes ||
		f.Packets < 0 || f.Packets > (capture.MaxFileBytes-24)/16 || f.TruncatedPackets < 0 || f.TruncatedPackets > f.Packets {
		return errors.New("invalid capture bounds or counts")
	}
	// Even zero-length classic pcap records have a 16-byte header.
	if f.Status == capture.FileValid && f.BytesRead < 24+16*int64(f.Packets) {
		return errors.New("capture records cannot fit in the validated bytes")
	}
	for _, digest := range []string{r.RetrievedSHA256, f.SHA256} {
		if digest != "" {
			var sum [sha256.Size]byte
			if len(digest) != hex.EncodedLen(len(sum)) {
				return errors.New("invalid capture digest length")
			}
			if _, err := hex.Decode(sum[:], []byte(digest)); err != nil {
				return errors.New("invalid capture digest encoding")
			}
		}
	}
	return nil
}

func (s Segment) checkSession(e *Evaluation, r capture.Report) {
	p := s.AtReady
	if s.Ready || p != (Endpoint{}) || s.UntilStop {
		if r.ReadyAt.IsZero() {
			e.add(Unavailable, "ReadyAt", "ready", "missing")
		}
		if r.StopRequestedAt.IsZero() {
			e.add(Unavailable, "StopRequestedAt", "started", "missing")
		} else if r.ReadyAt.After(r.StopRequestedAt) {
			e.add(Inconsistent, "StopRequestedAt", "at or after readiness", "before readiness")
		}
	}
	for _, pin := range []struct{ field, want, got string }{
		{"ContainerID", p.ContainerID, r.ContainerID},
		{"Network", p.Network, r.Network},
		{"Interface", p.Interface, r.Interface},
		{"MACAddress", p.MACAddress, r.MACAddress},
		{"SandboxID", p.SandboxID, r.SandboxID},
		{"TargetStartedAt", p.TargetStartedAt, r.TargetStartedAt},
		{"Namespace", p.Namespace, r.Namespace},
	} {
		if pin.want != "" && pin.want != pin.got {
			if pin.got == "" {
				e.add(Unavailable, pin.field, "pinned", "missing")
			} else {
				e.add(Different, pin.field, "pinned", "other")
			}
		}
	}
	if s.Unchanged && r.Target != capture.TargetUnchanged {
		reason := Different
		if r.Target == capture.TargetUnknown {
			reason = Unavailable
		}
		e.add(reason, "Target", string(capture.TargetUnchanged), string(r.Target))
	}
	if s.UntilStop && r.End != capture.EndStopped {
		reason := Different
		if r.End == capture.EndUnknown {
			reason = Unavailable
		}
		e.add(reason, "End", string(capture.EndStopped), string(r.End))
	}
}

func (s Segment) checkFile(e *Evaluation, r capture.Report) {
	f := r.File
	sample := s.MinPackets > 0 || s.FullPackets
	whole := s.WholeFile || sample
	if (s.Retrieved || whole) && !r.Retrieved {
		e.add(Unavailable, "Retrieved", "true", "false")
	}
	if (s.ValidFile || sample || s.CapturedMatches) && f.Status != capture.FileValid {
		if f.Status == "" {
			e.add(Unavailable, "File.Status", "valid", "missing")
		} else {
			e.add(Different, "File.Status", "valid", string(f.Status))
		}
	}
	if (whole || s.CapturedMatches) && !f.Complete {
		e.add(Unavailable, "File.Complete", "true", "false")
	}
	if whole && r.Retrieved && f.Complete {
		if r.RetrievedBytes != f.BytesRead {
			e.add(Inconsistent, "File.BytesRead", strconv.FormatInt(r.RetrievedBytes, 10), strconv.FormatInt(f.BytesRead, 10))
		}
		if r.RetrievedSHA256 == "" || f.SHA256 == "" {
			e.add(Unavailable, "File.SHA256", "both digests", "missing")
		} else if !strings.EqualFold(r.RetrievedSHA256, f.SHA256) {
			e.add(Inconsistent, "File.SHA256", "retrieved digest", "other")
		}
	}
	if f.Status == capture.FileValid && f.Complete {
		if f.Packets < s.MinPackets {
			e.add(TooFewPackets, "File.Packets", strconv.Itoa(s.MinPackets), strconv.Itoa(f.Packets))
		}
		if s.FullPackets && f.TruncatedPackets > 0 {
			e.add(Truncated, "File.TruncatedPackets", "0", strconv.Itoa(f.TruncatedPackets))
		}
	}
}

func (s Segment) checkCounters(e *Evaluation, r capture.Report) {
	stats := r.Statistics
	if s.CapturedMatches {
		if stats.Captured == nil {
			e.add(Unavailable, "Statistics.Captured", "reported", "missing")
		} else if r.File.Status == capture.FileValid && r.File.Complete && *stats.Captured != uint64(r.File.Packets) {
			e.add(Inconsistent, "Statistics.Captured", strconv.Itoa(r.File.Packets), strconv.FormatUint(*stats.Captured, 10))
		}
	}
	if s.ReceivedByFilter && stats.ReceivedByFilter == nil {
		e.add(Unavailable, "Statistics.ReceivedByFilter", "reported", "missing")
	}
	for _, counter := range []struct {
		required bool
		field    string
		value    *uint64
	}{
		{s.NoKernelDrops, "Statistics.DroppedByKernel", stats.DroppedByKernel},
		{s.NoInterfaceDrops, "Statistics.DroppedByInterface", stats.DroppedByInterface},
	} {
		if counter.required {
			if counter.value == nil {
				e.add(Unavailable, counter.field, "0", "missing")
			} else if *counter.value != 0 {
				e.add(Dropped, counter.field, "0", strconv.FormatUint(*counter.value, 10))
			}
		}
	}
}
