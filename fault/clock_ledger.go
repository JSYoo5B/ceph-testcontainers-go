package fault

// This file holds the verdict rules of ApplyClockOffset for the libfaketime
// v0.9.12 interposer of the clock helper
// (3ccdd344aadf1e317156fa5fb7c881f2c4404778): when a daemon reads the owned
// timestamp file as its live control channel, and how the lease's offset step
// and its restore are judged.

import (
	"fmt"
	"strings"
)

// clockOffsetInterval is a closed interval of possible offsets in nanoseconds.
type clockOffsetInterval struct{ Lo, Hi int64 }

func (a clockOffsetInterval) overlaps(b clockOffsetInterval) bool {
	return a.Lo <= b.Hi && b.Lo <= a.Hi
}

// clockFileIdentity is the device and inode of a file. The zero value
// identifies no file.
type clockFileIdentity struct{ Device, Inode uint64 }

// clockOwnedFile is the controller's record of the file it created for one
// target: its path in the target's container and its identity as captured at
// admission.
type clockOwnedFile struct {
	Path     string
	Identity clockFileIdentity
}

// clockTargetEnvironment is the environment of the target process itself, read
// from the target and not from the launcher's intent.
type clockTargetEnvironment struct {
	Faketime      *string
	TimestampFile *string
}

// clockObservedFile is the owned path as observed now. The zero value is a
// missing file; a present one has its identity and text.
type clockObservedFile struct {
	Present  bool
	Identity clockFileIdentity
	Text     string
}

type clockProvenanceVerdict string

const (
	clockProvenanceValid        clockProvenanceVerdict = "valid"
	clockProvenanceInvalid      clockProvenanceVerdict = "invalid"
	clockProvenanceInconclusive clockProvenanceVerdict = "inconclusive"
)

// clockProvenanceResult is a configuration-provenance verdict. It carries no
// claim about the clock: even a valid result at "+0" says only that the target
// reads the owned file and that file holds the text the controller wrote.
type clockProvenanceResult struct {
	Verdict clockProvenanceVerdict
	Reason  string
}

func provenanceResult(v clockProvenanceVerdict, format string, args ...any) clockProvenanceResult {
	return clockProvenanceResult{Verdict: v, Reason: fmt.Sprintf(format, args...)}
}

// admitClockLiveFileMode decides whether a target may be used as a live-file
// clock fixture. The target environment must be read from the target, must not
// contain FAKETIME (even empty), must name exactly the owned file, and the
// owned file must start with exactly "+0" and a captured identity.
func admitClockLiveFileMode(env clockTargetEnvironment, owned clockOwnedFile, initial clockObservedFile) clockProvenanceResult {
	if owned.Identity == (clockFileIdentity{}) {
		return provenanceResult(clockProvenanceInconclusive, "owned file path or identity was not captured")
	}
	if env.Faketime != nil {
		return provenanceResult(clockProvenanceInvalid, "FAKETIME is present in the target environment, which disables file parsing")
	}
	if env.TimestampFile == nil {
		return provenanceResult(clockProvenanceInvalid, "FAKETIME_TIMESTAMP_FILE is absent from the target environment")
	}
	if *env.TimestampFile != owned.Path {
		return provenanceResult(clockProvenanceInvalid, "FAKETIME_TIMESTAMP_FILE does not name the owned file")
	}
	return verifyClockLiveFileMode(owned, "+0", initial)
}

// verifyClockLiveFileMode checks the owned file of an admitted target. text is
// what the controller last wrote, so a legitimate update is not reported as
// drift. An unlinked or replaced file invalidates the fixture and is never
// described as restoration.
func verifyClockLiveFileMode(owned clockOwnedFile, text string, now clockObservedFile) clockProvenanceResult {
	if !now.Present {
		return provenanceResult(clockProvenanceInvalid, "owned file is gone; unlinking is not restoration and the target may read a non-owned source")
	}
	if now.Identity != owned.Identity {
		return provenanceResult(clockProvenanceInvalid, "owned file was replaced (device or inode changed)")
	}
	if strings.TrimSuffix(now.Text, "\n") != text {
		return provenanceResult(clockProvenanceInvalid, "owned file text %q differs from ledger text %q", now.Text, text)
	}
	return provenanceResult(clockProvenanceValid, "owned file is present with the ledger text %q", text)
}

// The offset ledger judges, without a clock, a process or Docker, what one
// clock offset lease recorded: the write and measurement of its one offset
// step and the restore of that step. The lease builds the ledger from its
// observations and acts on the verdicts; the functions only classify.
//
// Source facts the judgement follows (src/libfaketime.c at the pinned commit):
//
//   - The offset text of an owned file such as "+30" is parsed by
//     parse_ft_string as seconds (atof) unless it contains one of the m, h, d
//     or y multipliers. The ledger only writes whole seconds.
//   - The target does not read the file on every clock call. fake_clock_gettime
//     keeps a cache: it refetches only when the whole-second difference of the
//     real clock since the last fetch exceeds cache_duration (10 by default,
//     FAKETIME_CACHE_DURATION), when caching is off or when a refetch is
//     forced. A write acknowledged by the controller therefore is not an
//     applied offset. The earliest guaranteed refetch after an acknowledged
//     write is cache_duration+1 whole seconds after it, and only for a clock
//     call made by the target.
//   - An unavailable owned file falls back to a non-owned source
//     ($HOME/.faketimerc, then /etc/faketimerc), so a measurement that looks like zero
//     after the owned file was removed is not a restoration.
//
// The ledger distinguishes four facts that must not be merged:
//
//  1. the controller's write was acknowledged,
//  2. the owned file still holds the ledger text with its original identity,
//  3. the same target instance showed the offset in a bracketed measurement
//     taken after the acknowledgement,
//  4. the target returned to the reference interval, measured the same way.
//
// Fact 1 alone never admits an offset. Fact 4 requires facts 2 and 3 for the
// same target instance. Deleting the file never counts as fact 4.

// clockOffsetStep is the record of one intended offset. Mono values are
// nanoseconds on an uninjected controller monotonic clock.
type clockOffsetStep struct {
	// IntendedNs is the offset the controller meant to apply; whole seconds.
	IntendedNs int64
	// Acked reports that the controller's write was acknowledged, at
	// AckedMono. Without it the outcome of the write is unknown.
	Acked     bool
	AckedMono int64
	// File is the owned file as re-read after the write.
	File clockObservedFile
	// Sample is the measurement taken after the acknowledgement; nil means
	// that the target was not measured.
	Sample *clockSample
}

// clockOffsetText renders whole-second offsets the way the parser reads them.
func clockOffsetText(ns int64) (string, bool) {
	const sec = int64(1e9)
	if ns%sec != 0 {
		return "", false
	}
	return fmt.Sprintf("%+d", ns/sec), true
}

// clockOffsetLedger is what the lease admitted for its one target: the
// process, the owned file, the cache window and the reference interval.
type clockOffsetLedger struct {
	// StartTicks is the start time of the target process. The lease reaches
	// only PID 1 of its own container, so another start time is a replacement
	// process.
	StartTicks uint64
	Owned      clockOwnedFile
	// WindowNs is the settle window of the cache duration read from the
	// target environment.
	WindowNs int64
	// Baseline is the reference interval measured from the same instance
	// before any offset.
	Baseline clockOffsetInterval
}

type clockStepState string

const (
	// clockStepAdmitted: ack, file state and a discriminating measurement of
	// the same instance agree.
	clockStepAdmitted clockStepState = "admitted"
	// clockStepAckOnly: the write was acknowledged but nothing else is known.
	clockStepAckOnly clockStepState = "ack_only"
	// clockStepPending: a mismatch inside the cache window is not a verdict.
	clockStepPending clockStepState = "pending_cache_window"
	// clockStepRejected: evidence shows the offset was not applied as intended.
	clockStepRejected clockStepState = "rejected"
	// clockStepUnknown: the write did not complete as acknowledged; the file
	// may hold the old text, the new text or neither.
	clockStepUnknown      clockStepState = "unknown_outcome"
	clockStepInconclusive clockStepState = "inconclusive"
)

type clockRestoreState string

const (
	clockRestoreVerified    clockRestoreState = "verified"
	clockRestoreNotRestored clockRestoreState = "not_restored"
	clockRestoreUnknown     clockRestoreState = "unknown"
)

// settleWindowNs is the time after an acknowledged write after which a clock
// call by the target is guaranteed to have refetched the file: the whole-second
// comparison in the pinned source needs cache_duration+1 seconds.
func settleWindowNs(cacheSec int) int64 { return int64(cacheSec+1) * 1e9 }

// admitClockBaseline requires the reference interval to come from the
// admitted process and to contain zero.
func admitClockBaseline(startTicks uint64, baseline clockSample) clockProvenanceResult {
	if baseline.StartTicks != startTicks {
		return provenanceResult(clockProvenanceInconclusive, "baseline was not measured from the ledger's target instance")
	}
	if !baseline.Offset.overlaps(clockOffsetInterval{}) {
		return provenanceResult(clockProvenanceInconclusive, "baseline interval does not contain zero")
	}
	return provenanceResult(clockProvenanceValid, "baseline of the target instance contains zero")
}

// judgeClockStep judges the write of step s, a nonzero offset, and its
// measurement against the target and owned file of ledger l. It returns the
// step state and a reason.
func judgeClockStep(l clockOffsetLedger, s clockOffsetStep) (clockStepState, string) {
	if !s.Acked {
		return clockStepUnknown, "write was not acknowledged; a later readback does not promote it"
	}
	// The lease admits only whole seconds.
	text, _ := clockOffsetText(s.IntendedNs)
	if r := verifyClockLiveFileMode(l.Owned, text, s.File); r.Verdict != clockProvenanceValid {
		return clockStepRejected, "owned file: " + r.Reason
	}
	if s.Sample == nil {
		return clockStepAckOnly, "write acknowledged and file holds the ledger text, but no usable measurement"
	}
	if s.Sample.StartTicks != l.StartTicks {
		return clockStepRejected, "measurement came from a different process instance"
	}
	measured := s.Sample.Offset
	want := clockOffsetInterval{Lo: s.IntendedNs, Hi: s.IntendedNs}
	if measured.overlaps(want) {
		if measured.overlaps(clockOffsetInterval{}) {
			return clockStepInconclusive, "measured interval contains both zero and the intended offset and does not discriminate"
		}
		return clockStepAdmitted, "measured interval contains the intended offset after the acknowledgement"
	}
	if s.Sample.LoMono < s.AckedMono+l.WindowNs {
		return clockStepPending, "mismatch inside the cache window that follows the acknowledgement"
	}
	return clockStepRejected, "measurement after the cache window does not contain the intended offset"
}

// judgeClockRestore judges a restore whose +0 write was acknowledged and whose
// sample was taken from the admitted process after the cache window. It
// requires the owned file with its original identity and a measurement that
// overlaps the baseline without also containing shift, the offset the daemon
// may still show.
func judgeClockRestore(l clockOffsetLedger, s clockOffsetStep, shift clockOffsetInterval) (clockRestoreState, string) {
	if r := verifyClockLiveFileMode(l.Owned, "+0", s.File); r.Verdict != clockProvenanceValid {
		return clockRestoreNotRestored, "owned file: " + r.Reason
	}
	measured := s.Sample.Offset
	if !measured.overlaps(l.Baseline) {
		return clockRestoreNotRestored, "measurement after the cache window is outside the reference interval"
	}
	if measured.overlaps(shift) {
		return clockRestoreUnknown, "measured interval contains both the reference and the offset and does not discriminate"
	}
	return clockRestoreVerified, "same instance measured inside the reference interval after the +0 acknowledgement"
}
