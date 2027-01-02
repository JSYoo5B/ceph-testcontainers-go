package fault

import (
	"testing"
)

func strPtr(s string) *string { return &s }

const cfgSelected = "owned-faketime.txt"

func cfgOwned() clockOwnedFile {
	return clockOwnedFile{Path: cfgSelected, Identity: clockFileIdentity{Device: 7, Inode: 42}}
}

func cfgObserved(text string) clockObservedFile {
	return clockObservedFile{Present: true, Identity: cfgOwned().Identity, Text: text}
}

func cfgEnv() clockTargetEnvironment {
	return clockTargetEnvironment{TimestampFile: strPtr(cfgSelected)}
}

func wantVerdict(t *testing.T, name string, got clockProvenanceResult, want clockProvenanceVerdict) {
	t.Helper()
	if got.Verdict != want {
		t.Errorf("%s: verdict %q (%s), want %q", name, got.Verdict, got.Reason, want)
	}
}

func TestClockLiveFileAdmission(t *testing.T) {
	wantVerdict(t, "baseline", admitClockLiveFileMode(cfgEnv(), cfgOwned(), cfgObserved("+0")), clockProvenanceValid)
	wantVerdict(t, "trailing newline", admitClockLiveFileMode(cfgEnv(), cfgOwned(), cfgObserved("+0\n")), clockProvenanceValid)

	// Environment mode, including the empty value, is invalid.
	for _, v := range []string{"+0", ""} {
		env := cfgEnv()
		env.Faketime = strPtr(v)
		wantVerdict(t, "FAKETIME="+v, admitClockLiveFileMode(env, cfgOwned(), cfgObserved("+0")), clockProvenanceInvalid)
	}

	env := cfgEnv()
	env.TimestampFile = nil
	wantVerdict(t, "selector absent", admitClockLiveFileMode(env, cfgOwned(), cfgObserved("+0")), clockProvenanceInvalid)
	env.TimestampFile = strPtr("other-file.txt")
	wantVerdict(t, "selector names another file", admitClockLiveFileMode(env, cfgOwned(), cfgObserved("+0")), clockProvenanceInvalid)

	// Initial text must be exactly +0: empty and nonzero fail.
	wantVerdict(t, "empty initial", admitClockLiveFileMode(cfgEnv(), cfgOwned(), cfgObserved("")), clockProvenanceInvalid)
	wantVerdict(t, "nonzero initial", admitClockLiveFileMode(cfgEnv(), cfgOwned(), cfgObserved("+30")), clockProvenanceInvalid)

	// A file that was missing at admission has no identity to hold later
	// observations against.
	wantVerdict(t, "identity not captured", admitClockLiveFileMode(cfgEnv(), clockOwnedFile{Path: cfgSelected}, cfgObserved("+0")), clockProvenanceInconclusive)
}

func TestClockLiveFileVerification(t *testing.T) {
	wantVerdict(t, "unchanged", verifyClockLiveFileMode(cfgOwned(), "+0", cfgObserved("+0")), clockProvenanceValid)

	// A controller update moves the expected text with the file and stays valid.
	wantVerdict(t, "ledger updated", verifyClockLiveFileMode(cfgOwned(), "+30", cfgObserved("+30")), clockProvenanceValid)
	// A file that did not take the update is drift, not success.
	wantVerdict(t, "update not applied", verifyClockLiveFileMode(cfgOwned(), "+30", cfgObserved("+0")), clockProvenanceInvalid)

	wantVerdict(t, "unlinked", verifyClockLiveFileMode(cfgOwned(), "+0", clockObservedFile{}), clockProvenanceInvalid)

	swapped := cfgObserved("+0")
	swapped.Identity.Inode++
	wantVerdict(t, "replaced with same text", verifyClockLiveFileMode(cfgOwned(), "+0", swapped), clockProvenanceInvalid)
}

const (
	clockLedOff = int64(30e9)
	clockLedSec = int64(1e9)
)

const clockLedTicks = uint64(9001)

func clockLedFile(text string) clockObservedFile {
	return clockObservedFile{Present: true, Text: text, Identity: clockFileIdentity{Device: 7, Inode: 11}}
}

func clockLedMeasured(center int64) clockOffsetInterval {
	return clockOffsetInterval{Lo: center - 40e6, Hi: center + 40e6}
}

func clockLedStep(off int64, ack int64) clockOffsetStep {
	text, _ := clockOffsetText(off)
	return clockOffsetStep{
		IntendedNs: off, Acked: true, AckedMono: ack, File: clockLedFile(text),
		Sample: &clockSample{Offset: clockLedMeasured(off), StartTicks: clockLedTicks, LoMono: ack + 12*clockLedSec},
	}
}

func clockLedgerOK() clockOffsetLedger {
	return clockOffsetLedger{StartTicks: clockLedTicks, Owned: clockOwnedFile{Path: cfgSelected, Identity: clockLedFile("").Identity},
		WindowNs: settleWindowNs(10), Baseline: clockLedMeasured(0)}
}

// clockLedLease is a lease that applied step, as Restore judges it.
func clockLedLease(step clockOffsetStep) *ClockOffsetLease {
	return &ClockOffsetLease{ledger: clockLedgerOK(), step: step}
}

func clockLedRestore() clockOffsetStep { return clockLedStep(0, 300*clockLedSec) }

func TestClockOffsetLedgerHappyPath(t *testing.T) {
	step := clockLedStep(clockLedOff, 100*clockLedSec)
	if st, why := judgeClockStep(clockLedgerOK(), step); st != clockStepAdmitted {
		t.Fatalf("step %s (%s)", st, why)
	}
	if st, why := clockLedLease(step).judgeRestore(clockLedRestore()); st != clockRestoreVerified {
		t.Fatalf("restore %s (%s)", st, why)
	}
}

func TestClockOffsetLedgerAckIsNotAdmission(t *testing.T) {
	step := clockLedStep(clockLedOff, 100*clockLedSec)
	step.Sample = nil
	if st, why := judgeClockStep(clockLedgerOK(), step); st != clockStepAckOnly {
		t.Errorf("step %s (%s), want %s", st, why, clockStepAckOnly)
	}
	// The restore still discriminates the reference from the intended offset.
	if st, why := clockLedLease(step).judgeRestore(clockLedRestore()); st != clockRestoreVerified {
		t.Errorf("restore %s (%s), want %s", st, why, clockRestoreVerified)
	}
}

func TestClockOffsetLedgerStepControls(t *testing.T) {
	cases := []struct {
		name string
		mut  func(*clockOffsetStep)
		want clockStepState
	}{
		{"write failed", func(s *clockOffsetStep) { s.Acked = false }, clockStepUnknown},
		{"file text drift", func(s *clockOffsetStep) { s.File = clockLedFile("+31") }, clockStepRejected},
		{"file removed", func(s *clockOffsetStep) { s.File = clockObservedFile{} }, clockStepRejected},
		{"file replaced", func(s *clockOffsetStep) { s.File.Identity.Inode = 12 }, clockStepRejected},
		{"replacement process", func(s *clockOffsetStep) { s.Sample.StartTicks++ }, clockStepRejected},
		{"interval spans zero", func(s *clockOffsetStep) {
			s.Sample.Offset = clockOffsetInterval{Lo: -clockLedSec, Hi: clockLedOff + clockLedSec}
		}, clockStepInconclusive},
		{"inside cache window", func(s *clockOffsetStep) {
			s.Sample.Offset = clockLedMeasured(0)
			s.Sample.LoMono = s.AckedMono + 5*clockLedSec
		}, clockStepPending},
		{"stale after window", func(s *clockOffsetStep) {
			s.Sample.Offset = clockLedMeasured(0)
			s.Sample.LoMono = s.AckedMono + 12*clockLedSec
		}, clockStepRejected},
		{"wrong sign", func(s *clockOffsetStep) { s.Sample.Offset = clockLedMeasured(-clockLedOff) }, clockStepRejected},
	}
	for _, c := range cases {
		step := clockLedStep(clockLedOff, 100*clockLedSec)
		c.mut(&step)
		if st, why := judgeClockStep(clockLedgerOK(), step); st != c.want {
			t.Errorf("%s: %s (%s), want %s", c.name, st, why, c.want)
		}
	}
}

func TestClockOffsetLedgerCacheWindowBoundary(t *testing.T) {
	// The pinned comparison is a whole-second difference greater than the
	// duration, so the guaranteed refetch is duration+1 seconds after the ack.
	l := clockLedgerOK()
	step := clockLedStep(clockLedOff, 100*clockLedSec)
	s := &step
	s.Sample.Offset = clockLedMeasured(0)
	s.Sample.LoMono = s.AckedMono + 11*clockLedSec - 1
	if st, _ := judgeClockStep(l, *s); st != clockStepPending {
		t.Fatalf("just before window end: %s", st)
	}
	s.Sample.LoMono = s.AckedMono + 11*clockLedSec
	if st, _ := judgeClockStep(l, *s); st != clockStepRejected {
		t.Fatalf("at window end: %s", st)
	}
}

func TestClockOffsetLedgerAdmissionControls(t *testing.T) {
	sample := func(ticks uint64, center int64) clockSample {
		return clockSample{Offset: clockLedMeasured(center), StartTicks: ticks}
	}
	for name, baseline := range map[string]clockSample{
		"other instance": sample(clockLedTicks+1, 0),
		"not zero":       sample(clockLedTicks, clockLedOff),
	} {
		if r := admitClockBaseline(clockLedTicks, baseline); r.Verdict == clockProvenanceValid {
			t.Errorf("baseline %s: admitted", name)
		}
	}
	if r := admitClockBaseline(clockLedTicks, sample(clockLedTicks, 0)); r.Verdict != clockProvenanceValid {
		t.Fatalf("valid baseline refused: %s", r.Reason)
	}
}

func TestClockOffsetLedgerRestoreControls(t *testing.T) {
	shift := clockLedMeasured(-clockLedOff)
	cases := []struct {
		name string
		mut  func(*clockOffsetStep)
		want clockRestoreState
	}{
		{"deleted is not restore", func(s *clockOffsetStep) { s.File = clockObservedFile{} }, clockRestoreNotRestored},
		{"file replaced", func(s *clockOffsetStep) { s.File.Identity.Device = 8 }, clockRestoreNotRestored},
		{"file still offset", func(s *clockOffsetStep) { s.File = clockLedFile("-30") }, clockRestoreNotRestored},
		{"still shifted late", func(s *clockOffsetStep) { s.Sample.Offset = clockLedMeasured(-clockLedOff) }, clockRestoreNotRestored},
		{"interval spans offset", func(s *clockOffsetStep) {
			s.Sample.Offset = clockOffsetInterval{Lo: -clockLedOff - clockLedSec, Hi: clockLedSec}
		}, clockRestoreUnknown},
		{"in order", func(*clockOffsetStep) {}, clockRestoreVerified},
	}
	for _, c := range cases {
		restore := clockLedRestore()
		c.mut(&restore)
		if st, why := judgeClockRestore(clockLedgerOK(), restore, shift); st != c.want {
			t.Errorf("%s: %s (%s), want %s", c.name, st, why, c.want)
		}
	}
}

func TestClockOffsetLedgerDeletionLooksLikeZero(t *testing.T) {
	// After unlinking, a fallback source may yield a measurement inside the
	// reference interval. That must not be reported as a restoration.
	restore := clockLedRestore()
	restore.File = clockObservedFile{}
	restore.Sample.Offset = clockLedMeasured(0)
	if st, why := clockLedLease(clockLedStep(clockLedOff, 100*clockLedSec)).judgeRestore(restore); st != clockRestoreNotRestored {
		t.Fatalf("deletion counted as restore: %s (%s)", st, why)
	}
}

func TestClockOffsetLeaseRestoreDiscriminatesTheStep(t *testing.T) {
	// An admitted step is discriminated by its measured interval, any other
	// step by the intended offset.
	wide := clockLedStep(clockLedOff, 100*clockLedSec)
	wide.Sample.Offset = clockOffsetInterval{Lo: clockLedSec, Hi: clockLedOff + clockLedSec}
	restore := clockLedRestore()
	restore.Sample.Offset = clockOffsetInterval{Lo: -clockLedSec / 2, Hi: 2 * clockLedSec}
	if st, why := clockLedLease(wide).judgeRestore(restore); st != clockRestoreUnknown {
		t.Errorf("admitted step overlapping the restore: %s (%s)", st, why)
	}
	failed := clockOffsetStep{IntendedNs: clockLedOff}
	if st, why := clockLedLease(failed).judgeRestore(restore); st != clockRestoreVerified {
		t.Errorf("unacknowledged step: %s (%s)", st, why)
	}
	restore.Sample.Offset = clockOffsetInterval{Lo: -clockLedSec, Hi: clockLedOff}
	if st, why := clockLedLease(failed).judgeRestore(restore); st != clockRestoreUnknown {
		t.Errorf("unacknowledged step inside the restore interval: %s (%s)", st, why)
	}

	// A restarted daemon is a fresh instance: +0 file and reference measurement.
	restarted := clockLedRestore()
	restarted.Sample.StartTicks++
	step := clockLedStep(clockLedOff, 100*clockLedSec)
	if st, why := clockLedLease(step).judgeRestore(restarted); st != clockRestoreVerified {
		t.Errorf("restarted at the reference: %s (%s)", st, why)
	}
	restarted.Sample.Offset = clockLedMeasured(clockLedOff)
	if st, why := clockLedLease(step).judgeRestore(restarted); st != clockRestoreNotRestored {
		t.Errorf("restarted with the offset: %s (%s)", st, why)
	}
	restarted.Sample.Offset = clockLedMeasured(0)
	restarted.File = clockLedFile("+30")
	if st, why := clockLedLease(step).judgeRestore(restarted); st != clockRestoreNotRestored {
		t.Errorf("restarted with the offset file: %s (%s)", st, why)
	}
}
