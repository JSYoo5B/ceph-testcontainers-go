package ceph

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func monitorQuorumRunPython(t *testing.T, python string, stdoutLimit, stderrLimit int, seconds string, child string, args ...string) monitorQuorumTestEnvelope {
	t.Helper()
	return monitorQuorumRunPythonScript(t, python, supervised.Script, stdoutLimit, stderrLimit, seconds, child, args...)
}

func monitorQuorumRunPythonScript(t *testing.T, python, script string, stdoutLimit, stderrLimit int, seconds string, child string, args ...string) monitorQuorumTestEnvelope {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	argv := []string{"-c", script, strconv.Itoa(stdoutLimit), strconv.Itoa(stderrLimit), seconds, python, "-c", child}
	argv = append(argv, args...)
	cmd := exec.CommandContext(ctx, python, argv...)
	cmd.Env = append(os.Environ(), supervised.MarkerVariable+"="+filepath.Join(t.TempDir(), "markers", "invocation"))
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("actual quorum supervisor failed: %v; %s", err, output)
	}
	var result monitorQuorumTestEnvelope
	if err := json.Unmarshal(output, &result); err != nil || result.SchemaVersion != 1 {
		t.Fatalf("actual quorum supervisor returned invalid envelope: %v; %s", err, output)
	}
	return result
}

// Publish a complete PID atomically before the parent can emit JSON.
// Intrinsic expiry limits even a broken supervisor's orphan lifetime.
const monitorQuorumOwnedDescendant = `import os,sys,time
with open(sys.argv[1]+'.tmp','w') as f: f.write(str(os.getpid()))
os.replace(sys.argv[1]+'.tmp',sys.argv[1])
time.sleep(6)
`

func monitorQuorumAssertDescendantStopped(t *testing.T, python, path string) {
	t.Helper()
	if err := monitorQuorumVerifyReaped(t, python, path, true); err != nil {
		t.Fatal(err)
	}
}

func TestMonitorQuorumPythonKeepsNativeStdoutSeparate(t *testing.T) {
	python := installedPython(t)
	descendantPath := filepath.Join(t.TempDir(), "stdout-descendant")
	const child = `import fcntl,os,subprocess,sys,time
subprocess.Popen([sys.executable,'-c',sys.argv[3],sys.argv[2]],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
while not os.path.exists(sys.argv[2]) or os.path.getsize(sys.argv[2])==0: time.sleep(0.01)
fcntl.fcntl(2,fcntl.F_SETFL,fcntl.fcntl(2,fcntl.F_GETFL)|os.O_NONBLOCK)
sys.stdout.write(sys.argv[1]); sys.stdout.flush()
os.write(2,b'native warning on separate stderr\n')
`
	result := monitorQuorumRunPython(t, python, 4096, 1024, "2", child, monitorConfigQuorum, descendantPath, monitorQuorumOwnedDescendant)
	stdout, stdoutErr := base64.StdEncoding.DecodeString(result.Stdout)
	stderr, stderrErr := base64.StdEncoding.DecodeString(result.Stderr)
	if stdoutErr != nil || stderrErr != nil || string(stdout) != monitorConfigQuorum || string(stderr) != "native warning on separate stderr\n" || result.ExitCode != 0 || result.TimedOut || result.StdoutTruncated || result.StderrTruncated {
		t.Fatalf("native JSON and independently nonblocking stderr were mixed or lost: %+v; %v, %v", result, stdoutErr, stderrErr)
	}
	monitorQuorumAssertDescendantStopped(t, python, descendantPath)
}

func TestMonitorQuorumPythonDrainsBeyondSeparateOutputCaps(t *testing.T) {
	python := installedPython(t)
	descendantPath := filepath.Join(t.TempDir(), "capped-output-descendant")
	const child = `import fcntl,os,select,subprocess,sys,time
subprocess.Popen([sys.executable,'-c',sys.argv[2],sys.argv[1]],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
while not os.path.exists(sys.argv[1]) or os.path.getsize(sys.argv[1])==0: time.sleep(0.01)
fcntl.fcntl(2,fcntl.F_SETFL,fcntl.fcntl(2,fcntl.F_GETFL)|os.O_NONBLOCK)
sys.stdout.buffer.write(b'O'*(4*1024*1024)); sys.stdout.buffer.flush()
pending=b'E'*(256*1024)
while pending:
 try:
  count=os.write(2,pending); pending=pending[count:]
 except BlockingIOError:
  select.select([],[2],[],0.1)
`
	result := monitorQuorumRunPython(t, python, 512, 64, "3", child, descendantPath, monitorQuorumOwnedDescendant)
	stdout, stdoutErr := base64.StdEncoding.DecodeString(result.Stdout)
	stderr, stderrErr := base64.StdEncoding.DecodeString(result.Stderr)
	if stdoutErr != nil || stderrErr != nil || string(stdout) != strings.Repeat("O", 512) || string(stderr) != strings.Repeat("E", 64) || result.ExitCode != 0 || result.TimedOut || !result.StdoutTruncated || !result.StderrTruncated {
		t.Fatalf("caps stopped pipe drain or did not retain separate truncation: %+v; %v, %v", result, stdoutErr, stderrErr)
	}
	monitorQuorumAssertDescendantStopped(t, python, descendantPath)
}

// monitorQuorumHangOverallBound is the explicit bound on one hang fixture
// run. It sits below the fixture child's intrinsic expiry (6s), so a run that
// reaches it has stopped depending on the supervisor to settle the group.
const monitorQuorumHangOverallBound = 4 * time.Second

// monitorQuorumHangCaller is the caller deadline of the hang fixture. It
// shortens the supervisor's child duration to a fraction of itself.
const monitorQuorumHangCaller = 2 * time.Second

// monitorQuorumHangObservation records the phases of one hang fixture run so
// a failure shows which phase used the wall-clock allowance.
type monitorQuorumHangObservation struct {
	StartupDelay            time.Duration // injected before the interpreter is launched
	Effective               string        // child duration the caller side handed to the supervisor
	ExecEntered             time.Duration // since the start of the run
	SupervisorUp            time.Duration // interpreter launched
	SupervisorEnd           time.Duration // supervisor exited and its report was complete
	Started                 time.Time
	Settled                 time.Duration // end of the PID observations; zero until observed
	Returned                time.Duration // queryMonitorQuorum returned
	CallerErr               error         // caller context state at return
	Report                  monitorQuorumTestEnvelope
	ReportErr               error
	Status                  QuorumStatus
	Err                     error
	PIDPath, DescendantPath string
}

func (o monitorQuorumHangObservation) String() string {
	return fmt.Sprintf("delay=%s effective=%ss exec=%s up=%s end=%s returned=%s caller=%v timedOut=%v exit=%d stdoutBytes=%d reportErr=%v status=%+v err=%v",
		o.StartupDelay, o.Effective, o.ExecEntered, o.SupervisorUp, o.SupervisorEnd, o.Returned, o.CallerErr, o.Report.TimedOut, o.Report.ExitCode, len(o.Report.Stdout), o.ReportErr, o.Status, o.Err)
}

// runMonitorQuorumHang executes the production supervisor around a child that
// prints complete quorum JSON and then hangs with a descendant. The
// supervisor runs under its own bounded context, not the caller's, so a caller
// deadline cannot cut it off before it settles the group. descendant is the
// Python source of the descendant; a variant may leave the owned group.
func runMonitorQuorumHang(t *testing.T, startupDelay time.Duration, descendant string) monitorQuorumHangObservation {
	t.Helper()
	python := installedPython(t)
	obs := monitorQuorumHangObservation{
		StartupDelay:   startupDelay,
		PIDPath:        filepath.Join(t.TempDir(), "child-pid"),
		DescendantPath: filepath.Join(t.TempDir(), "descendant-pid"),
	}
	// Intrinsic expiry bounds failed fixtures without signaling a recorded PID
	// after the supervisor may already have released its ownership by reaping.
	const child = `import os,subprocess,sys,time
deadline=time.monotonic()+6
with open(sys.argv[1],'w') as f: f.write(str(os.getpid()))
subprocess.Popen([sys.executable,'-c',sys.argv[4],sys.argv[2]],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
while not os.path.exists(sys.argv[2]): time.sleep(0.01)
sys.stdout.write(sys.argv[3]); sys.stdout.flush()
os.close(1); os.close(2)
while time.monotonic()<deadline: time.sleep(0.01)
`
	markers := t.TempDir()
	started := time.Now()
	obs.Started = started
	control := &diagnosticsTestContainer{exec: func(_ context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
		obs.ExecEntered = time.Since(started)
		if !monitorQuorumTestCommand(args) {
			t.Fatal("native read did not use the fixed quorum supervisor")
		}
		obs.Effective = args[5]
		// Execute the exact production supervisor, replacing only its fixed Ceph
		// child with this local native-process fixture and moving its marker
		// below a test directory. No Docker is involved.
		argv := append([]string{}, args[1:6]...)
		argv = append(argv, python, "-c", child, obs.PIDPath, obs.DescendantPath, monitorConfigQuorum, descendant)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		time.Sleep(startupDelay)
		cmd := exec.CommandContext(ctx, python, argv...)
		cmd.Env = append(os.Environ(), supervisorTestEnvironment(opts, markers)...)
		obs.SupervisorUp = time.Since(started)
		output, err := cmd.Output()
		obs.SupervisorEnd = time.Since(started)
		if exitErr, ok := err.(*exec.ExitError); ok {
			t.Logf("actual quorum supervisor stderr: %s", exitErr.Stderr)
		}
		obs.ReportErr = json.Unmarshal(output, &obs.Report)
		return 0, bytes.NewReader(output), err
	}}
	ctx, cancel := context.WithTimeout(t.Context(), monitorQuorumHangCaller)
	defer cancel()
	obs.Status, obs.Err = queryMonitorQuorum(ctx, control)
	obs.Returned = time.Since(started)
	obs.CallerErr = ctx.Err()
	return obs
}

// monitorQuorumVerifyNoFalseSuccess checks the semantic contract: complete
// JSON from a child that never exits is a deadline error with an empty status,
// and the supervisor itself reported the timeout.
func monitorQuorumVerifyNoFalseSuccess(obs monitorQuorumHangObservation) error {
	if !errors.Is(obs.Err, context.DeadlineExceeded) || len(obs.Status.QuorumNames) != 0 {
		return fmt.Errorf("full JSON before a stuck process became success: %s", obs)
	}
	stdout, err := base64.StdEncoding.DecodeString(obs.Report.Stdout)
	if obs.ReportErr != nil || err != nil || !obs.Report.TimedOut || string(stdout) != monitorConfigQuorum {
		return fmt.Errorf("supervisor did not report the stuck child as timed out with its full output: %s", obs)
	}
	return nil
}

// monitorQuorumVerifyOverallBound is the explicit wall-clock bound; it is not
// the admission margin against the caller deadline. It bounds both the query
// return and the end of the settlement observations: evidence collected after
// the descendant's intrinsic expiry cannot tell supervisor cleanup from
// natural expiry, so it is rejected.
func monitorQuorumVerifyOverallBound(obs monitorQuorumHangObservation) error {
	if obs.Settled == 0 {
		return fmt.Errorf("settlement observations did not complete: %s", obs)
	}
	if obs.Returned >= monitorQuorumHangOverallBound || obs.Settled >= monitorQuorumHangOverallBound {
		return fmt.Errorf("run or settlement observation exceeded the explicit overall bound %s (settled=%s): %s", monitorQuorumHangOverallBound, obs.Settled, obs)
	}
	return nil
}

// monitorQuorumObserveSettlement runs the direct-child and descendant
// observations and records when they finished. Each error is independent.
func monitorQuorumObserveSettlement(t *testing.T, python string, obs *monitorQuorumHangObservation) error {
	t.Helper()
	err := errors.Join(monitorQuorumVerifyReaped(t, python, obs.PIDPath, false), monitorQuorumVerifyReaped(t, python, obs.DescendantPath, true))
	obs.Settled = time.Since(obs.Started)
	return err
}

// errQuorumProcessAlive reports a recorded process that has not settled.
var errQuorumProcessAlive = errors.New("recorded process still exists")

// monitorQuorumVerifyReaped checks that the process whose PID path records
// has settled. The supervisor must reap the direct child itself, so the
// direct child must already be gone. Only the orphaned descendant gets a
// bounded grace period, and a zombie descendant counts as settled: the group
// kill ended it, and only a reaper that a container may lack removes it. The
// probe reads the zombie state from /proc/<pid>/stat, or from ps where there
// is no /proc.
func monitorQuorumVerifyReaped(t *testing.T, python, path string, descendant bool) error {
	t.Helper()
	pid, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("process did not publish initial activity: %w", err)
	}
	grace, zombieSettles := "0", "0"
	if descendant {
		grace, zombieSettles = "0.5", "1"
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	const probe = `import os,subprocess,sys,time
pid=int(sys.argv[1])
assert pid>0
end=time.monotonic()+float(sys.argv[2])
def zombie():
 if os.path.isdir('/proc/self'):
  try:
   with open('/proc/%d/stat'%pid) as f: return f.read().rsplit(')',1)[1].split()[0]=='Z'
  except FileNotFoundError: return True
 return subprocess.run(['ps','-o','stat=','-p',str(pid)],capture_output=True,text=True).stdout.strip().startswith('Z')
while True:
 try: os.kill(pid,0)
 except ProcessLookupError: print("reaped"); break
 if sys.argv[3]=='1' and zombie(): print("reaped"); break
 if time.monotonic()>=end: print("alive"); break
 time.sleep(0.01)
`
	out, err := exec.CommandContext(ctx, python, "-c", probe, string(pid), grace, zombieSettles).Output()
	if err != nil {
		return fmt.Errorf("probe %s: %w", filepath.Base(path), err)
	}
	switch strings.TrimSpace(string(out)) {
	case "reaped":
		return nil
	case "alive":
		return fmt.Errorf("%s: %w", filepath.Base(path), errQuorumProcessAlive)
	default:
		return fmt.Errorf("unexpected PID probe result: %q", out)
	}
}

func TestMonitorQuorumPythonFullJSONThenHangKillsAndReapsOwnedGroup(t *testing.T) {
	python := installedPython(t)
	obs := runMonitorQuorumHang(t, 0, monitorQuorumOwnedDescendant)
	t.Logf("phases: %s", obs)
	// Each contract is checked independently so one failure does not hide the
	// others, and none is inferred from the returned error.
	if err := monitorQuorumVerifyNoFalseSuccess(obs); err != nil {
		t.Error(err)
	}
	if err := monitorQuorumObserveSettlement(t, python, &obs); err != nil {
		t.Error(err)
	}
	if err := monitorQuorumVerifyOverallBound(obs); err != nil {
		t.Error(err)
	}
}

// With interpreter admission delayed past the caller-relative allowance, the
// query returns after the caller deadline by construction, while the semantic
// contract and the explicit overall bound, the only wall-clock checks, still
// hold.
func TestMonitorQuorumHangControlStartupDelayBreaksOnlyWallClockMargin(t *testing.T) {
	python := installedPython(t)
	obs := runMonitorQuorumHang(t, 700*time.Millisecond, monitorQuorumOwnedDescendant)
	t.Logf("phases: %s", obs)
	if obs.Returned < monitorQuorumHangCaller {
		t.Fatalf("injected delay did not push the return past the caller deadline: %s", obs)
	}
	if err := errors.Join(monitorQuorumVerifyNoFalseSuccess(obs), monitorQuorumObserveSettlement(t, python, &obs),
		monitorQuorumVerifyOverallBound(obs)); err != nil {
		t.Fatalf("delayed admission broke a semantic contract: %v", err)
	}
}

// Negative controls: the verifiers must fail on outcomes they exist to catch.
func TestMonitorQuorumHangVerifiersRejectBrokenOutcomes(t *testing.T) {
	t.Parallel()
	python := installedPython(t)
	good := runMonitorQuorumHang(t, 0, monitorQuorumOwnedDescendant)

	falseSuccess := good
	falseSuccess.Err = nil
	falseSuccess.Status = QuorumStatus{QuorumNames: []string{"a"}}
	if monitorQuorumVerifyNoFalseSuccess(falseSuccess) == nil {
		t.Error("accepted full JSON from a stuck child as success")
	}
	notTimedOut := good
	notTimedOut.Report.TimedOut = false
	if monitorQuorumVerifyNoFalseSuccess(notTimedOut) == nil {
		t.Error("accepted a report that does not show the supervisor timeout")
	}
	if err := monitorQuorumObserveSettlement(t, python, &good); err != nil {
		t.Fatal(err)
	}
	slow := good
	slow.Returned = monitorQuorumHangOverallBound
	if monitorQuorumVerifyOverallBound(slow) == nil {
		t.Error("accepted a run at the explicit overall bound")
	}

	// A live process in place of the recorded child: the direct child is not reaped.
	sleeper := exec.CommandContext(t.Context(), python, "-c", "import time;time.sleep(5)")
	if err := sleeper.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sleeper.Wait() }()
	alivePath := filepath.Join(t.TempDir(), "alive-pid")
	if err := os.WriteFile(alivePath, []byte(strconv.Itoa(sleeper.Process.Pid)), 0o600); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(monitorQuorumVerifyReaped(t, python, alivePath, false), errQuorumProcessAlive) {
		t.Error("accepted a live direct child as reaped")
	}
	_ = sleeper.Process.Kill()

	// A zombie, a process that exited but that no reaper removed, is settled
	// as a descendant but not as the direct child the supervisor must reap.
	// The descendant probe's grace period covers the interpreter's exit.
	exited := exec.CommandContext(t.Context(), python, "-c", "pass")
	if err := exited.Start(); err != nil {
		t.Fatal(err)
	}
	zombiePath := filepath.Join(t.TempDir(), "zombie-pid")
	if err := os.WriteFile(zombiePath, []byte(strconv.Itoa(exited.Process.Pid)), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := monitorQuorumVerifyReaped(t, python, zombiePath, true); err != nil {
		t.Errorf("a zombie descendant was not settled: %v", err)
	}
	if !errors.Is(monitorQuorumVerifyReaped(t, python, zombiePath, false), errQuorumProcessAlive) {
		t.Error("accepted an unreaped direct child as reaped")
	}
	_ = exited.Wait()

	// A descendant that left the owned process group survives the group kill.
	escaped := runMonitorQuorumHang(t, 0, "import os\nos.setsid()\n"+monitorQuorumOwnedDescendant+"open(sys.argv[1]+'.expired','w').close()\n")
	if err := monitorQuorumVerifyReaped(t, python, escaped.DescendantPath, true); !errors.Is(err, errQuorumProcessAlive) {
		t.Fatalf("expected a live escaped descendant, got %v: %s", err, escaped)
	}
	// The same PID must look settled after natural expiry. Only the
	// overall bound rejects this otherwise valid but stale observation.
	deadline := time.Now().Add(8 * time.Second)
	for {
		_, err := os.Stat(escaped.DescendantPath + ".expired")
		if err == nil {
			break
		}
		if !errors.Is(err, os.ErrNotExist) || time.Now().After(deadline) {
			t.Fatalf("waiting for natural expiry: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := monitorQuorumObserveSettlement(t, python, &escaped); err != nil {
		t.Fatal(err)
	}
	if escaped.Returned >= monitorQuorumHangOverallBound || monitorQuorumVerifyOverallBound(escaped) == nil {
		t.Errorf("accepted settlement evidence collected after intrinsic expiry: %s", escaped)
	}
	unobserved := good
	unobserved.Settled = 0
	if monitorQuorumVerifyOverallBound(unobserved) == nil {
		t.Error("accepted a run whose settlement observations never completed")
	}
}

func TestMonitorQuorumPythonSignalsOwnedGroupBeforeReapingSuccessfulChild(t *testing.T) {
	python := installedPython(t)
	descendantPath := filepath.Join(t.TempDir(), "successful-child-descendant")
	// Instrument the actual supervisor's syscalls. The observed child must still
	// be waitable without reaping when its group is signaled, including exit 0.
	const observe = `import os,signal,subprocess
original_killpg=os.killpg; original_wait=subprocess.Popen.wait; signaled=False
def observed_killpg(pid,sig):
 global signaled
 observed=os.waitid(os.P_PID,pid,os.WEXITED|os.WNOHANG|os.WNOWAIT)
 assert observed is not None and observed.si_pid==pid, 'owned child identity was reaped before group cleanup'
 original_killpg(pid,sig)
 signaled=True
def observed_wait(self,*args,**kwargs):
 assert signaled, 'reap preceded owned group signal'
 return original_wait(self,*args,**kwargs)
os.killpg=observed_killpg; subprocess.Popen.wait=observed_wait
`
	const child = `import os,subprocess,sys,time
subprocess.Popen([sys.executable,'-c',sys.argv[3],sys.argv[1]],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
while not os.path.exists(sys.argv[1]) or os.path.getsize(sys.argv[1])==0: time.sleep(0.01)
sys.stdout.write(sys.argv[2]); sys.stdout.flush()
`
	result := monitorQuorumRunPythonScript(t, python, observe+supervised.Script, 4096, 1024, "2", child, descendantPath, monitorConfigQuorum, monitorQuorumOwnedDescendant)
	stdout, err := base64.StdEncoding.DecodeString(result.Stdout)
	if err != nil || string(stdout) != monitorConfigQuorum || result.ExitCode != 0 || result.TimedOut || result.StdoutTruncated || result.StderrTruncated {
		t.Fatalf("safe cleanup changed the completed native observation: %+v, %v", result, err)
	}
	monitorQuorumAssertDescendantStopped(t, python, descendantPath)
}

// supervisorTestEnvironment returns the environment that supervised.Command
// passes to Exec, with the invocation marker moved from the container's
// marker directory into dir.
func supervisorTestEnvironment(opts []tcexec.ProcessOption, dir string) []string {
	processOptions := tcexec.NewProcessOptions(nil)
	for _, opt := range opts {
		opt.Apply(processOptions)
	}
	env := slices.Clone(processOptions.ExecConfig.Env)
	for i, value := range env {
		if marker, ok := strings.CutPrefix(value, supervised.MarkerVariable+"="+supervised.MarkerDir+"/"); ok {
			env[i] = supervised.MarkerVariable + "=" + filepath.Join(dir, marker)
		}
	}
	return env
}

// installedPython returns the host's python3 for the supervisor regressions,
// or skips the test.
func installedPython(t *testing.T) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("POSIX pipes and process groups are unavailable on Windows")
	}
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("local Python supervisor regression requires installed python3; native image validation covers the runtime")
	}
	return python
}
