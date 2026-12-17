// Package supervised runs a command inside a container under a Python
// supervisor that a canceled caller can stop without leaving the command
// behind. The container needs python3.
// Run and its cushion and input variants use an immediate deadline for zero,
// bound both streams and report signals as negative exit codes. RunRoleCommand
// uses zero for no process or stdout limit, keeps all stderr and reports 128+signal.
package supervised

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

const (
	// MarkerVariable passes the supervisor its invocation's marker path, below
	// MarkerDir; see CancelScript.
	MarkerVariable = "TC_SUPERVISED"
	MarkerDir      = "/tmp/tc-supervised"
	// InputVariable gives the supervisor its input limit in bytes and makes
	// it pass its own standard input to the command; see Script.
	InputVariable = "TC_SUPERVISED_INPUT"
	roleTermGrace = "TC_SUPERVISED_TERM_GRACE"
	// deadlineSignalVariable gives the supervisor the signal of
	// WithDeadlineSignal.
	deadlineSignalVariable = "TC_SUPERVISED_DEADLINE_SIGNAL"
	// CancelTimeout bounds one Cancel.
	CancelTimeout = 10 * time.Second
	// ExecCushion is the default reporting allowance for short control reads.
	// Native command execution supplies its separate startup/report allowance.
	ExecCushion = 250 * time.Millisecond
	// LaunchFailedExit is the supervisor's exit code when it could not start
	// the command because of its program: it does not exist, is not
	// executable or is not a program (ENOENT, EACCES, ENOEXEC and the like).
	LaunchFailedExit = 120
	// LaunchUnavailableExit is the supervisor's exit code when it could not
	// start the command for another reason, such as no free process or
	// memory, or a security policy that refused the exec (EPERM).
	LaunchUnavailableExit = 122
	// CleanupFailedExit is the supervisor's exit code when it could not kill
	// and reap the command's group; it then keeps its marker, so that no
	// cancellation is confirmed and the command may still run.
	CleanupFailedExit = 121
	// PythonCapabilityExit means that Python cannot supervise a process group.
	PythonCapabilityExit = 123
)

// Script is the supervisor. It runs its arguments after the three limits
// (stdout bytes, stderr bytes, seconds) as a child in a new process group,
// bounds each output stream, kills only that group at the deadline, and prints
// one JSON envelope. Native stdout stays separate from Ceph's independently
// nonblocking stderr pipe. When it cannot start the command it exits
// LaunchFailedExit or LaunchUnavailableExit without an envelope, and when it
// cannot kill or reap the started command's group it exits CleanupFailedExit
// and keeps its marker.
//
// The supervisor claims its invocation's marker before it starts the child,
// writing the container instance into it, and stops at once if CancelScript
// claimed it first. While the child runs, a cancel marker makes the
// supervisor kill the child's group, which it still owns because the child is
// not yet reaped. Removing the marker after the reap acknowledges the
// cancellation.
//
// On Linux the supervisor is a child subreaper: members of the killed group
// whose parent died become its children, and it reaps them before it
// reports, for at most 200 ms while members remain. It does not wait for a
// descendant that left the group.
//
// The marker record ends with a newline, so that a canceler never takes a
// partly written record for one of another instance.
//
// With a deadline signal (WithDeadlineSignal) and a termination grace, the
// supervisor stops a command that reaches the deadline with that signal in
// place of SIGTERM, keeps reading both streams for the grace or until the
// command ends, kills the group and reads what the group left in the pipes
// for at most 200 ms more, also when a descendant that left the group keeps
// writing into them.
// The command then runs without core files. A cancellation is unchanged.
//
// With InputVariable set to a byte limit, the supervisor gives the command a
// pipe as its standard input. It reads its own standard input as soon as data
// arrives, so that a writer never waits for a command that does not read,
// keeps what the command has not taken yet, and writes it into the pipe as
// the command reads. At the end of its own input it closes the pipe once
// everything is written. When the command closes the pipe or ends, the rest
// is discarded. The envelope then also reports the bytes it received, the
// bytes it wrote into the pipe and whether the command got the end of input.
const Script = `import base64,errno,json,os,select,signal,subprocess,sys,time
` + instanceFunction + `limits=[int(sys.argv[1]),int(sys.argv[2])]; deadline=time.monotonic()+float(sys.argv[3])
if not all(hasattr(os, name) for name in ("waitid","P_PID","WEXITED","WNOHANG","WNOWAIT","killpg","setsid")):
 sys.exit(123)
marker=os.environ["TC_SUPERVISED"]; cancel_marker=marker+".cancel"
term_grace=float(os.environ.get("TC_SUPERVISED_TERM_GRACE","0")); deadline_signal=int(os.environ.get("TC_SUPERVISED_DEADLINE_SIGNAL","0"))
input_limit=int(os.environ.get("TC_SUPERVISED_INPUT","-1")); source_open=input_limit>=0; pending=bytearray(); received=0; delivered=0; input_eof=False; child_in=None
os.makedirs(os.path.dirname(marker),mode=0o700,exist_ok=True)
try: fd=os.open(marker,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
except FileExistsError:
 os.unlink(marker)
 sys.exit(0)
os.write(fd,b"run "+instance()+b"\n"); os.close(fd)
try:
 import ctypes
 ctypes.CDLL(None).prctl(36,1,0,0,0)
except Exception: pass
def reap_descendants(group):
 until=time.monotonic()+0.2
 while True:
  try:
   while os.waitpid(-1,os.WNOHANG)[0]: pass
  except ChildProcessError: return
  try: os.killpg(group,0)
  except OSError: return
  if time.monotonic()>=until: return
  time.sleep(0.005)
output=[bytearray(),bytearray()]; clipped=[False,False]; timed_out=False; group_signaled=False; launched=False; cleaned=False
def close_input(eof):
 global child_in,input_eof
 if child_in is None: return
 try: child_in.close()
 except OSError: pass
 child_in=None; input_eof=eof; pending.clear()
def read_input():
 global source_open,received
 data=os.read(0,32768)
 if not data: source_open=False
 else:
  received+=len(data)
  if child_in is not None: pending.extend(data)
 if not source_open and not pending: close_input(True)
def write_input():
 global delivered
 try: written=os.write(child_in.fileno(),pending)
 except BlockingIOError: return
 except BrokenPipeError:
  close_input(False)
  return
 delivered+=written; del pending[:written]
 if not source_open and not pending: close_input(True)
def pump(streams,timeout):
 readable=list(streams)+([0] if source_open else [])
 ready,writable,_=select.select(readable,[child_in] if child_in is not None and pending else [],[],timeout)
 if writable: write_input()
 if 0 in ready: read_input()
 return [stream for stream in ready if stream!=0]
def child_exited():
 return os.waitid(os.P_PID,p.pid,os.WEXITED|os.WNOHANG|os.WNOWAIT) is not None
def kill_owned_group(graceful=False):
 global group_signaled
 if group_signaled: return
 if graceful and term_grace>0:
  try:
   os.killpg(p.pid,signal.SIGTERM)
   stop=time.monotonic()+term_grace
   while time.monotonic()<stop:
    if child_exited():
     break
    time.sleep(0.01)
  except ProcessLookupError: pass
 try: os.killpg(p.pid,signal.SIGKILL)
 except ProcessLookupError: pass
 group_signaled=True
def take(stream):
 data=os.read(stream.fileno(),32768)
 if not data:
  del streams[stream]
  return
 channel=streams[stream]; room=len(data) if limits[channel]<0 else max(0,limits[channel]-len(output[channel]))
 output[channel].extend(data[:room]); clipped[channel]=clipped[channel] or len(data)>room
def stop_at_deadline():
 if deadline_signal<=0 or term_grace<=0:
  kill_owned_group(graceful=True)
  return
 try: os.killpg(p.pid,deadline_signal)
 except ProcessLookupError: pass
 stop=time.monotonic()+term_grace
 while time.monotonic()<stop and not child_exited():
  if not streams: time.sleep(0.01)
  for stream in (select.select(list(streams),[],[],0.01)[0] if streams else ()): take(stream)
 kill_owned_group()
 # The group is gone. A descendant that left it may keep a pipe open, and
 # may keep writing: read what is there until a fixed time, not until quiet.
 until=time.monotonic()+0.2
 while streams:
  remaining=until-time.monotonic()
  if remaining<=0: break
  ready=select.select(list(streams),[],[],remaining)[0]
  if not ready: break
  for stream in ready: take(stream)
def without_core():
 try:
  import resource
  resource.setrlimit(resource.RLIMIT_CORE,(0,0))
 except Exception: pass
try:
 try: p=subprocess.Popen(sys.argv[4:],stdin=subprocess.PIPE if source_open else None,stdout=subprocess.PIPE,stderr=subprocess.PIPE,start_new_session=True,preexec_fn=without_core if deadline_signal>0 else None)
 except OSError as e: sys.exit(120 if e.errno in (errno.ENOENT,errno.EACCES,errno.ENOEXEC,errno.ENOTDIR,errno.EISDIR,errno.ELOOP,errno.ENAMETOOLONG) else 122)
 launched=True
 if source_open:
  child_in=p.stdin; os.set_blocking(child_in.fileno(),False)
 streams={p.stdout:0,p.stderr:1}
 try:
  while streams:
   remaining=deadline-time.monotonic()
   if remaining<=0:
    timed_out=True
    stop_at_deadline()
    break
   if os.path.exists(cancel_marker):
    kill_owned_group(graceful=True)
    break
   for stream in (pump(streams,min(remaining,0.1)) if input_limit>=0 else select.select(list(streams),[],[],min(remaining,0.1))[0]): take(stream)
  # Observe exit without releasing the child's PID/PGID identity. Reaping or
  # Popen.poll() before group cleanup could signal a subsequently reused group.
  while not group_signaled:
   remaining=deadline-time.monotonic()
   if remaining<=0:
    timed_out=True
    stop_at_deadline()
    break
   if os.path.exists(cancel_marker):
    kill_owned_group(graceful=True)
    break
   if child_exited():
    break
   if input_limit>=0: pump((),min(remaining,0.01))
   else: time.sleep(min(remaining,0.01))
  kill_owned_group()
  code=p.wait()
 finally:
  kill_owned_group()
  p.wait()
  reap_descendants(p.pid)
  cleaned=True
  close_input(False)
  p.stdout.close()
  p.stderr.close()
finally:
 if launched and not cleaned: os._exit(121)
 for path in (marker,cancel_marker):
  try: os.unlink(path)
  except FileNotFoundError: pass
report={'schema_version':1,'stdout':base64.b64encode(output[0]).decode(),'stderr':base64.b64encode(output[1]).decode(),'exit_code':code,'timed_out':timed_out,'stdout_truncated':clipped[0],'stderr_truncated':clipped[1]}
if input_limit>=0: report.update(input_received=received,input_delivered=delivered,input_eof=input_eof)
print(json.dumps(report))
`

// instanceFunction defines instance(), which identifies the running container
// instance by the host's boot ID and the start time of the container's PID 1.
// A restart starts a new PID 1, and every process of the old instance has
// ended. It returns b"" when /proc does not tell.
const instanceFunction = `def instance():
 try:
  with open("/proc/sys/kernel/random/boot_id","rb") as f: boot=f.read().strip()
  with open("/proc/1/stat","rb") as f: stat=f.read()
  return boot+b"/"+stat[stat.rindex(b")")+2:].split()[19]
 except (OSError,ValueError,IndexError): return b""
`

// NotStoppedError reports an invocation that Command could not confirm as
// stopped after Exec ended early: its command may still run in the container.
// A later Cancel with Marker that succeeds confirms that it no longer can.
type NotStoppedError struct {
	Marker string
	Err    error
}

func (e *NotStoppedError) Error() string { return e.Err.Error() }

func (e *NotStoppedError) Unwrap() error { return e.Err }

// ExitError reports a supervisor that exited without a report. Code 126 or
// 127 means that the container could not run python3, and LaunchFailedExit
// or LaunchUnavailableExit that the supervisor could not start the command,
// because of its program or for another reason. A code above 128 means
// that a signal killed the supervisor before its cleanup, and
// CleanupFailedExit that its cleanup failed; then its command may still run,
// and Cancel with Marker can confirm that only after the container restarted.
type ExitError struct {
	Label     string
	Code      int
	Oversized bool
	Marker    string
}

func (e *ExitError) Error() string {
	return fmt.Sprintf("%s supervisor failed: exit=%d oversized=%t", e.Label, e.Code, e.Oversized)
}

// Unconfirmed returns the marker of the invocation whose end err leaves
// unconfirmed: Cancel could not stop it, or a signal killed its supervisor
// before its cleanup. Cancel with the marker confirms it later.
func Unconfirmed(err error) (string, bool) {
	var notStopped *NotStoppedError
	if errors.As(err, &notStopped) {
		return notStopped.Marker, true
	}
	var exit *ExitError
	if errors.As(err, &exit) && unconfirmedExit(exit.Code) {
		return exit.Marker, true
	}
	return "", false
}

// unconfirmedExit reports a supervisor exit after which its command may
// still run: a signal killed the supervisor before its cleanup (a negative
// code, or one above 128), or its cleanup failed (CleanupFailedExit).
func unconfirmedExit(code int) bool {
	return code < 0 || code > 128 || code == CleanupFailedExit
}

// interpreterMissing reports the exit of a shell that could not find or
// execute python3, which therefore never started the supervisor.
func interpreterMissing(code int) bool { return code == 126 || code == 127 }

// BackendError is an error of Docker or of a container implementation during
// Op. Its text holds the cause's text, which this package does not control.
type BackendError struct {
	Op  string
	Err error
}

func (e *BackendError) Error() string { return e.Op + ": " + e.Err.Error() }

func (e *BackendError) Unwrap() error { return e.Err }

// Result is the complete output of one supervised command.
type Result struct {
	Stdout, Stderr []byte
	ExitCode       int
}

// Report is the supervisor's complete report of one run.
type Report struct {
	Stdout, Stderr []byte
	ExitCode       int
	// TimedOut means that the supervisor killed the command's process group
	// at its deadline; the output is what the command wrote until then.
	TimedOut bool
	// StdoutTruncated and StderrTruncated mean that a stream exceeded its
	// limit; the output holds its first limit bytes.
	StdoutTruncated, StderrTruncated bool
	// InputWritten, InputDelivered and InputEOF describe the input of a
	// RunInputWithExecCushion call: the bytes written to the supervisor, the bytes that it
	// wrote into the command's standard input, and whether the command got
	// the end of input after all of them.
	InputWritten, InputDelivered int64
	InputEOF                     bool
}

// ProcessTimeoutError records a complete report of the native process timing
// out. Docker exec or report failures do not produce this error.
type ProcessTimeoutError struct {
	Label    string
	ExitCode int
}

func (e *ProcessTimeoutError) Error() string {
	return fmt.Sprintf("%s process timed out: %v", e.Label, context.DeadlineExceeded)
}

func (e *ProcessTimeoutError) Unwrap() error { return context.DeadlineExceeded }

// Command runs argv like Run and returns its result only for a run that
// completed within its deadline and output limits; a timed-out or truncated
// run is an error. A nonzero exit is returned in the result.
func Command(ctx context.Context, ctr testcontainers.Container, label string, processLimit time.Duration, stdoutLimit, stderrLimit int, argv ...string) (Result, error) {
	report, err := Run(ctx, ctr, label, processLimit, stdoutLimit, stderrLimit, argv...)
	if err != nil {
		return Result{}, err
	}
	if report.TimedOut {
		return Result{}, &ProcessTimeoutError{Label: label, ExitCode: report.ExitCode}
	}
	if report.StdoutTruncated || report.StderrTruncated {
		return Result{}, fmt.Errorf("%s process output was truncated", label)
	}
	return Result{Stdout: report.Stdout, Stderr: report.Stderr, ExitCode: report.ExitCode}, nil
}

// Run runs argv in ctr under Script, which kills the command's process group
// at its deadline and bounds each output stream. The deadline is
// processLimit, shortened to the caller's deadline. When Exec ends before the
// supervisor does, which includes a manual cancellation, Cancel stops this
// invocation inside the container before Run returns, whether its supervisor
// is running or is yet to start; when Cancel fails, the error holds a
// NotStoppedError. label names the command in errors. Run returns the
// supervisor's report, also for a run that timed out or was truncated, and an
// error when it has no complete report or the attempt ends before decoding
// finishes, even if the full envelope arrived. Zero duration expires immediately.
// Both output limits are byte bounds. Signals are negative exit codes.
func Run(ctx context.Context, ctr testcontainers.Container, label string, processLimit time.Duration, stdoutLimit, stderrLimit int, argv ...string) (Report, error) {
	return RunWithExecCushion(ctx, ctr, label, processLimit, ExecCushion, stdoutLimit, stderrLimit, argv...)
}

// RunWithExecCushion runs like Run with a separate allowance for Docker exec
// startup, interpreter initialization and returning the timeout report. It
// does not lengthen processLimit or a shorter caller deadline. Control reads
// keep Run's small default so their enclosing retry budgets remain available.
// As in Run, zero duration expires immediately and signals give negative exits.
func RunWithExecCushion(ctx context.Context, ctr testcontainers.Container, label string, processLimit, execCushion time.Duration, stdoutLimit, stderrLimit int, argv ...string) (Report, error) {
	return runBounded(ctx, ctr, label, processLimit, execCushion, stdoutLimit, stderrLimit, nil, argv...)
}

func runBounded(ctx context.Context, ctr testcontainers.Container, label string, processLimit, execCushion time.Duration, stdoutLimit, stderrLimit int, input *inputDelivery, argv ...string) (Report, error) {
	if err := ctx.Err(); err != nil {
		return Report{}, err
	}
	if ctr == nil {
		return Report{}, errors.New("ceph control container is unavailable")
	}
	if execCushion <= 0 {
		return Report{}, errors.New("exec cushion must be positive")
	}
	if input != nil && (input.Limit <= 0 || input.Writes == nil || input.Closed == nil || input.Finished == nil) {
		return Report{}, fmt.Errorf("%s input is incomplete", label)
	}
	attempt, cancel, seconds, err := attemptSeconds(ctx, processLimit, execCushion)
	if err != nil {
		return Report{}, err
	}
	defer cancel()
	return run(ctx, attempt, ctr, label, seconds, stdoutLimit, stderrLimit, false, input, argv...)
}

// attemptSeconds bounds one supervised attempt at processLimit plus
// execCushion and returns the supervisor's own limit, in seconds, inside it.
// The child expires first, leaving time to kill and reap it and return its
// envelope; WithTimeout also preserves an earlier caller deadline without
// extending it. A deadline that leaves no time for the command is
// context.DeadlineExceeded.
func attemptSeconds(ctx context.Context, processLimit, execCushion time.Duration) (context.Context, context.CancelFunc, string, error) {
	attempt, cancel := context.WithTimeout(ctx, processLimit+execCushion)
	deadline, _ := attempt.Deadline()
	remaining := time.Until(deadline)
	cushion := min(execCushion, remaining/4)
	seconds := min(processLimit, remaining-cushion).Seconds()
	if seconds <= 0 {
		cancel()
		return nil, nil, "", context.DeadlineExceeded
	}
	return attempt, cancel, strconv.FormatFloat(seconds, 'f', 9, 64), nil
}

// RunRoleCommand supervises a command in its feature's role container. A zero
// limit leaves the process deadline to ctx. A zero stdout limit retains all
// stdout, and all stderr is retained. Signal exits are reported as 128+signal.
func RunRoleCommand(ctx context.Context, ctr testcontainers.Container, label string, limit, stdoutLimit int, argv ...string) (Report, error) {
	if err := ctx.Err(); err != nil {
		return Report{}, err
	}
	if ctr == nil {
		return Report{}, errors.New(label + " container is unavailable")
	}
	seconds := "inf"
	if limit > 0 {
		seconds = strconv.Itoa(limit)
	}
	if stdoutLimit == 0 {
		stdoutLimit = -1
	}
	report, err := run(ctx, ctx, ctr, label, seconds, stdoutLimit, -1, true, nil, argv...)
	if report.ExitCode < 0 {
		report.ExitCode = 128 - report.ExitCode
	}
	return report, err
}

type deadlineSignalKey struct{}

// WithDeadlineSignal makes a RunRoleCommand under the returned context stop a
// command that reaches the supervisor's own limit with signal in place of
// SIGTERM, and return what the command wrote while it handled the signal in
// the report's streams. A program whose handler of that signal reports where
// it was, as Ceph's does for SIGABRT, thereby says where it was stuck. The
// command runs without core files. A stop for another reason is unchanged.
func WithDeadlineSignal(ctx context.Context, signal int) context.Context {
	return context.WithValue(ctx, deadlineSignalKey{}, signal)
}

// MissingPython reports a missing interpreter or required Linux process API.
func MissingPython(err error) bool {
	var exit *ExitError
	return errors.As(err, &exit) && (interpreterMissing(exit.Code) || exit.Code == PythonCapabilityExit)
}

func run(ctx, attempt context.Context, ctr testcontainers.Container, label, seconds string, stdoutLimit, stderrLimit int, confirm bool, input *inputDelivery, argv ...string) (_ Report, err error) {
	command := append([]string{"python3", "-c", Script, strconv.Itoa(stdoutLimit), strconv.Itoa(stderrLimit), seconds}, argv...)
	marker := MarkerDir + "/" + uuid.NewString()
	// Until the transport returns an exit, even a failed attach may have
	// started a command. Role calls also confirm a lost or invalid report.
	exited := false
	defer func() {
		if err == nil || (exited && !confirm) {
			return
		}
		if exited {
			// A signal or cleanup failure is settled by the invocation owner.
			if _, pending := Unconfirmed(err); pending || MissingPython(err) {
				return
			}
			var exit *ExitError
			if errors.As(err, &exit) && (exit.Code == LaunchFailedExit || exit.Code == LaunchUnavailableExit) {
				return
			}
		}
		if cancelErr := Cancel(ctx, ctr, label, marker); cancelErr != nil {
			err = errors.Join(err, &NotStoppedError{Marker: marker, Err: cancelErr})
		}
	}()
	env := []string{MarkerVariable + "=" + marker}
	if confirm {
		env = append(env, roleTermGrace+"=2")
		if signal, ok := ctx.Value(deadlineSignalKey{}).(int); ok && signal > 0 {
			env = append(env, deadlineSignalVariable+"="+strconv.Itoa(signal))
		}
	}
	var code int
	var reader io.Reader
	var outcome *inputOutcome
	if input != nil {
		env = append(env, InputVariable+"="+strconv.FormatInt(input.Limit, 10))
		code, reader, outcome, err = input.attach(attempt, ctr, label, marker, command, env, stdoutLimit, stderrLimit)
	} else {
		code, reader, err = ctr.Exec(attempt, command, tcexec.Multiplexed(), tcexec.WithEnv(env))
		if err != nil {
			err = &BackendError{Op: "exec " + label + " supervisor", Err: err}
		}
	}
	if err != nil {
		return Report{}, err
	}
	exited = true
	// A signal killed the supervisor, or its cleanup failed, so its command
	// may still run, whatever happened to attempt meanwhile.
	if unconfirmedExit(code) {
		return Report{}, errors.Join(&ExitError{Label: label, Code: code, Marker: marker}, attempt.Err())
	}
	if err := attempt.Err(); err != nil {
		return Report{}, err
	}
	if reader == nil {
		if code != 0 {
			return Report{}, &ExitError{Label: label, Code: code, Marker: marker}
		}
		return Report{}, fmt.Errorf("%s supervisor returned no output", label)
	}
	if closer, ok := reader.(io.Closer); ok {
		defer func() { _ = closer.Close() }()
	}
	// Both streams are bounded inside the container before Testcontainers buffers.
	if stdoutLimit >= 0 && stderrLimit >= 0 {
		reader = io.LimitReader(reader, int64(envelopeLimit(stdoutLimit, stderrLimit))+1)
	}
	data, err := io.ReadAll(reader)
	if ctxErr := attempt.Err(); ctxErr != nil {
		return Report{}, ctxErr
	}
	if err != nil {
		return Report{}, &BackendError{Op: "read " + label + " supervisor", Err: err}
	}
	return parseReport(attempt, label, marker, code, data, stdoutLimit, stderrLimit, outcome)
}

// envelopeLimit bounds the supervisor's envelope: both streams in base64 and
// the fields around them.
func envelopeLimit(stdoutLimit, stderrLimit int) int { return (stdoutLimit+stderrLimit)*2 + 4096 }

// inputOutcome is what RunInputWithExecCushion knows of an input before the report.
type inputOutcome struct {
	written int64
	closed  bool
}

// parseReport turns the output of a supervisor that exited with code into
// its report. input is set for a RunInputWithExecCushion call, whose envelope must account
// for the input.
func parseReport(attempt context.Context, label, marker string, code int, data []byte, stdoutLimit, stderrLimit int, input *inputOutcome) (Report, error) {
	oversized := stdoutLimit >= 0 && stderrLimit >= 0 && len(data) > envelopeLimit(stdoutLimit, stderrLimit)
	if oversized || code != 0 {
		return Report{}, &ExitError{Label: label, Code: code, Oversized: oversized, Marker: marker}
	}
	var envelope struct {
		SchemaVersion   *int    `json:"schema_version"`
		Stdout          *string `json:"stdout"`
		Stderr          *string `json:"stderr"`
		ExitCode        *int    `json:"exit_code"`
		TimedOut        *bool   `json:"timed_out"`
		StdoutTruncated *bool   `json:"stdout_truncated"`
		StderrTruncated *bool   `json:"stderr_truncated"`
		InputReceived   *int64  `json:"input_received"`
		InputDelivered  *int64  `json:"input_delivered"`
		InputEOF        *bool   `json:"input_eof"`
	}
	if err := json.Unmarshal(data, &envelope); err != nil || envelope.SchemaVersion == nil || *envelope.SchemaVersion != 1 || envelope.Stdout == nil || envelope.Stderr == nil || envelope.ExitCode == nil || envelope.TimedOut == nil || envelope.StdoutTruncated == nil || envelope.StderrTruncated == nil {
		return Report{}, fmt.Errorf("invalid %s supervisor protocol", label)
	}
	// The supervisor cannot have received more than was written, nor written
	// more into the pipe than it received, and only a closed input ends.
	inputFields := envelope.InputReceived != nil || envelope.InputDelivered != nil || envelope.InputEOF != nil
	if input == nil && inputFields || input != nil && (envelope.InputReceived == nil || envelope.InputDelivered == nil || envelope.InputEOF == nil ||
		*envelope.InputReceived < 0 || *envelope.InputReceived > input.written || *envelope.InputDelivered < 0 || *envelope.InputDelivered > *envelope.InputReceived ||
		*envelope.InputEOF && (!input.closed || *envelope.InputDelivered != input.written)) {
		return Report{}, fmt.Errorf("invalid %s supervisor input protocol", label)
	}
	stdout, stdoutErr := base64.StdEncoding.DecodeString(*envelope.Stdout)
	stderr, stderrErr := base64.StdEncoding.DecodeString(*envelope.Stderr)
	if stdoutErr != nil || stderrErr != nil {
		return Report{}, fmt.Errorf("invalid %s supervisor encoding", label)
	}
	if err := attempt.Err(); err != nil {
		return Report{}, err
	}
	report := Report{Stdout: stdout, Stderr: stderr, ExitCode: *envelope.ExitCode, TimedOut: *envelope.TimedOut,
		StdoutTruncated: *envelope.StdoutTruncated || stdoutLimit >= 0 && len(stdout) > stdoutLimit, StderrTruncated: *envelope.StderrTruncated || stderrLimit >= 0 && len(stderr) > stderrLimit}
	if stdoutLimit >= 0 && len(report.Stdout) > stdoutLimit {
		report.Stdout = report.Stdout[:stdoutLimit]
	}
	if stderrLimit >= 0 && len(report.Stderr) > stderrLimit {
		report.Stderr = report.Stderr[:stderrLimit]
	}
	if input != nil {
		report.InputWritten, report.InputDelivered, report.InputEOF = input.written, *envelope.InputDelivered, *envelope.InputEOF
	}
	return report, nil
}

// CancelScript cancels one invocation through its marker and
// signals no process itself. If it claims the marker first, the supervisor has
// yet to start, and if Docker starts it later it finds the claim, removes it and
// starts nothing. A marker that holds its own claim, or that a supervisor of an
// earlier container instance wrote, needs nothing more: that supervisor and
// its command ended with their instance, and the file still blocks a late
// start. Otherwise it writes the cancel marker and waits until the
// supervisor removes the marker, which it does only after killing and reaping
// its child's group, or after its child ended on its own. A claim made after
// the supervisor finished stays as a small file in MarkerDir.
const CancelScript = `import os,sys,time
` + instanceFunction + `marker=sys.argv[1]; cancel_marker=marker+".cancel"; deadline=time.monotonic()+float(sys.argv[2])
os.makedirs(os.path.dirname(marker),mode=0o700,exist_ok=True)
try:
 fd=os.open(marker,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
 os.write(fd,b"claim"); os.close(fd)
 sys.exit(0)
except FileExistsError: pass
try:
 with open(marker,"rb") as f: owner=f.read()
except FileNotFoundError: sys.exit(0)
current=instance()
recorded=owner[4:-1] if owner.startswith(b"run ") and owner.endswith(b"\n") else b""
if owner==b"claim" or (recorded and current and recorded!=current): sys.exit(0)
os.close(os.open(cancel_marker,os.O_CREAT|os.O_WRONLY,0o600))
while os.path.exists(marker):
 if time.monotonic()>deadline: sys.exit(3)
 time.sleep(0.01)
try: os.unlink(cancel_marker)
except FileNotFoundError: pass
`

// Cancel stops the invocation that owns marker in ctr and returns once it can
// no longer run its command. It uses its own bounded context, because the
// caller's may have ended.
func Cancel(ctx context.Context, ctr testcontainers.Container, label, marker string) error {
	cancelCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), CancelTimeout)
	defer cancel()
	limit := strconv.FormatFloat((CancelTimeout / 2).Seconds(), 'f', -1, 64)
	code, reader, err := ctr.Exec(cancelCtx, []string{"python3", "-c", CancelScript, marker, limit}, tcexec.Multiplexed())
	if err == nil && reader != nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(reader, 1<<16))
	}
	if err != nil {
		return &BackendError{Op: "cancel " + label + " command", Err: err}
	}
	if code != 0 {
		return fmt.Errorf("cancel %s command: canceler exited %d", label, code)
	}
	return nil
}
