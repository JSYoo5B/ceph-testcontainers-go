package harness

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/google/uuid"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
)

const (
	// ShellMarkerDir holds the markers of ShellScript invocations.
	ShellMarkerDir = "/tmp/tc-supervised-sh"
	// ShellStopGrace is how long, in seconds, ShellScript waits after SIGTERM
	// before it sends SIGKILL.
	ShellStopGrace = 2
	// shellCancelWait is how long, in seconds, ShellCancelScript waits for the
	// supervisor to acknowledge: a second to notice the cancel marker, the
	// grace and a second to notice the acknowledgment, with room to spare
	// within supervised.CancelTimeout.
	shellCancelWait = 8
	// ShellEndPrefix starts the supervisor trailer's last line, which
	// carries the invocation marker, command exit status and deadline flag; RunShell removes it.
	ShellEndPrefix = "tc-supervised-sh: end "
)

// ShellScript is a supervisor for containers that have a POSIX shell but no
// python3, such as journal diagnostic images: it needs only sh, its kill builtin,
// sleep, cat, awk, mkdir and rm, and a writable /tmp. Its arguments are the
// invocation's marker, a limit in seconds (0 for none), the stop grace in
// seconds and the command.
//
// It follows supervised.Script's marker protocol. It claims the marker
// before it starts the command, writing the container instance into it, and
// starts nothing if ShellCancelScript claimed it first. A watcher stops the command, with
// SIGTERM and SIGKILL after the grace, when a cancel marker appears or the
// limit passes; it holds none of the exec's streams, so a command that ends
// returns at once. Removing the marker after the command was reaped
// acknowledges a cancellation. The command is stopped by its PID: dash gives a
// background job no process group of its own without a terminal, so a
// command that starts processes of its own may leave them behind.
//
// The parent shell can report a signaled job even between commands. Save
// stderr on fd 3 for the command and trailer, and silence the parent before
// starting either job. Close the saved descriptor in both jobs so the
// watcher and its sleep cannot keep the exec stream open.
//
// Its trailer is a separating newline, ShellEndPrefix, the command's exit
// status and an explicit deadline flag, bound to the invocation marker. RunShell removes exactly that trailer
// so native stderr bytes cannot supply the deadline flag.
const ShellScript = `marker=$1 limit=$2 grace=$3
shift 3
mkdir -p "${marker%/*}" 2>/dev/null
instance=$(cat /proc/sys/kernel/random/boot_id 2>/dev/null)/$(awk '{sub(/.*\) /, ""); print $20}' /proc/1/stat 2>/dev/null)
if ! (set -C; echo "run $instance" > "$marker") 2>/dev/null; then
    rm -f "$marker"
    exit 0
fi
exec 3>&2 2>/dev/null
"$@" 2>&3 3>&- &
pid=$!
(
    waited=0
    while kill -0 "$pid" 2>/dev/null; do
        [ -e "$marker.cancel" ] && break
        if [ "$limit" -gt 0 ] && [ "$waited" -ge "$limit" ]; then
            : > "$marker.deadline"
            break
        fi
        sleep 1
        waited=$((waited + 1))
    done
    if kill -TERM "$pid" 2>/dev/null; then
        waited=0
        while [ "$waited" -lt "$grace" ] && kill -0 "$pid" 2>/dev/null; do
            sleep 1
            waited=$((waited + 1))
        done
        kill -KILL "$pid" 2>/dev/null
    fi
) </dev/null >/dev/null 2>&1 3>&- &
watcher=$!
wait "$pid"
code=$?
kill "$watcher"
wait "$watcher"
stopped=0
[ -e "$marker.deadline" ] && stopped=1
rm -f "$marker.deadline" "$marker"
printf '\n` + ShellEndPrefix + `%s %s %s\n' "$marker" "$code" "$stopped" >&3
exit "$code"
`

// ShellCancelScript cancels one ShellScript invocation through its marker,
// as supervised.CancelScript does for supervised.Script: it claims a marker
// that does not exist, confirms one of its own claim or of an earlier
// container instance, and otherwise writes the cancel marker and waits until
// the supervisor removes the marker. It exits 3 when that does not happen within its wait.
const ShellCancelScript = `marker=$1 wait=$2
mkdir -p "${marker%/*}" 2>/dev/null
(set -C; echo claim > "$marker") 2>/dev/null && exit 0
record=$(cat "$marker" 2>/dev/null) || exit 0
[ "$record" = claim ] && exit 0
instance=$(cat /proc/sys/kernel/random/boot_id 2>/dev/null)/$(awk '{sub(/.*\) /, ""); print $20}' /proc/1/stat 2>/dev/null)
known() { case $1 in "" | /* | */) return 1 ;; esac; }
case $record in
"run "*)
    recorded=${record#run }
    known "$recorded" && known "$instance" && [ "$recorded" != "$instance" ] && exit 0
    ;;
esac
: > "$marker.cancel"
waited=0
while [ -e "$marker" ]; do
    [ "$waited" -ge "$wait" ] && exit 3
    sleep 1
    waited=$((waited + 1))
done
rm -f "$marker.cancel"
`

// ShellReport is the outcome of one RunShell that the supervisor finished.
type ShellReport struct {
	Stdout, Stderr []byte
	ExitCode       int
	// Stopped means that the limit passed and the supervisor stopped the
	// command.
	Stopped bool
	// StdoutTruncated means that the command wrote more than the stdout limit
	// of RunShellLimited: Stdout holds only its first bytes, and the rest was
	// discarded as it arrived.
	StdoutTruncated bool
}

// RunShell runs argv in ctr under ShellScript with a limit in seconds (0 for
// none). When the call ends before the supervisor reports, because ctx ended
// or the exec failed, CancelShell stops the invocation inside the container
// before RunShell returns, also when Docker starts it only later; when that
// fails, the error holds a supervised.NotStoppedError, and a later
// CancelShell with its marker can confirm the stop. label names the command in errors.
func RunShell(ctx context.Context, ctr testcontainers.Container, label string, limit int, argv ...string) (ShellReport, error) {
	return RunShellLimited(ctx, ctr, label, limit, 0, argv...)
}

// RunShellLimited runs argv as RunShell does and keeps at most stdoutLimit
// bytes of its standard output (0 for all). Later output is still read from
// the exec stream, so that the supervisor's report arrives, but it is
// discarded and the report is marked StdoutTruncated; it bounds what the
// caller holds, not how long the command runs.
func RunShellLimited(ctx context.Context, ctr testcontainers.Container, label string, limit, stdoutLimit int, argv ...string) (ShellReport, error) {
	if err := ctx.Err(); err != nil {
		return ShellReport{}, err
	}
	if ctr == nil {
		return ShellReport{}, errors.New(label + " container is unavailable")
	}
	marker := ShellMarkerDir + "/" + uuid.NewString()
	command := append([]string{"sh", "-c", ShellScript, "sh", marker, strconv.Itoa(max(limit, 0)), strconv.Itoa(ShellStopGrace)}, argv...)
	code, reader, err := ctr.Exec(ctx, command)
	var stderr bytes.Buffer
	stdout := &prefixBuffer{limit: max(stdoutLimit, 0)}
	if err != nil {
		err = &supervised.BackendError{Op: "exec " + label + " supervisor", Err: err}
	} else if reader != nil {
		if _, copyErr := stdcopy.StdCopy(stdout, &stderr, reader); copyErr != nil {
			err = &supervised.BackendError{Op: "read " + label + " supervisor", Err: copyErr}
		}
	}
	end, stopped := -1, false
	if err == nil {
		end, stopped = shellEnd(&stderr, marker)
	}
	if err == nil && ctx.Err() == nil && end == code {
		report := ShellReport{Stdout: stdout.Bytes(), ExitCode: code, StdoutTruncated: stdout.truncated}
		report.Stderr, report.Stopped = stderr.Bytes(), stopped
		return report, nil
	}
	// The supervisor did not report: the exec may still run, or start later,
	// or a signal killed the supervisor and left the command.
	if err == nil {
		err = ctx.Err()
	}
	if err == nil {
		err = fmt.Errorf("%s supervisor ended without its report: exit=%d", label, code)
	}
	if cancelErr := CancelShell(ctx, ctr, label, marker); cancelErr != nil {
		return ShellReport{}, &supervised.NotStoppedError{Marker: marker, Err: errors.Join(err, cancelErr)}
	}
	return ShellReport{}, err
}

// prefixBuffer keeps the first limit bytes written to it (all when limit is
// 0) and records whether it discarded any.
type prefixBuffer struct {
	bytes.Buffer
	limit     int
	truncated bool
}

func (b *prefixBuffer) Write(p []byte) (int, error) {
	if b.limit > 0 {
		if room := b.limit - b.Len(); len(p) > room {
			b.truncated = true
			b.Buffer.Write(p[:max(room, 0)])
			return len(p), nil
		}
	}
	return b.Buffer.Write(p)
}

// shellEnd removes the supervisor trailer and returns its status and deadline
// flag. A missing or malformed trailer returns -1 and leaves stderr intact.
func shellEnd(stderr *bytes.Buffer, marker string) (int, bool) {
	data := stderr.Bytes()
	if !bytes.HasSuffix(data, []byte("\n")) {
		return -1, false
	}
	start := bytes.LastIndexByte(data[:len(data)-1], '\n')
	if start < 0 {
		return -1, false
	}
	line := string(data[start+1 : len(data)-1])
	status, ok := strings.CutPrefix(line, ShellEndPrefix+marker+" ")
	if !ok {
		return -1, false
	}
	fields := strings.Split(status, " ")
	if len(fields) != 2 || (fields[1] != "0" && fields[1] != "1") {
		return -1, false
	}
	code, err := strconv.Atoi(fields[0])
	if err != nil || code < 0 {
		return -1, false
	}
	stderr.Truncate(start)
	return code, fields[1] == "1"
}

// CancelShell stops the ShellScript invocation that owns marker in ctr and
// returns once it can no longer run its command. It uses its own bounded
// context, because the caller's may have ended.
func CancelShell(ctx context.Context, ctr testcontainers.Container, label, marker string) error {
	cancelCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), supervised.CancelTimeout)
	defer cancel()
	code, reader, err := ctr.Exec(cancelCtx, []string{"sh", "-c", ShellCancelScript, "sh", marker, strconv.Itoa(shellCancelWait)})
	if err == nil && reader != nil {
		_, _ = stdcopy.StdCopy(io.Discard, io.Discard, reader)
	}
	if err != nil {
		return &supervised.BackendError{Op: "cancel " + label + " command", Err: err}
	}
	if code != 0 {
		return fmt.Errorf("cancel %s command: canceler exited %d", label, code)
	}
	return nil
}
