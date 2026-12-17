package harness

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// runShellScript runs script with the host's sh, as a container's sh runs it.
func runShellScript(t *testing.T, script string, args ...string) (int, string, string, time.Duration) {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("POSIX sh is unavailable on Windows")
	}
	var stdout, stderr bytes.Buffer
	cmd := exec.Command("sh", append([]string{"-c", script, "sh"}, args...)...)
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	started := time.Now()
	err := cmd.Run()
	var exit *exec.ExitError
	code := 0
	if errors.As(err, &exit) {
		code = exit.ExitCode()
	} else if err != nil {
		t.Fatal(err)
	}
	return code, stdout.String(), stderr.String(), time.Since(started)
}

// recordedCommand returns a command of one process that records its PID in
// a file and then runs body, and a function that returns that PID once it
// was recorded. The supervisor reaps the command, so a PID that signal 0
// does not reach has ended; images such as Debian's have no ps.
func recordedCommand(t *testing.T, body string) ([]string, func() int) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "pid")
	command := []string{"sh", "-c", "echo $$ > " + file + ".tmp && mv " + file + ".tmp " + file + "; " + body}
	return command, func() int {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
			if data, err := os.ReadFile(file); err == nil {
				if pid, err := strconv.Atoi(strings.TrimSpace(string(data))); err == nil {
					return pid
				}
			}
		}
		t.Fatal("the command did not start")
		return 0
	}
}

func processRunning(pid int) bool { return syscall.Kill(pid, 0) == nil }

func TestShellScript(t *testing.T) {
	marker := func(t *testing.T) string { return filepath.Join(t.TempDir(), "markers", "m") }
	t.Run("a command that ends keeps its output and status", func(t *testing.T) {
		m := marker(t)
		code, stdout, stderr, took := runShellScript(t, ShellScript, m, "5", "2", "sh", "-c", "echo native; echo detail >&2; exit 3")
		if code != 3 || stdout != "native\n" || stderr != "detail\n\n"+ShellEndPrefix+m+" 3 0\n" || took > 3*time.Second {
			t.Fatalf("code %d stdout %q stderr %q in %s", code, stdout, stderr, took)
		}
		if _, err := os.Stat(m); !os.IsNotExist(err) {
			t.Fatal("the supervisor kept its marker")
		}
	})
	t.Run("watcher diagnostics stay out of native stderr", func(t *testing.T) {
		// A shell can report the signaled job between commands, outside
		// wait's redirection. Emit that diagnostic without racing the watcher.
		const diagnostic = "Terminated: 15"
		script := strings.Replace(ShellScript, "\nstopped=0", "\necho '"+diagnostic+"' >&2\nstopped=0", 1)
		if script == ShellScript {
			t.Fatal("failed to inject the parent shell diagnostic")
		}
		m := marker(t)
		code, stdout, stderr, _ := runShellScript(t, script, m, "5", "2", "sh", "-c",
			`printf native; printf '%s' "$1" >&2; exit 3`, "sh", diagnostic)
		if code != 3 || stdout != "native" || stderr != diagnostic+"\n"+ShellEndPrefix+m+" 3 0\n" {
			t.Fatalf("code %d stdout %q stderr %q", code, stdout, stderr)
		}
	})
	t.Run("no limit", func(t *testing.T) {
		if code, stdout, _, _ := runShellScript(t, ShellScript, marker(t), "0", "2", "sh", "-c", "sleep 1; echo done"); code != 0 || stdout != "done\n" {
			t.Fatalf("code %d stdout %q", code, stdout)
		}
	})
	t.Run("a command that runs too long is stopped", func(t *testing.T) {
		command, pid := recordedCommand(t, "exec sleep 30")
		m := marker(t)
		code, _, stderr, took := runShellScript(t, ShellScript, append([]string{m, "1", "2"}, command...)...)
		if code != 143 || stderr != "\n"+ShellEndPrefix+m+" 143 1\n" || took > 5*time.Second {
			t.Fatalf("code %d stderr %q in %s", code, stderr, took)
		}
		if processRunning(pid()) {
			t.Fatal("the stopped command still runs")
		}
	})
	t.Run("a command that ignores SIGTERM is killed after the grace", func(t *testing.T) {
		command, pid := recordedCommand(t, `trap "" TERM; while :; do :; done`)
		m := marker(t)
		code, _, stderr, took := runShellScript(t, ShellScript, append([]string{m, "1", "1"}, command...)...)
		if code != 137 || stderr != "\n"+ShellEndPrefix+m+" 137 1\n" || took > 6*time.Second {
			t.Fatalf("code %d stderr %q in %s", code, stderr, took)
		}
		if processRunning(pid()) {
			t.Fatal("the killed command still runs")
		}
	})
}

func TestShellCancel(t *testing.T) {
	t.Run("a cancellation before the start runs nothing", func(t *testing.T) {
		m := filepath.Join(t.TempDir(), "markers", "m")
		if code, _, _, _ := runShellScript(t, ShellCancelScript, m, "1"); code != 0 {
			t.Fatalf("canceler exited %d", code)
		}
		ran := filepath.Join(t.TempDir(), "ran")
		code, _, stderr, _ := runShellScript(t, ShellScript, m, "0", "2", "touch", ran)
		if code != 0 || stderr != "" {
			t.Fatalf("a claimed supervisor: code %d stderr %q", code, stderr)
		}
		if _, err := os.Stat(ran); !os.IsNotExist(err) {
			t.Fatal("a claimed supervisor started its command")
		}
		if _, err := os.Stat(m); !os.IsNotExist(err) {
			t.Fatal("a claimed supervisor kept the claim")
		}
	})
	t.Run("a cancellation stops a running command and waits for it", func(t *testing.T) {
		m := filepath.Join(t.TempDir(), "markers", "m")
		command, recorded := recordedCommand(t, `trap "" TERM; exec sleep 30`)
		done := make(chan string, 1)
		go func() {
			_, _, stderr, _ := runShellScript(t, ShellScript, append([]string{m, "0", "1"}, command...)...)
			done <- stderr
		}()
		pid := recorded()
		if code, _, _, took := runShellScript(t, ShellCancelScript, m, "8"); code != 0 || took > 5*time.Second {
			t.Fatalf("canceler exited %d after %s", code, took)
		}
		if processRunning(pid) {
			t.Fatal("the canceler returned while the command still ran")
		}
		if stderr := <-done; stderr != "\n"+ShellEndPrefix+m+" 137 0\n" {
			t.Fatalf("a canceled supervisor reported %q", stderr)
		}
		if matches, _ := filepath.Glob(m + "*"); len(matches) != 0 {
			t.Fatalf("the cancellation left %v", matches)
		}
	})
	t.Run("an unacknowledged cancellation is not confirmed", func(t *testing.T) {
		m := filepath.Join(t.TempDir(), "m")
		// A supervisor of this instance that does not acknowledge.
		if err := os.WriteFile(m, []byte("run \n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if code, _, _, _ := runShellScript(t, ShellCancelScript, m, "1"); code != 3 {
			t.Fatalf("canceler exited %d", code)
		}
	})
	t.Run("an invocation of an earlier instance has ended with it", func(t *testing.T) {
		if _, err := os.Stat("/proc/1/stat"); err != nil {
			t.Skip("the container instance needs /proc")
		}
		m := filepath.Join(t.TempDir(), "m")
		if err := os.WriteFile(m, []byte("run 00000000-0000-0000-0000-000000000000/1\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if code, _, _, took := runShellScript(t, ShellCancelScript, m, "8"); code != 0 || took > 2*time.Second {
			t.Fatalf("canceler exited %d after %s", code, took)
		}
	})
}

// endlessShell is a container whose supervisor exec reports code without the
// supervisor's end line, as when a signal killed it, and whose canceler
// fails while cancelFails is set.
type endlessShell struct {
	testcontainers.Container
	code        int
	cancelFails bool
	cancels     int
}

func (ctr *endlessShell) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	if len(args) > 2 && args[2] == ShellCancelScript {
		ctr.cancels++
		if ctr.cancelFails {
			return 0, nil, errors.New("engine unavailable")
		}
		return 0, nil, nil
	}
	data := []byte("partial\n")
	header := [8]byte{byte(stdcopy.Stderr)}
	binary.BigEndian.PutUint32(header[4:], uint32(len(data)))
	return ctr.code, io.MultiReader(bytes.NewReader(header[:]), bytes.NewReader(data)), nil
}

func TestRunShellStopsASupervisorThatDidNotReport(t *testing.T) {
	ctr := &endlessShell{code: 137}
	if _, err := RunShell(t.Context(), ctr, "test", 0, "true"); err == nil || ctr.cancels != 1 {
		t.Fatalf("a supervisor without its report: %v after %d cancels", err, ctr.cancels)
	}
	if _, unconfirmed := supervised.Unconfirmed(func() error { _, err := RunShell(t.Context(), ctr, "test", 0, "true"); return err }()); unconfirmed {
		t.Fatal("a confirmed stop was reported as unconfirmed")
	}
	ctr.cancelFails = true
	_, err := RunShell(t.Context(), ctr, "test", 0, "true")
	marker, unconfirmed := supervised.Unconfirmed(err)
	if !unconfirmed || !strings.HasPrefix(marker, ShellMarkerDir+"/") {
		t.Fatalf("an unconfirmed stop: %v", err)
	}
}

func TestPrefixBufferKeepsTheFirstBytes(t *testing.T) {
	for _, tc := range []struct {
		limit     int
		writes    []string
		want      string
		truncated bool
	}{
		{0, []string{"abc", "def"}, "abcdef", false},
		{6, []string{"abc", "def"}, "abcdef", false},
		{4, []string{"abc", "def"}, "abcd", true},
		{3, []string{"abc", "def", "g"}, "abc", true},
		{2, []string{"abc"}, "ab", true},
	} {
		buffer := &prefixBuffer{limit: tc.limit}
		for _, write := range tc.writes {
			if n, err := buffer.Write([]byte(write)); n != len(write) || err != nil {
				t.Fatalf("limit %d: Write(%q) = %d, %v; the stream must keep flowing", tc.limit, write, n, err)
			}
		}
		if buffer.String() != tc.want || buffer.truncated != tc.truncated {
			t.Errorf("limit %d, writes %q: kept %q, truncated %t", tc.limit, tc.writes, buffer.String(), buffer.truncated)
		}
	}
}

func TestShellEnd(t *testing.T) {
	for _, tc := range []struct {
		stderr  string
		code    int
		stopped bool
		native  string
	}{
		{"detail\n\n" + ShellEndPrefix + "invocation 3 0\n", 3, false, "detail\n"},
		{"detail\n" + ShellEndPrefix + "invocation 0 1\n", 0, true, "detail"},
		{"\n" + ShellEndPrefix + "invocation 0 0\n", 0, false, ""},
		{"detail\n", -1, false, "detail\n"},
		{ShellEndPrefix + "invocation 0 0\n", -1, false, ShellEndPrefix + "invocation 0 0\n"},
		{"\n" + ShellEndPrefix + "invocation x 0\n", -1, false, "\n" + ShellEndPrefix + "invocation x 0\n"},
		{"\n" + ShellEndPrefix + "invocation -1 0\n", -1, false, "\n" + ShellEndPrefix + "invocation -1 0\n"},
		{"\n" + ShellEndPrefix + "invocation 0 deadline\n", -1, false, "\n" + ShellEndPrefix + "invocation 0 deadline\n"},
	} {
		buffer := bytes.NewBufferString(tc.stderr)
		code, stopped := shellEnd(buffer, "invocation")
		if code != tc.code || stopped != tc.stopped || buffer.String() != tc.native {
			t.Errorf("%q: code=%d stopped=%v native=%q", tc.stderr, code, stopped, buffer.String())
		}
	}
}

// localShellContainer executes the real supervisor and command with the host
// shell, then frames its streams as Docker does. It starts no container.
type localShellContainer struct {
	testcontainers.Container
	// omitTrailer models a lost supervisor report after the native command ends.
	// It changes only reporting; no process is signaled or substituted.
	omitTrailer bool
}

func (c localShellContainer) Exec(ctx context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	if c.omitTrailer && args[2] == ShellScript {
		args = append([]string(nil), args...)
		start := strings.Index(args[2], "printf '\\n"+ShellEndPrefix)
		end := strings.Index(args[2][start:], "\n") + start
		args[2] = args[2][:start] + ":" + args[2][end:]
	}
	if args[2] == ShellCancelScript {
		defer func() { _ = os.Remove(args[4]) }()
	}
	cmd := exec.CommandContext(ctx, args[0], args[1:]...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	code := 0
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		code = exit.ExitCode()
	} else if err != nil {
		return 0, nil, err
	}
	var stream bytes.Buffer
	for i, data := range [][]byte{stdout.Bytes(), stderr.Bytes()} {
		header := [8]byte{byte(i + 1)}
		binary.BigEndian.PutUint32(header[4:], uint32(len(data)))
		stream.Write(header[:])
		stream.Write(data)
	}
	return code, &stream, nil
}

func TestRunShellRetainsNativeStderrAndDoesNotInferDeadlineFromIt(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX sh is unavailable on Windows")
	}
	for _, native := range []string{"", "detail", "detail\n", "tc-supervised-sh: deadline\n", "\n" + ShellEndPrefix + "143 1\n"} {
		for _, status := range []int{0, 3} {
			report, err := RunShellLimited(t.Context(), localShellContainer{}, "framing", 5, 3,
				"sh", "-c", `printf abcdef; printf '%s' "$1" >&2; exit "$2"`, "sh", native, strconv.Itoa(status))
			if err != nil || report.ExitCode != status || report.Stopped || string(report.Stderr) != native || string(report.Stdout) != "abc" || !report.StdoutTruncated {
				t.Fatalf("stderr %q status %d: report %+v error %v", native, status, report, err)
			}
		}
	}
}

// Native output with the same status as the outer exec is not settlement proof
// when the invocation-specific supervisor trailer was lost.
func TestRunShellRefusesNativeTrailerWithoutSupervisorReport(t *testing.T) {
	for _, code := range []int{0, 3} {
		for _, deadline := range []int{0, 1} {
			for _, marker := range []string{"", "another-invocation "} {
				native := "\n" + ShellEndPrefix + marker + strconv.Itoa(code) + " " + strconv.Itoa(deadline) + "\n"
				report, err := RunShell(t.Context(), localShellContainer{omitTrailer: true}, "missing report", 5,
					"sh", "-c", `printf '%s' "$1" >&2; exit "$2"`, "sh", native, strconv.Itoa(code))
				if err == nil || !strings.Contains(err.Error(), "without its report") || report.Stopped {
					t.Fatalf("native trailer %q accepted as settlement: %+v, %v", native, report, err)
				}
			}
		}
	}
}
