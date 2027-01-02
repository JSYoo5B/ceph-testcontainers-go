package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
)

const testModule = "example.com/m"

// fakeGremlins stands in for the engine. It records its arguments and working
// directory per mode (dry or run) in $FAKE_DIR and acts on the files there:
// <mode>.stdout is printed, <mode>.json becomes the report, <mode>.exit is
// the exit status, <mode>.touch names a file to append to, <mode>.capture
// names a file of the working directory to copy to <mode>.captured, and <mode>.hang
// starts a sleeping child in its own process group, as Gremlins does for a
// mutant's go test, and waits for it.
const fakeGremlins = `#!/bin/sh
d="$FAKE_DIR"
mode=run
out=
prev=
for a in "$@"; do
  [ "$prev" = "--output" ] && out="$a"
  [ "$a" = "--dry-run=true" ] && mode=dry
  prev="$a"
done
printf '%s\n' "$@" > "$d/$mode.args"
pwd > "$d/$mode.pwd"
[ -f "$d/$mode.stdout" ] && cat "$d/$mode.stdout"
[ -f "$d/$mode.json" ] && cp "$d/$mode.json" "$out"
[ -f "$d/$mode.touch" ] && echo changed >> "$(cat "$d/$mode.touch")"
[ -f "$d/$mode.capture" ] && cp "$(cat "$d/$mode.capture")" "$d/$mode.captured"
if [ -f "$d/$mode.hang" ]; then
  set -m
  sleep 300 &
  echo $! > "$d/child.pid"
  wait
fi
exit "$(cat "$d/$mode.exit" 2>/dev/null || echo 0)"
`

// fakeGo answers go env GOVERSION and exits from go test with
// $FAKE_DIR/test.exit. When $FAKE_DIR/test.write names a path of the working
// directory, go test writes to it, as a test that rewrites a fixture does.
const fakeGo = `#!/bin/sh
d="$FAKE_DIR"
case "$1" in
env) echo go1.99-fake ;;
test)
  echo "$@" > "$d/test.args"
  [ -f "$d/test.write" ] && echo written > "$(cat "$d/test.write")"
  exit "$(cat "$d/test.exit" 2>/dev/null || echo 0)" ;;
*) exit 3 ;;
esac
`

type fixture struct {
	t    *testing.T
	repo string
	fake string
	deps deps
}

// newFixture makes a Git checkout of a module with package pkg (a.go, b.go
// and a test) and the fake programs.
func newFixture(t *testing.T) *fixture {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("shell fakes")
	}
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	f := &fixture{t: t, repo: t.TempDir(), fake: t.TempDir()}
	for name, content := range map[string]string{
		"go.mod":         "module " + testModule + "\n\ngo 1.26\n",
		"pkg/a.go":       "package pkg\n\nfunc A(x int) bool { return x == 1 }\n",
		"pkg/b.go":       "package pkg\n\nfunc B(x int) bool { return x != 1 }\n",
		"pkg/sub/c.go":   "package sub\n\nfunc C(x int) bool { return x == 2 }\n",
		"pkg/a_test.go":  "package pkg\n",
		".gitignore":     "/artifacts/\n",
		"artifacts/keep": "ignored\n",
	} {
		f.write(filepath.Join(f.repo, name), content)
	}
	f.git("init", "-q")
	f.git("add", "-A")
	f.git("-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-qm", "init")
	gremlins := filepath.Join(f.fake, "bin", "gremlins")
	f.write(gremlins, fakeGremlins)
	goCmd := filepath.Join(f.fake, "bin", "go")
	f.write(goCmd, fakeGo)
	for _, p := range []string{gremlins, goCmd} {
		if err := os.Chmod(p, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("FAKE_DIR", f.fake)
	f.deps = deps{goCmd: goCmd, engine: func(context.Context, string) (Engine, error) {
		return Engine{Name: "gremlins", Version: "v" + engineVersion, path: gremlins}, nil
	}}
	return f
}

func (f *fixture) write(path, content string) {
	f.t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		f.t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) git(args ...string) {
	f.t.Helper()
	cmd := exec.Command("git", args...)
	cmd.Dir = f.repo
	if out, err := cmd.CombinedOutput(); err != nil {
		f.t.Fatalf("git %v: %v\n%s", args, err, out)
	}
}

// set writes a control file of the fakes.
func (f *fixture) set(name, content string) { f.write(filepath.Join(f.fake, name), content) }

func (f *fixture) read(name string) string {
	data, err := os.ReadFile(filepath.Join(f.fake, name))
	if err != nil {
		return ""
	}
	return string(data)
}

func (f *fixture) run(ctx context.Context, timeout time.Duration) *Report {
	f.t.Helper()
	o, err := parseFlags([]string{"-target", "pkg", "-files", "pkg/a.go", "-timeout", timeout.String()})
	if err != nil {
		f.t.Fatal(err)
	}
	return run(ctx, f.repo, o, f.deps)
}

// requireCleanRun checks what every run must leave: no temporary directory,
// an untouched checkout, and no engine started in the checkout itself.
func (f *fixture) requireCleanRun(rep *Report) {
	f.t.Helper()
	for _, mode := range []string{"dry", "run"} {
		dir := strings.TrimSpace(f.read(mode + ".pwd"))
		if dir == "" {
			continue
		}
		if _, err := os.Stat(dir); !errors.Is(err, fs.ErrNotExist) {
			f.t.Errorf("the %s run's directory %s outlived the run", mode, dir)
		}
		if rel, err := filepath.Rel(f.repo, dir); err == nil && !strings.HasPrefix(rel, "..") {
			f.t.Errorf("the %s run ran in the checkout (%s)", mode, dir)
		}
	}
	if !strings.HasPrefix(rep.Cleanup, "temporary directory removed") {
		f.t.Errorf("cleanup = %q", rep.Cleanup)
	}
}

type mutation struct {
	file, status string
	line, column int
}

// engineJSON is a Gremlins v0.7.0 report of the mutations, with counts that
// agree with them unless edit changes the report.
func engineJSON(t *testing.T, muts []mutation, edit func(map[string]any)) string {
	t.Helper()
	files := map[string][]map[string]any{}
	count := map[string]int{}
	for _, m := range muts {
		files[m.file] = append(files[m.file], map[string]any{"type": operator, "status": m.status, "line": m.line, "column": m.column})
		count[m.status]++
	}
	var list []map[string]any
	for name, ms := range files {
		list = append(list, map[string]any{"file_name": name, "mutations": ms})
	}
	rep := map[string]any{
		"go_module": testModule, "files": list, "test_efficacy": 0, "mutations_coverage": 0,
		"mutants_total":  count[statusKilled] + count[statusLived] + count[statusNotViable],
		"mutants_killed": count[statusKilled], "mutants_lived": count[statusLived],
		"mutants_not_viable": count[statusNotViable], "mutants_not_covered": count[statusNotCovered],
		"elapsed_time": 0.5, "mutator_statistics": map[string]int{operatorStatistic: len(muts)},
	}
	if edit != nil {
		edit(rep)
	}
	data, err := json.Marshal(rep)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

var (
	twoCandidates = []mutation{{"a.go", statusRunnable, 3, 30}, {"a.go", statusRunnable, 3, 35}}
	twoResults    = []mutation{{"a.go", statusKilled, 3, 30}, {"a.go", statusLived, 3, 35}}
)

func TestCompleteRunMeasuresACopyOfTheCheckout(t *testing.T) {
	f := newFixture(t)
	f.write(filepath.Join(f.repo, "pkg/a.go"), "package pkg\n\nfunc A(x int) bool { return x == 1 } // edited\n")
	f.set("dry.json", engineJSON(t, twoCandidates, nil))
	f.set("run.json", engineJSON(t, twoResults, nil))
	f.set("run.capture", "pkg/a.go")

	rep := f.run(context.Background(), time.Minute)

	if rep.Verdict != verdictComplete || len(rep.Reasons) > 0 {
		t.Fatalf("verdict %s, reasons %q", rep.Verdict, rep.Reasons)
	}
	want := []Site{
		{File: "pkg/a.go", Line: 3, Column: 30, Type: operator, EngineStatus: statusKilled},
		{File: "pkg/a.go", Line: 3, Column: 35, Type: operator, EngineStatus: statusLived},
	}
	if got, _ := json.Marshal(rep.Sites); string(got) != string(must(json.Marshal(want))) {
		t.Errorf("sites = %s", got)
	}
	if rep.Counts[statusKilled] != 1 || rep.Counts[statusLived] != 1 || rep.Counts[statusTimedOut] != 0 {
		t.Errorf("counts = %v", rep.Counts)
	}
	if !rep.Source.Dirty || len(rep.Source.DirtyPaths) != 1 || rep.Source.DirtyPaths[0] != "pkg/a.go" || !rep.Source.CheckoutUnchanged {
		t.Errorf("source = %+v", rep.Source)
	}
	if rep.GoVersion != "go1.99-fake" || rep.Baseline == nil || !rep.Baseline.Passed {
		t.Errorf("go %q, baseline %+v", rep.GoVersion, rep.Baseline)
	}
	if args := f.read("test.args"); strings.TrimSpace(args) != "test -count=1 ./pkg/..." {
		t.Errorf("baseline arguments %q", args)
	}
	args := strings.Split(f.read("run.args"), "\n")
	for _, want := range []string{"--dry-run=false", `^b\.go$`, `^sub/c\.go$`, "--conditionals-negation=true", "--arithmetic-base=false", "./pkg"} {
		if !contains(args, want) {
			t.Errorf("engine arguments lack %q: %q", want, args)
		}
	}
	if contains(args, `^a\.go$`) {
		t.Errorf("the selected file is excluded: %q", args)
	}
	if !strings.Contains(f.read("run.captured"), "// edited") {
		t.Errorf("the engine did not see the uncommitted edit: %q", f.read("run.captured"))
	}
	f.requireCleanRun(rep)

	var stdout, stderr bytes.Buffer
	if code := emit(rep, "", &stdout, &stderr); code != 0 {
		t.Errorf("exit %d for a complete run", code)
	}
	if !strings.Contains(stderr.String(), "LIVED       pkg/a.go:3:35") || !strings.Contains(stderr.String(), "engine's classification") {
		t.Errorf("summary:\n%s", stderr.String())
	}
}

func TestBaselineFailureStopsBeforeTheEngine(t *testing.T) {
	f := newFixture(t)
	f.set("test.exit", "1")
	f.set("dry.json", engineJSON(t, twoCandidates, nil))
	rep := f.run(context.Background(), time.Minute)
	if rep.Verdict != verdictIncomplete || !strings.Contains(strings.Join(rep.Reasons, "\n"), "the baseline failed") {
		t.Fatalf("verdict %s, reasons %q", rep.Verdict, rep.Reasons)
	}
	if rep.Baseline == nil || rep.Baseline.Passed {
		t.Errorf("baseline %+v", rep.Baseline)
	}
	if f.read("dry.args") != "" || f.read("run.args") != "" {
		t.Error("the engine ran after a failing baseline")
	}
	f.requireCleanRun(rep)
}

func TestUnusableReportsAreIncomplete(t *testing.T) {
	for _, c := range []struct {
		name, dry, run, runStdout, runExit, reason string
	}{
		{name: "missing report", reason: "left no report"},
		{name: "empty report", run: " ", reason: "report is empty"},
		{name: "invalid JSON", run: "{", reason: "does not parse"},
		{name: "unknown field", run: `{"go_module":"` + testModule + `","surprise":1}`, reason: "does not parse"},
		{name: "missing count", run: engineJSON(t, twoResults, func(r map[string]any) { delete(r, "mutants_lived") }), reason: "no mutants_lived"},
		{name: "inconsistent count", run: engineJSON(t, twoResults, func(r map[string]any) { r["mutants_killed"] = 2 }), reason: "mutants_killed = 2"},
		{name: "inconsistent total", run: engineJSON(t, twoResults, func(r map[string]any) { r["mutants_total"] = 1 }), reason: "mutants_total = 1"},
		{name: "other operator counted", run: engineJSON(t, twoResults, func(r map[string]any) {
			r["mutator_statistics"] = map[string]int{operatorStatistic: 2, "arithmetic_base": 1}
		}), reason: "arithmetic_base"},
		{name: "unselected file", run: engineJSON(t, []mutation{{"a.go", statusKilled, 3, 30}, {"b.go", statusLived, 3, 35}}, nil), reason: "pkg/b.go, which was not selected"},
		{name: "other module", run: engineJSON(t, twoResults, func(r map[string]any) { r["go_module"] = "example.com/other" }), reason: "names module"},
		{name: "unexecuted site", run: engineJSON(t, []mutation{{"a.go", statusKilled, 3, 30}, {"a.go", statusRunnable, 3, 35}}, nil), reason: `status "RUNNABLE"`},
		{name: "partial run", run: engineJSON(t, twoResults[:1], nil), reason: "did not report 1 candidate sites"},
		{name: "extra site", run: engineJSON(t, append(twoResults, mutation{"a.go", statusKilled, 3, 40}), nil), reason: "was not a candidate"},
		{name: "coverage changed", run: engineJSON(t, []mutation{{"a.go", statusKilled, 3, 30}, {"a.go", statusNotCovered, 3, 35}}, nil), reason: "RUNNABLE in the dry run and NOT COVERED"},
		{name: "engine exit status", run: engineJSON(t, twoResults, nil), runExit: "1", reason: "the engine run failed"},
		{name: "engine error line", run: engineJSON(t, twoResults, nil), runStdout: "ERROR: failed to restore mutation\n", reason: "reported errors"},
		{name: "dry run without report", dry: "-", reason: "the engine dry run left no report"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t)
			switch c.dry {
			case "":
				f.set("dry.json", engineJSON(t, twoCandidates, nil))
			case "-":
			default:
				f.set("dry.json", c.dry)
			}
			if c.run != "" {
				f.set("run.json", c.run)
			}
			if c.runStdout != "" {
				f.set("run.stdout", c.runStdout)
			}
			if c.runExit != "" {
				f.set("run.exit", c.runExit)
			}
			rep := f.run(context.Background(), time.Minute)
			if rep.Verdict != verdictIncomplete || !strings.Contains(strings.Join(rep.Reasons, "\n"), c.reason) {
				t.Fatalf("verdict %s, reasons %q, want incomplete with %q", rep.Verdict, rep.Reasons, c.reason)
			}
			if rep.Counts != nil {
				t.Errorf("an incomplete run has counts %v", rep.Counts)
			}
			var stdout, stderr bytes.Buffer
			if emit(rep, "", &stdout, &stderr) == 0 {
				t.Error("an incomplete run exits 0")
			}
			f.requireCleanRun(rep)
		})
	}
}

func TestZeroCandidatesAreUnmeasured(t *testing.T) {
	for _, c := range []struct{ name, dryJSON, reason string }{
		{name: "no site", reason: "have no CONDITIONALS_NEGATION site"},
		{name: "no covered site", dryJSON: engineJSON(t, []mutation{{"a.go", statusNotCovered, 3, 30}}, nil), reason: "covers a candidate"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t)
			if c.dryJSON == "" {
				f.set("dry.stdout", "\nNo results to report.\n")
			} else {
				f.set("dry.json", c.dryJSON)
			}
			rep := f.run(context.Background(), time.Minute)
			if rep.Verdict != verdictUnmeasured || !strings.Contains(strings.Join(rep.Reasons, "\n"), c.reason) {
				t.Fatalf("verdict %s, reasons %q", rep.Verdict, rep.Reasons)
			}
			if f.read("run.args") != "" {
				t.Error("the engine ran without a covered candidate")
			}
			var stdout, stderr bytes.Buffer
			if emit(rep, "", &stdout, &stderr) == 0 {
				t.Error("an unmeasured run exits 0")
			}
			f.requireCleanRun(rep)
		})
	}
}

func TestLinksThatLeaveTheCopyAreRefusedBeforeAnyCommand(t *testing.T) {
	for _, c := range []struct{ name, link, reason string }{
		{name: "absolute", link: "", reason: "points to the absolute path"},
		{name: "relative to an ignored file", link: "../../artifacts/keep", reason: "does not resolve to a copied file"},
		{name: "relative outside the checkout", link: "../../../outside", reason: "outside the checkout"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t)
			backing := filepath.Join(f.repo, "artifacts", "keep")
			link := c.link
			if link == "" {
				link = backing
			}
			if err := os.MkdirAll(filepath.Join(f.repo, "pkg", "testdata"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(link, filepath.Join(f.repo, "pkg", "testdata", "shared")); err != nil {
				t.Fatal(err)
			}
			f.set("test.write", "pkg/testdata/shared")
			f.set("dry.json", engineJSON(t, twoCandidates, nil))
			f.set("run.json", engineJSON(t, twoResults, nil))

			rep := f.run(context.Background(), time.Minute)

			if rep.Verdict != verdictIncomplete || !strings.Contains(strings.Join(rep.Reasons, "\n"), c.reason) {
				t.Fatalf("verdict %s, reasons %q, want incomplete with %q", rep.Verdict, rep.Reasons, c.reason)
			}
			if got, err := os.ReadFile(backing); err != nil || string(got) != "ignored\n" {
				t.Errorf("the checkout's backing file is %q (%v)", got, err)
			}
			if f.read("test.args") != "" || f.read("dry.args") != "" {
				t.Error("a command ran with a link that leaves the copy")
			}
			f.requireCleanRun(rep)
		})
	}
}

func TestLinksInsideTheCopyStillWork(t *testing.T) {
	f := newFixture(t)
	f.write(filepath.Join(f.repo, "pkg/testdata/data.txt"), "fixture\n")
	for name, target := range map[string]string{"pkg/testdata/shared": "data.txt", "pkg/linked": "sub"} {
		if err := os.Symlink(target, filepath.Join(f.repo, filepath.FromSlash(name))); err != nil {
			t.Fatal(err)
		}
	}
	f.set("test.write", "pkg/testdata/shared")
	f.set("dry.json", engineJSON(t, twoCandidates, nil))
	f.set("run.json", engineJSON(t, twoResults, nil))

	rep := f.run(context.Background(), time.Minute)

	if rep.Verdict != verdictComplete || !rep.Source.CheckoutUnchanged {
		t.Fatalf("verdict %s, reasons %q, source %+v", rep.Verdict, rep.Reasons, rep.Source)
	}
	if f.read("test.args") == "" {
		t.Error("the baseline did not run")
	}
	if got, err := os.ReadFile(filepath.Join(f.repo, "pkg/testdata/data.txt")); err != nil || string(got) != "fixture\n" {
		t.Errorf("the checkout's file behind an in-tree link is %q (%v)", got, err)
	}
	f.requireCleanRun(rep)
}

func TestCheckoutChangeIsIncomplete(t *testing.T) {
	f := newFixture(t)
	f.set("dry.json", engineJSON(t, twoCandidates, nil))
	f.set("run.json", engineJSON(t, twoResults, nil))
	f.set("run.touch", filepath.Join(f.repo, "pkg/b.go"))
	rep := f.run(context.Background(), time.Minute)
	if rep.Verdict != verdictIncomplete || rep.Source.CheckoutUnchanged || !contains(rep.Reasons, "the checkout changed during the run") {
		t.Fatalf("verdict %s, source %+v, reasons %q", rep.Verdict, rep.Source, rep.Reasons)
	}
}

func TestDeadlineAndInterruptionTerminateTheEngine(t *testing.T) {
	for _, c := range []struct {
		name   string
		cancel bool
		reason string
	}{
		{name: "deadline", reason: "the 1m0s limit ran out during the engine run"},
		{name: "interruption", cancel: true, reason: "interrupted during the engine run"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newFixture(t)
			f.set("dry.json", engineJSON(t, twoCandidates, nil))
			f.set("run.json", engineJSON(t, twoResults, nil))
			f.set("run.hang", "")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			end := cancel
			if !c.cancel {
				deadline := clustertest.NewSignalDeadline(ctx)
				ctx, end = deadline, deadline.Expire
			}
			// The run ends once the engine's child started, however long
			// the copy, the baseline and the dry run took.
			returned := make(chan struct{})
			go func() {
				for f.read("child.pid") == "" {
					select {
					case <-returned:
						return
					case <-time.After(50 * time.Millisecond):
					}
				}
				end()
			}()
			start := time.Now()
			rep := f.run(ctx, time.Minute)
			close(returned)
			if elapsed := time.Since(start); elapsed > 30*time.Second {
				t.Errorf("the run took %s", elapsed)
			}
			if rep.Verdict != verdictIncomplete || !contains(rep.Reasons, c.reason) {
				t.Fatalf("verdict %s, reasons %q, want %q", rep.Verdict, rep.Reasons, c.reason)
			}
			pid, err := strconv.Atoi(strings.TrimSpace(f.read("child.pid")))
			if err != nil {
				t.Fatalf("the fake engine started no child: %v", err)
			}
			if alive(pid) {
				t.Errorf("the engine's child %d still runs", pid)
			}
			if !strings.Contains(rep.Cleanup, "processes terminated") {
				t.Errorf("cleanup = %q", rep.Cleanup)
			}
			if rep.Counts != nil || len(rep.Sites) != 2 || rep.Sites[0].EngineStatus != statusRunnable {
				t.Errorf("an interrupted run reports results: %v %v", rep.Counts, rep.Sites)
			}
			f.requireCleanRun(rep)
		})
	}
}

func TestFlagsRequireAnExplicitScope(t *testing.T) {
	for _, args := range [][]string{
		{},
		{"-files", "pkg/a.go"},
		{"-target", "pkg"},
		{"-target", ".", "-files", "a.go"},
		{"-target", "./...", "-files", "pkg/a.go"},
		{"-target", "pkg/...", "-files", "pkg/a.go"},
		{"-target", "/abs", "-files", "/abs/a.go"},
		{"-target", "../pkg", "-files", "../pkg/a.go"},
		{"-target", "pkg", "-files", "other/a.go"},
		{"-target", "pkg", "-files", "pkg/a_test.go"},
		{"-target", "pkg", "-files", "pkg/README.md"},
		{"-target", "pkg", "-files", "pkg/a.go", "-timeout", "0s"},
		{"-target", "pkg", "-files", "pkg/a.go", "-workers", "0"},
		{"-target", "pkg", "-files", "pkg/a.go", "extra"},
	} {
		if _, err := parseFlags(args); err == nil {
			t.Errorf("parseFlags(%q) accepted", args)
		}
	}
	o, err := parseFlags([]string{"-target", "./pkg/", "-files", "pkg/sub/c.go, ./pkg/a.go,pkg/a.go"})
	if err != nil {
		t.Fatal(err)
	}
	if o.target != "pkg" || strings.Join(o.files, ",") != "pkg/a.go,pkg/sub/c.go" || o.workers != 1 || o.timeout != 10*time.Minute {
		t.Errorf("options %+v", o)
	}
}

func TestEngineArchiveIsVerifiedBeforeExtraction(t *testing.T) {
	archive := tarGz(t, map[string]string{"LICENSE": "l", "gremlins": "#!/bin/sh\n"})
	sum := sha256.Sum256(archive)
	dir := t.TempDir()
	path, err := extractEngine(archive, hex.EncodeToString(sum[:]), dir)
	if err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm()&0o100 == 0 {
		t.Errorf("extracted %s: %v %v", path, info, err)
	}
	if _, err := extractEngine(append(archive, 0), hex.EncodeToString(sum[:]), t.TempDir()); err == nil || !strings.Contains(err.Error(), "SHA-256") {
		t.Errorf("a changed archive: %v", err)
	}
	empty := tarGz(t, map[string]string{"LICENSE": "l"})
	emptySum := sha256.Sum256(empty)
	if _, err := extractEngine(empty, hex.EncodeToString(emptySum[:]), t.TempDir()); err == nil {
		t.Error("an archive without the binary was accepted")
	}
	for _, platform := range []string{"linux/amd64", "linux/arm64", "darwin/amd64", "darwin/arm64"} {
		if len(engineArchives[platform]) != 64 {
			t.Errorf("no pinned SHA-256 for %s", platform)
		}
	}
	if got := archiveName("linux/amd64"); got != "gremlins_0.7.0_linux_amd64.tar.gz" {
		t.Errorf("archive name %s", got)
	}
}

func tarGz(t *testing.T, files map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gz)
	for name, content := range files {
		if err := tw.WriteHeader(&tar.Header{Name: name, Mode: 0o755, Size: int64(len(content)), Typeflag: tar.TypeReg}); err != nil {
			t.Fatal(err)
		}
		if _, err := tw.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func contains(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}

func must(data []byte, err error) []byte {
	if err != nil {
		panic(err)
	}
	return data
}
