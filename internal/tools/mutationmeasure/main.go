package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"os/signal"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"syscall"
	"time"
)

const schema = "ceph-testcontainers-go/mutation/v1"

// Verdicts of a measurement.
const (
	verdictComplete   = "complete"
	verdictIncomplete = "incomplete"
	verdictUnmeasured = "unmeasured"
)

type options struct {
	target      string
	files       []string
	timeout     time.Duration
	workers     int
	testCPU     int
	timeoutMin  time.Duration
	coefficient int
	archive     string
	output      string
}

// Report is the machine-readable result of one measurement.
type Report struct {
	Schema         string         `json:"schema"`
	Verdict        string         `json:"verdict"`
	Reasons        []string       `json:"reasons"`
	Source         Source         `json:"source"`
	GoVersion      string         `json:"go_version"`
	Engine         Engine         `json:"engine"`
	Target         string         `json:"target"`
	TestedPackages string         `json:"tested_packages"`
	Files          []string       `json:"files"`
	Operator       string         `json:"operator"`
	Limits         Limits         `json:"limits"`
	Baseline       *Baseline      `json:"baseline"`
	Sites          []Site         `json:"sites"`
	Counts         map[string]int `json:"counts"`
	ElapsedSeconds float64        `json:"elapsed_seconds"`
	Cleanup        string         `json:"cleanup"`
}

// Source describes the checkout the copy was made from.
type Source struct {
	Revision          string   `json:"revision"`
	Dirty             bool     `json:"dirty"`
	DirtyPaths        []string `json:"dirty_paths"`
	CheckoutUnchanged bool     `json:"checkout_unchanged"`
}

// Limits are the bounds the run used.
type Limits struct {
	Total              string `json:"total"`
	Workers            int    `json:"workers"`
	TestCPU            int    `json:"test_cpu"`
	TimeoutMin         string `json:"timeout_min"`
	TimeoutCoefficient int    `json:"timeout_coefficient"`
}

// Baseline is the uncached test run before mutation.
type Baseline struct {
	Command        string  `json:"command"`
	Passed         bool    `json:"passed"`
	ElapsedSeconds float64 `json:"elapsed_seconds"`
}

// deps are the external programs of a run; tests replace them.
type deps struct {
	goCmd  string
	engine func(ctx context.Context, dir string) (Engine, error)
}

func main() {
	o, err := parseFlags(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "mutationmeasure:", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cwd, err := os.Getwd()
	if err != nil {
		fmt.Fprintln(os.Stderr, "mutationmeasure:", err)
		os.Exit(2)
	}
	rep := run(ctx, cwd, o, deps{goCmd: "go", engine: func(ctx context.Context, dir string) (Engine, error) {
		return obtainEngine(ctx, dir, o.archive)
	}})
	os.Exit(emit(rep, o.output, os.Stdout, os.Stderr))
}

func parseFlags(args []string) (options, error) {
	var o options
	var files string
	fs := flag.NewFlagSet("mutationmeasure", flag.ContinueOnError)
	fs.StringVar(&o.target, "target", "", "module-relative package directory (required)")
	fs.StringVar(&files, "files", "", "comma-separated module-relative non-test Go files under the target to mutate (required)")
	fs.DurationVar(&o.timeout, "timeout", 10*time.Minute, "wall-clock limit of the whole measurement")
	fs.IntVar(&o.workers, "workers", 1, "engine workers")
	fs.IntVar(&o.testCPU, "test-cpu", 1, "-cpu of each mutant's test run")
	fs.DurationVar(&o.timeoutMin, "timeout-min", 5*time.Second, "minimum per-mutant timeout")
	fs.IntVar(&o.coefficient, "timeout-coefficient", 10, "per-mutant timeout as a multiple of the coverage run")
	fs.StringVar(&o.archive, "archive", "", "local copy of the pinned release archive (default: download it)")
	fs.StringVar(&o.output, "o", "", "JSON report file (default: standard output)")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() > 0 {
		return o, fmt.Errorf("unexpected arguments %q", fs.Args())
	}
	target, err := cleanRelative(o.target)
	if err != nil {
		return o, fmt.Errorf("-target: %w", err)
	}
	o.target = target
	for _, f := range strings.Split(files, ",") {
		if f = strings.TrimSpace(f); f == "" {
			continue
		}
		rel, err := cleanRelative(f)
		if err != nil {
			return o, fmt.Errorf("-files: %w", err)
		}
		switch {
		case !strings.HasPrefix(rel, o.target+"/"):
			return o, fmt.Errorf("-files: %s is not under the target %s", rel, o.target)
		case path.Ext(rel) != ".go" || strings.HasSuffix(rel, "_test.go"):
			return o, fmt.Errorf("-files: %s is not a non-test Go file", rel)
		}
		if !slices.Contains(o.files, rel) {
			o.files = append(o.files, rel)
		}
	}
	if len(o.files) == 0 {
		return o, errors.New("-files is required")
	}
	sort.Strings(o.files)
	switch {
	case o.timeout <= 0:
		return o, errors.New("-timeout must be positive")
	case o.workers < 1 || o.testCPU < 1 || o.coefficient < 1:
		return o, errors.New("-workers, -test-cpu and -timeout-coefficient must be at least 1")
	case o.timeoutMin <= 0:
		return o, errors.New("-timeout-min must be positive")
	}
	return o, nil
}

// cleanRelative accepts a slash-separated path inside the module, not the
// module root itself and not a package pattern.
func cleanRelative(p string) (string, error) {
	p = strings.TrimPrefix(strings.TrimSpace(p), "./")
	c := path.Clean(p)
	switch {
	case p == "":
		return "", errors.New("a module-relative path is required")
	case strings.Contains(p, "..."):
		return "", fmt.Errorf("%q is a package pattern; name one directory", p)
	case path.IsAbs(c) || c == "." || c == ".." || strings.HasPrefix(c, "../"):
		return "", fmt.Errorf("%q is not a path below the module root", p)
	}
	return c, nil
}

// emit writes the JSON report and the summary and returns the exit status.
func emit(rep *Report, output string, stdout, stderr io.Writer) int {
	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "mutationmeasure:", err)
		return 1
	}
	data = append(data, '\n')
	if output == "" {
		_, err = stdout.Write(data)
	} else {
		if err = os.MkdirAll(filepath.Dir(output), 0o755); err == nil {
			err = os.WriteFile(output, data, 0o644)
		}
	}
	_, _ = fmt.Fprint(stderr, summary(rep))
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "mutationmeasure: writing the report:", err)
		return 1
	}
	if rep.Verdict != verdictComplete {
		return 1
	}
	return 0
}

// run performs one measurement of the module that contains cwd. It never
// returns nil, and the report's verdict is complete only when every check of
// doc.go passed.
func run(ctx context.Context, cwd string, o options, d deps) *Report {
	start := time.Now()
	rep := &Report{
		Schema: schema, Verdict: verdictIncomplete, Reasons: []string{}, Target: o.target,
		TestedPackages: "./" + o.target + "/...", Files: o.files, Operator: operator, Sites: []Site{},
		Limits: Limits{
			Total: o.timeout.String(), Workers: o.workers, TestCPU: o.testCPU,
			TimeoutMin: o.timeoutMin.String(), TimeoutCoefficient: o.coefficient,
		},
	}
	ctx, cancel := context.WithTimeout(ctx, o.timeout)
	defer cancel()
	root, err := os.MkdirTemp("", "ctg-mutation-")
	if err != nil {
		rep.Reasons = append(rep.Reasons, err.Error())
		rep.Cleanup = "nothing to remove"
		return rep
	}
	m := &measurement{ctx: ctx, o: o, d: d, rep: rep, root: root, src: filepath.Join(root, "src")}
	m.measure(cwd)
	m.cleanup()
	rep.ElapsedSeconds = time.Since(start).Seconds()
	if len(rep.Reasons) > 0 && rep.Verdict == verdictComplete {
		rep.Verdict = verdictIncomplete
	}
	return rep
}

type measurement struct {
	ctx      context.Context
	o        options
	d        deps
	rep      *Report
	root     string
	src      string
	env      []string
	killed   []int
	survived []int
}

func (m *measurement) fail(format string, args ...any) {
	m.rep.Reasons = append(m.rep.Reasons, fmt.Sprintf(format, args...))
}

// stopped records why the context ended, if it did, and reports whether it did.
func (m *measurement) stopped(phase string) bool {
	switch err := m.ctx.Err(); {
	case errors.Is(err, context.DeadlineExceeded):
		m.fail("the %s limit ran out during %s", m.o.timeout, phase)
	case err != nil:
		m.fail("interrupted during %s", phase)
	default:
		return false
	}
	return true
}

func (m *measurement) measure(cwd string) {
	repo, err := gitOutput(cwd, "rev-parse", "--show-toplevel")
	if err != nil {
		m.fail("finding the checkout: %v", err)
		return
	}
	repo = strings.TrimSpace(repo)
	before, err := m.copyCheckout(repo)
	if err != nil {
		m.fail("copying the checkout: %v", err)
		return
	}
	defer func() {
		after, err := snapshot(repo)
		m.rep.Source.CheckoutUnchanged = err == nil && after == before
		if !m.rep.Source.CheckoutUnchanged {
			m.fail("the checkout changed during the run")
			m.rep.Verdict = verdictIncomplete
		}
	}()
	module, excluded, err := m.inspectCopy()
	if err != nil {
		m.fail("%v", err)
		return
	}
	m.env = runEnv(m.root)
	out, err := m.command("go env GOVERSION", m.d.goCmd, "env", "GOVERSION")
	if m.stopped("go env GOVERSION") {
		return
	}
	if err != nil {
		m.fail("go env GOVERSION: %v", err)
		return
	}
	m.rep.GoVersion = strings.TrimSpace(string(out))
	engine, err := m.d.engine(m.ctx, filepath.Join(m.root, "bin"))
	if m.stopped("the engine download") {
		return
	}
	if err != nil {
		m.fail("obtaining the engine: %v", err)
		return
	}
	m.rep.Engine = engine
	if !m.baseline() {
		return
	}
	candidates, ok := m.engineRun(module, excluded, true)
	if !ok {
		return
	}
	m.rep.Sites = candidates
	if !slices.ContainsFunc(candidates, func(s Site) bool { return s.EngineStatus == statusRunnable }) {
		m.rep.Verdict = verdictUnmeasured
		if len(candidates) == 0 {
			m.fail("the selected files have no %s site", operator)
		} else {
			m.fail("no test of %s covers a candidate site", m.rep.TestedPackages)
		}
		return
	}
	results, ok := m.engineRun(module, excluded, false)
	if !ok {
		return
	}
	if err := compareRuns(candidates, results); err != nil {
		m.fail("%v", err)
		return
	}
	m.rep.Sites = results
	m.rep.Counts = countSites(results)
	m.rep.Verdict = verdictComplete
}

// copyCheckout copies the tracked and untracked, not ignored, files of repo,
// records the source, and returns the snapshot of the checkout.
func (m *measurement) copyCheckout(repo string) (string, error) {
	rev, err := gitOutput(repo, "rev-parse", "HEAD")
	if err != nil {
		return "", err
	}
	m.rep.Source.Revision = strings.TrimSpace(rev)
	status, err := gitOutput(repo, "--no-optional-locks", "status", "--porcelain=v1", "--untracked-files=all")
	if err != nil {
		return "", err
	}
	m.rep.Source.DirtyPaths = []string{}
	for _, line := range strings.Split(strings.TrimRight(status, "\n"), "\n") {
		if len(line) > 3 {
			m.rep.Source.DirtyPaths = append(m.rep.Source.DirtyPaths, line[3:])
		}
	}
	m.rep.Source.Dirty = len(m.rep.Source.DirtyPaths) > 0
	files, err := checkoutFiles(repo)
	if err != nil {
		return "", err
	}
	for _, rel := range files {
		if err := copyFile(filepath.Join(repo, rel), filepath.Join(m.src, rel)); err != nil {
			return "", err
		}
	}
	if err := containLinks(m.src, files); err != nil {
		return "", err
	}
	return snapshot(repo)
}

// containLinks refuses a copied symbolic link that is absolute, leaves the
// copy, or does not resolve to a copied file or directory. Such a link would
// let a test write outside the copy, for example into an ignored fixture of
// the caller's checkout, which the snapshot does not cover.
func containLinks(src string, files []string) error {
	root, err := filepath.EvalSymlinks(src)
	if err != nil {
		return err
	}
	for _, rel := range files {
		copied := filepath.Join(src, filepath.FromSlash(rel))
		info, err := os.Lstat(copied)
		if err != nil {
			return err
		}
		if info.Mode()&fs.ModeSymlink == 0 {
			continue
		}
		link, err := os.Readlink(copied)
		if err != nil {
			return err
		}
		if filepath.IsAbs(link) {
			return fmt.Errorf("the symbolic link %s points to the absolute path %s; only links inside the checkout are copied", rel, link)
		}
		if lexical := path.Join(path.Dir(rel), filepath.ToSlash(link)); lexical == ".." || strings.HasPrefix(lexical, "../") {
			return fmt.Errorf("the symbolic link %s points to %s, outside the checkout", rel, link)
		}
		resolved, err := filepath.EvalSymlinks(copied)
		if err != nil {
			return fmt.Errorf("the symbolic link %s (%s) does not resolve to a copied file: %w", rel, link, err)
		}
		if inside, err := filepath.Rel(root, resolved); err != nil || inside == ".." || strings.HasPrefix(inside, ".."+string(filepath.Separator)) {
			return fmt.Errorf("the symbolic link %s (%s) resolves outside the checkout", rel, link)
		}
	}
	return nil
}

// checkoutFiles lists the tracked and untracked, not ignored, files that exist.
func checkoutFiles(repo string) ([]string, error) {
	out, err := gitOutput(repo, "ls-files", "-z", "--cached", "--others", "--exclude-standard")
	if err != nil {
		return nil, err
	}
	var files []string
	for _, rel := range strings.Split(out, "\x00") {
		if rel == "" || slices.Contains(files, rel) {
			continue
		}
		if _, err := os.Lstat(filepath.Join(repo, rel)); errors.Is(err, fs.ErrNotExist) {
			continue // deleted in the checkout
		} else if err != nil {
			return nil, err
		}
		files = append(files, rel)
	}
	sort.Strings(files)
	return files, nil
}

// snapshot hashes the checkout's status and the content of its files, to
// show that a run did not write to it.
func snapshot(repo string) (string, error) {
	h := sha256.New()
	status, err := gitOutput(repo, "--no-optional-locks", "status", "--porcelain=v1", "--untracked-files=all")
	if err != nil {
		return "", err
	}
	_, _ = io.WriteString(h, status)
	files, err := checkoutFiles(repo)
	if err != nil {
		return "", err
	}
	for _, rel := range files {
		_, _ = fmt.Fprintf(h, "\x00%s\x00", rel)
		if err := hashFile(h, filepath.Join(repo, rel)); err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func hashFile(w io.Writer, name string) error {
	info, err := os.Lstat(name)
	if err != nil {
		return err
	}
	if info.Mode()&fs.ModeSymlink != 0 {
		link, err := os.Readlink(name)
		_, _ = io.WriteString(w, link)
		return err
	}
	f, err := os.Open(name)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	_, err = io.Copy(w, f)
	return err
}

func copyFile(from, to string) error {
	info, err := os.Lstat(from)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(to), 0o755); err != nil {
		return err
	}
	if info.Mode()&fs.ModeSymlink != 0 {
		link, err := os.Readlink(from)
		if err != nil {
			return err
		}
		return os.Symlink(link, to)
	}
	if !info.Mode().IsRegular() {
		return nil // a submodule or another non-file entry
	}
	data, err := os.ReadFile(from)
	if err != nil {
		return err
	}
	return os.WriteFile(to, data, info.Mode().Perm()|0o200)
}

// inspectCopy checks the target and the files in the copy, and returns the
// module path and the other non-test Go files of the subtree, relative to the
// target.
func (m *measurement) inspectCopy() (string, []string, error) {
	gomod, err := os.ReadFile(filepath.Join(m.src, "go.mod"))
	if err != nil {
		return "", nil, fmt.Errorf("the checkout root has no go.mod: %w", err)
	}
	module := ""
	for _, line := range strings.Split(string(gomod), "\n") {
		if fields := strings.Fields(line); len(fields) == 2 && fields[0] == "module" {
			module = strings.Trim(fields[1], `"`)
		}
	}
	if module == "" {
		return "", nil, errors.New("go.mod has no module line")
	}
	targetDir := filepath.Join(m.src, filepath.FromSlash(m.o.target))
	if info, err := os.Stat(targetDir); err != nil || !info.IsDir() {
		return "", nil, fmt.Errorf("the target %s is not a directory of the checkout", m.o.target)
	}
	for _, f := range m.o.files {
		if info, err := os.Stat(filepath.Join(m.src, filepath.FromSlash(f))); err != nil || !info.Mode().IsRegular() {
			return "", nil, fmt.Errorf("the selected file %s is not in the checkout", f)
		}
	}
	var excluded []string
	err = filepath.WalkDir(targetDir, func(p string, e fs.DirEntry, err error) error {
		if err != nil || e.IsDir() || filepath.Ext(p) != ".go" || strings.HasSuffix(p, "_test.go") {
			return err
		}
		rel, err := filepath.Rel(targetDir, p)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if !slices.Contains(m.o.files, m.o.target+"/"+rel) {
			excluded = append(excluded, rel)
		}
		return nil
	})
	return module, excluded, err
}

// runEnv is the caller's environment for the copy: no workspace, no cgo, a
// read-only module graph, temporary files under root and no Gremlins
// settings other than the arguments.
func runEnv(root string) []string {
	var env []string
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(name, "GREMLINS_") || slices.Contains([]string{"GOWORK", "CGO_ENABLED", "GOFLAGS", "TMPDIR"}, name) {
			continue
		}
		env = append(env, kv)
	}
	return append(env, "GOWORK=off", "CGO_ENABLED=0", "GOFLAGS=-mod=readonly", "TMPDIR="+filepath.Join(root, "tmp"))
}

func (m *measurement) baseline() bool {
	args := []string{"test", "-count=1", m.rep.TestedPackages}
	b := &Baseline{Command: "go " + strings.Join(args, " ")}
	m.rep.Baseline = b
	start := time.Now()
	out, err := m.command("the baseline", m.d.goCmd, args...)
	b.ElapsedSeconds = time.Since(start).Seconds()
	if m.stopped("the baseline") {
		return false
	}
	if err != nil {
		m.fail("the baseline failed (%v):\n%s", err, tail(out, 40))
		return false
	}
	b.Passed = true
	return true
}

// engineRun runs Gremlins once and returns the sites of its report.
func (m *measurement) engineRun(module string, excluded []string, dryRun bool) ([]Site, bool) {
	phase := "the engine run"
	output := filepath.Join(m.root, "report.json")
	if dryRun {
		phase = "the engine dry run"
		output = filepath.Join(m.root, "candidates.json")
	}
	out, err := m.command(phase, m.rep.Engine.path, engineArgs(m.o, dryRun, excluded, output)...)
	if m.stopped(phase) {
		return nil, false
	}
	if err != nil {
		m.fail("%s failed (%v):\n%s", phase, err, tail(out, 40))
		return nil, false
	}
	if lines := errorLines(out); len(lines) > 0 {
		m.fail("%s reported errors:\n%s", phase, strings.Join(lines, "\n"))
		return nil, false
	}
	data, err := os.ReadFile(output)
	if errors.Is(err, fs.ErrNotExist) && dryRun && bytes.Contains(out, []byte("No results to report.")) {
		return []Site{}, true
	}
	if err != nil {
		m.fail("%s left no report: %v", phase, err)
		return nil, false
	}
	sites, err := parseReport(data, module, m.o.target, m.o.files, dryRun)
	if err != nil {
		m.fail("%s: %v", phase, err)
		return nil, false
	}
	return sites, true
}

// errorLines are the engine's error log lines; Gremlins logs a failed
// mutation or rollback this way and carries on.
func errorLines(out []byte) []string {
	var lines []string
	sc := bufio.NewScanner(bytes.NewReader(out))
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		if strings.HasPrefix(strings.TrimSpace(sc.Text()), "ERROR") {
			lines = append(lines, sc.Text())
		}
	}
	return lines
}

func tail(out []byte, n int) string {
	lines := strings.Split(strings.TrimRight(string(out), "\n"), "\n")
	if len(lines) > n {
		lines = lines[len(lines)-n:]
	}
	return strings.Join(lines, "\n")
}

// command runs name in the copy with the run's environment and returns its
// combined output. When the context ends first, it terminates the command
// and every process the command started.
func (m *measurement) command(phase, name string, args ...string) ([]byte, error) {
	if err := os.MkdirAll(filepath.Join(m.root, "tmp"), 0o755); err != nil {
		return nil, err
	}
	cmd := exec.Command(name, args...)
	cmd.Dir = m.src
	cmd.Env = m.env
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	// A process that escaped termination and still holds the output must
	// not hold the run.
	cmd.WaitDelay = 5 * time.Second
	startOptions(cmd)
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("%s: %w", phase, err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		return out.Bytes(), err
	case <-m.ctx.Done():
		m.killed = append(m.killed, terminateTree(cmd.Process)...)
		_ = <-done
		return out.Bytes(), m.ctx.Err()
	}
}

// cleanup waits up to ten seconds for every terminated process to go, then
// removes the temporary directory.
func (m *measurement) cleanup() {
	deadline := time.Now().Add(10 * time.Second)
	for {
		m.survived = slices.DeleteFunc(slices.Clone(m.killed), func(pid int) bool { return !alive(pid) })
		if len(m.survived) == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	removed := "temporary directory removed"
	if err := os.RemoveAll(m.root); err != nil {
		m.fail("removing the temporary directory: %v", err)
		removed = "temporary directory not removed"
	}
	switch {
	case len(m.survived) > 0:
		m.fail("processes %v outlived their termination", m.survived)
		m.rep.Cleanup = fmt.Sprintf("%s; %d terminated processes still running", removed, len(m.survived))
	case len(m.killed) > 0:
		m.rep.Cleanup = fmt.Sprintf("%s; %d processes terminated", removed, len(m.killed))
	default:
		m.rep.Cleanup = removed
	}
}

func gitOutput(dir string, args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(stderr.String()))
	}
	return string(out), nil
}
