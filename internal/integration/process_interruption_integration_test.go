//go:build integration && ci_optional && ci_batch_process_interruption

//ci: timeout=19m job-timeout=30 image-roles=essential,client

package integration_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/containerd/errdefs"
	"github.com/google/uuid"
	"github.com/moby/moby/api/types/container"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
)

const (
	interruptionVictimEnv = "CTG_INTERRUPTION_VICTIM"
	interruptionDirEnv    = "CTG_INTERRUPTION_DIR"
	sessionLabel          = "org.testcontainers.sessionId"
	bystanderLabel        = "org.testcontainers.ceph.interruption-bystander"
	// Ryuk waits 10s for its owner to reconnect, then removes the session.
	interruptionWindow = 2 * time.Minute
	// The real test timeout of a timeout victim: cluster start and the
	// ready checkpoint fit in it with margin on a hosted runner.
	interruptionTestTimeout = 4 * time.Minute
)

// interruptionCase is one victim: the termination of its fixture-owning
// process and the checkpoint where it happens. Creation interrupts ceph.Run
// once its first container exists (the network and the run volume already
// do); ready interrupts a started cluster after real RADOS I/O.
type interruptionCase struct{ termination, checkpoint string }

// Two rounds of interruptions, each followed by a fresh fixture on the same
// engine. The termination by checkpoint product is not covered.
var interruptionRounds = [][]interruptionCase{
	{{"sigkill", "creation"}, {"sigkill", "ready"}},
	{{"timeout", "ready"}, {"panic", "ready"}},
}

// TestFixtureProcessInterruption kills, times out or panics a separate
// fixture-owning go test process at a reached checkpoint and requires Ryuk
// to release that process's containers, bridge network and run volume, a
// pre-existing bystander to stay, and a fresh fixture to run real I/O and
// clean up on the same engine afterwards. This process creates no
// Testcontainers resource of its own: each victim and each fresh workload
// is a child with its own session.
func TestFixtureProcessInterruption(t *testing.T) {
	if mode := os.Getenv(interruptionVictimEnv); mode != "" {
		runInterruptionVictim(t, mode, os.Getenv(interruptionDirEnv))
		return
	}
	if os.Getenv("TESTCONTAINERS_RYUK_DISABLED") == "true" {
		t.Fatal("the reaper qualification needs Ryuk enabled")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 17*time.Minute)
	defer cancel()
	docker, err := testcontainers.NewDockerClientWithOpts(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = docker.Close() })
	checker := cleanupChecker(t)
	work := t.TempDir()

	bystander := createInterruptionBystander(t, ctx, docker)
	baseline := filepath.Join(work, "baseline")
	checker.run(t, "snapshot", baseline)

	var sessions []string
	for round, cases := range interruptionRounds {
		for _, c := range cases {
			outcome := interruptVictim(t, ctx, docker, filepath.Join(work, c.termination+"-"+c.checkpoint), c)
			sessions = append(sessions, outcome.Session)
			report, _ := json.Marshal(outcome)
			t.Logf("INTERRUPTION %s", report)
			if err := qualifyInterruption(c.termination, outcome); err != nil {
				t.Errorf("%v\n%s", err, outcome.Output)
			}
			if err := distinctInterruptionSessions(sessions); err != nil {
				t.Fatal(err)
			}
		}
		// No accumulated Testcontainers resource against the original
		// baseline, then a fresh fixture with real I/O on this engine, and
		// the same comparison after its ordinary cleanup.
		checker.check(t, baseline, filepath.Join(work, fmt.Sprintf("after-round-%d", round+1)))
		fresh := runFreshWorkload(t, ctx, docker, filepath.Join(work, fmt.Sprintf("fresh-%d", round+1)))
		sessions = append(sessions, fresh)
		if err := distinctInterruptionSessions(sessions); err != nil {
			t.Fatal(err)
		}
		checker.check(t, baseline, filepath.Join(work, fmt.Sprintf("after-fresh-%d", round+1)))
		present, err := bystanderInventory(ctx, docker)
		if err != nil {
			t.Fatalf("bystander inventory unknown: %v", err)
		}
		if missing := survivingBystander(bystander, present); len(missing) != 0 {
			t.Fatalf("the victims' cleanup removed the bystander: %v", missing)
		}
	}
}

// interruptVictim starts one victim, terminates it as its case says once it
// reports its checkpoint, and observes what it owned. The rescue that
// removes confirmed leftovers runs only after the verdict.
func interruptVictim(t *testing.T, ctx context.Context, docker *testcontainers.DockerClient, dir string, c interruptionCase) interruptionOutcome {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	outcome := interruptionOutcome{Case: c.termination, Checkpoint: c.checkpoint}
	timeout := 10 * time.Minute
	if c.termination == "timeout" {
		timeout = interruptionTestTimeout
	}
	victim, output := startInterruptionChild(t, dir, c.termination+":"+c.checkpoint, timeout)
	// Emergency cleanup for every path that leaves before the verdict: a
	// failed inventory, the controller deadline or any other fatal error.
	// It runs after the deferred kill below, removes only what carries the
	// victim's session label or was recorded as owned, and never turns the
	// failure into a pass. The normal path judges the reaper window first.
	judged := false
	defer func() {
		if judged {
			return
		}
		session := outcome.Session
		if session == "" {
			session = victimSession(dir)
		}
		if session != "" || !outcome.Owned.empty() {
			rescueVictimResources(t, docker, session, outcome.Owned)
		}
	}()
	exited := make(chan error, 1)
	go func() { exited <- victim.Wait() }()
	waited := false
	// The controller's own bound: whatever the victim does, it does not
	// outlive the observation.
	defer func() {
		if !waited {
			_ = syscall.Kill(-victim.Process.Pid, syscall.SIGKILL)
			_ = <-exited
		}
	}()

	checkpoint := filepath.Join(dir, "checkpoint-"+c.checkpoint+".json")
	var exitErr error
	reached := false
	deadline := time.After(timeout + time.Minute)
wait:
	for {
		select {
		case exitErr = <-exited:
			waited = true
			break wait
		case <-deadline:
			t.Fatalf("%s victim neither reached %s nor exited", c.termination, c.checkpoint)
		case <-time.After(500 * time.Millisecond):
		}
		if reached {
			continue
		}
		if _, err := os.Stat(checkpoint); err != nil {
			continue
		}
		reached = true
		// The owned identities while the owner is alive: everything its
		// session label carries, read before the termination.
		session := readInterruptionSession(t, dir)
		outcome.Session = session.Session
		owned, err := sessionInventory(ctx, docker, session.Session)
		if err != nil {
			t.Fatalf("owned resources at %s unknown: %v", c.checkpoint, err)
		}
		outcome.Owned = owned
		if err := os.WriteFile(filepath.Join(dir, interruptionObservedMark), nil, 0o644); err != nil {
			t.Fatal(err)
		}
		if c.termination == "sigkill" {
			if err := syscall.Kill(session.PID, syscall.SIGKILL); err != nil {
				t.Fatalf("kill the fixture owner %d: %v", session.PID, err)
			}
		}
	}
	outcome.Reached = reached
	outcome.Output = output.String()
	var exit *exec.ExitError
	if errors.As(exitErr, &exit) {
		outcome.ExitCode = exit.ExitCode()
	} else if exitErr != nil {
		t.Fatalf("victim wait: %v", exitErr)
	}
	_, err := os.Stat(filepath.Join(dir, "cleanup-ran"))
	outcome.CleanupRan = err == nil
	if outcome.Session != "" {
		last := observeRelease(ctx, docker, outcome.Session, outcome.Owned)
		outcome.Verdict, outcome.Detail = judgeInterruptionResources(last)
		if outcome.Verdict != interruptionReleased {
			outcome.Rescued = rescueVictimResources(t, docker, outcome.Session, outcome.Owned)
		}
		judged = true
	}
	return outcome
}

// observeRelease looks until the victim's session and recorded identities
// are gone or the window ends, and returns the last look.
func observeRelease(ctx context.Context, docker *testcontainers.DockerClient, session string, owned interruptionResources) interruptionObservation {
	end := time.Now().Add(interruptionWindow)
	for {
		var last interruptionObservation
		current, err := sessionInventory(ctx, docker, session)
		if err == nil {
			last.Session = current
			last.Recorded, err = recordedInventory(ctx, docker, owned)
		}
		if err != nil {
			last.Err = err.Error()
		}
		if (last.Err == "" && last.Session.empty() && last.Recorded.empty()) || time.Now().After(end) {
			return last
		}
		time.Sleep(2 * time.Second)
	}
}

func sessionInventory(ctx context.Context, docker *testcontainers.DockerClient, session string) (interruptionResources, error) {
	return labelledInventory(ctx, docker, sessionLabel+"="+session)
}

func bystanderInventory(ctx context.Context, docker *testcontainers.DockerClient) (interruptionResources, error) {
	return labelledInventory(ctx, docker, bystanderLabel)
}

func labelledInventory(ctx context.Context, docker *testcontainers.DockerClient, label string) (interruptionResources, error) {
	var r interruptionResources
	filter := make(mobycl.Filters).Add("label", label)
	containers, err := docker.ContainerList(ctx, mobycl.ContainerListOptions{All: true, Filters: filter})
	if err != nil {
		return r, err
	}
	networks, err := docker.NetworkList(ctx, mobycl.NetworkListOptions{Filters: filter})
	if err != nil {
		return r, err
	}
	volumes, err := docker.VolumeList(ctx, mobycl.VolumeListOptions{Filters: filter})
	if err != nil {
		return r, err
	}
	for _, c := range containers.Items {
		r.Containers = append(r.Containers, c.ID)
	}
	for _, n := range networks.Items {
		r.Networks = append(r.Networks, n.ID)
	}
	for _, v := range volumes.Items {
		r.Volumes = append(r.Volumes, v.Name)
	}
	slices.Sort(r.Containers)
	slices.Sort(r.Networks)
	slices.Sort(r.Volumes)
	return r, nil
}

// recordedInventory asks for each recorded identity by itself, so a
// resource that lost its label is still seen.
func recordedInventory(ctx context.Context, docker *testcontainers.DockerClient, owned interruptionResources) (interruptionResources, error) {
	var r interruptionResources
	present := func(err error) (bool, error) {
		if err == nil {
			return true, nil
		}
		if errdefs.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	for _, id := range owned.Containers {
		_, err := docker.ContainerInspect(ctx, id, mobycl.ContainerInspectOptions{})
		if ok, err := present(err); err != nil {
			return r, err
		} else if ok {
			r.Containers = append(r.Containers, id)
		}
	}
	for _, id := range owned.Networks {
		_, err := docker.NetworkInspect(ctx, id, mobycl.NetworkInspectOptions{})
		if ok, err := present(err); err != nil {
			return r, err
		} else if ok {
			r.Networks = append(r.Networks, id)
		}
	}
	for _, name := range owned.Volumes {
		_, err := docker.VolumeInspect(ctx, name, mobycl.VolumeInspectOptions{})
		if ok, err := present(err); err != nil {
			return r, err
		} else if ok {
			r.Volumes = append(r.Volumes, name)
		}
	}
	return r, nil
}

// rescueVictimResources removes what still carries the victim's session
// label and the identities recorded as its own, and nothing else, so later
// work on this engine is safe. It never prunes and is bounded. It reports
// whether it removed anything; a rescue never turns the verdict into a pass.
func rescueVictimResources(t *testing.T, docker *testcontainers.DockerClient, session string, owned interruptionResources) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	targets := owned
	if session != "" {
		left, err := sessionInventory(ctx, docker, session)
		if err != nil {
			t.Errorf("rescue inventory of session %s: %v", session, err)
		}
		targets = interruptionResources{
			Containers: unionIDs(owned.Containers, left.Containers),
			Networks:   unionIDs(owned.Networks, left.Networks),
			Volumes:    unionIDs(owned.Volumes, left.Volumes),
		}
	}
	removed := false
	note := func(kind, id string, err error) {
		switch {
		case err == nil:
			removed = true
			t.Logf("rescue removed %s %s", kind, id)
		case !errdefs.IsNotFound(err):
			t.Errorf("rescue %s %s: %v", kind, id, err)
		}
	}
	for _, id := range targets.Containers {
		_, err := docker.ContainerRemove(ctx, id, mobycl.ContainerRemoveOptions{Force: true})
		note("container", id, err)
	}
	for _, id := range targets.Networks {
		_, err := docker.NetworkRemove(ctx, id, mobycl.NetworkRemoveOptions{})
		note("network", id, err)
	}
	for _, name := range targets.Volumes {
		_, err := docker.VolumeRemove(ctx, name, mobycl.VolumeRemoveOptions{})
		note("volume", name, err)
	}
	return removed
}

func unionIDs(a, b []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, v := range append(append([]string{}, a...), b...) {
		if !seen[v] {
			seen[v] = true
			out = append(out, v)
		}
	}
	return out
}

// victimSession is the session a child recorded at its start, or empty when
// it recorded none; the emergency cleanup reads it without failing again.
func victimSession(dir string) string {
	var s interruptionSession
	data, err := os.ReadFile(filepath.Join(dir, "session.json"))
	if err != nil || json.Unmarshal(data, &s) != nil {
		return ""
	}
	return s.Session
}

// createInterruptionBystander creates a container, a network and a volume
// that carry the Testcontainers labels of a session no victim has and that
// no Ryuk watches. They predate the baseline and must outlive every victim.
func createInterruptionBystander(t *testing.T, ctx context.Context, docker *testcontainers.DockerClient) interruptionResources {
	t.Helper()
	labels := map[string]string{"org.testcontainers": "true", sessionLabel: "bystander-" + uuid.NewString(), bystanderLabel: "true"}
	images := harness.IntegrationImageSet(t)
	image := images.Essential
	if images.All != "" {
		image = images.All
	}
	pull, err := docker.ImagePull(ctx, image, mobycl.ImagePullOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.Copy(io.Discard, pull)
	err = errors.Join(err, pull.Close())
	if err != nil {
		t.Fatal(err)
	}
	var made interruptionResources
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		for _, id := range made.Containers {
			if _, err := docker.ContainerRemove(ctx, id, mobycl.ContainerRemoveOptions{Force: true}); err != nil {
				t.Errorf("remove bystander container: %v", err)
			}
		}
		for _, id := range made.Networks {
			if _, err := docker.NetworkRemove(ctx, id, mobycl.NetworkRemoveOptions{}); err != nil {
				t.Errorf("remove bystander network: %v", err)
			}
		}
		for _, name := range made.Volumes {
			if _, err := docker.VolumeRemove(ctx, name, mobycl.VolumeRemoveOptions{}); err != nil {
				t.Errorf("remove bystander volume: %v", err)
			}
		}
	})
	name := "ctg-interruption-bystander-" + uuid.NewString()
	network, err := docker.NetworkCreate(ctx, name, mobycl.NetworkCreateOptions{Driver: "bridge", Labels: labels})
	if err != nil {
		t.Fatal(err)
	}
	made.Networks = append(made.Networks, network.ID)
	volume, err := docker.VolumeCreate(ctx, mobycl.VolumeCreateOptions{Name: name, Driver: "local", Labels: labels})
	if err != nil {
		t.Fatal(err)
	}
	made.Volumes = append(made.Volumes, volume.Volume.Name)
	created, err := docker.ContainerCreate(ctx, mobycl.ContainerCreateOptions{
		Name:   name,
		Config: &container.Config{Image: image, Entrypoint: []string{"sleep"}, Cmd: []string{"infinity"}, Labels: labels},
		HostConfig: &container.HostConfig{NetworkMode: container.NetworkMode(name),
			Binds: []string{name + ":/var/lib/bystander"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	made.Containers = append(made.Containers, created.ID)
	if _, err := docker.ContainerStart(ctx, created.ID, mobycl.ContainerStartOptions{}); err != nil {
		t.Fatal(err)
	}
	return made
}

// startInterruptionChild runs this test in a child go test process through
// a shell that stays its parent. Testcontainers derives a session from the
// parent process, so every child gets a session of its own.
func startInterruptionChild(t *testing.T, dir, mode string, timeout time.Duration) (*exec.Cmd, *bytes.Buffer) {
	t.Helper()
	cmd := exec.Command("sh", "-c", `"$@"; exit $?`, "interruption-victim", os.Args[0],
		"-test.run=^TestFixtureProcessInterruption$", "-test.v", "-test.timeout="+timeout.String())
	cmd.Env = append(os.Environ(), interruptionVictimEnv+"="+mode, interruptionDirEnv+"="+dir)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	output := &bytes.Buffer{}
	cmd.Stdout, cmd.Stderr = output, output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	return cmd, output
}

// runFreshWorkload runs one ordinary fixture with real I/O in a child and
// requires it to pass; its own cleanup releases its resources.
func runFreshWorkload(t *testing.T, ctx context.Context, docker *testcontainers.DockerClient, dir string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	child, output := startInterruptionChild(t, dir, "fresh", 8*time.Minute)
	// Any exit but a pass leaves the child's fixture to Ryuk alone: its own
	// test timeout, a panic or a failure skips or interrupts its cleanup,
	// and the controller deadline kills it. One deferred rescue covers all
	// of them; a passed child keeps its ordinary cleanup, which the runtime
	// cleanup checker judges.
	passed := false
	defer func() {
		if passed {
			return
		}
		if session := victimSession(dir); session != "" {
			rescueVictimResources(t, docker, session, interruptionResources{})
		}
	}()
	done := make(chan error, 1)
	go func() { done <- child.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("fresh fixture on the reused engine: %v\n%s", err, output)
		}
		passed = true
	case <-ctx.Done():
		_ = syscall.Kill(-child.Process.Pid, syscall.SIGKILL)
		_ = <-done
		t.Fatalf("fresh fixture did not finish: %v\n%s", ctx.Err(), output)
	}
	if _, err := os.Stat(filepath.Join(dir, "checkpoint-ready.json")); err != nil {
		t.Fatalf("fresh fixture passed without its I/O checkpoint\n%s", output)
	}
	return readInterruptionSession(t, dir).Session
}

type interruptionSession struct {
	Session string `json:"session"`
	PID     int    `json:"pid"`
}

func readInterruptionSession(t *testing.T, dir string) interruptionSession {
	t.Helper()
	var s interruptionSession
	data, err := os.ReadFile(filepath.Join(dir, "session.json"))
	if err == nil {
		err = json.Unmarshal(data, &s)
	}
	if err != nil || s.Session == "" || s.PID <= 0 {
		t.Fatalf("victim session record: %v %q", err, data)
	}
	return s
}

// interruptionObservedMark is the file the controller writes once it has
// recorded what the victim's session owns at the checkpoint.
const interruptionObservedMark = "observed"

// runInterruptionVictim is the child: it owns one fixture, reaches its
// checkpoint, and then stops as its mode says. fresh returns normally.
func runInterruptionVictim(t *testing.T, mode, dir string) {
	termination, checkpoint, _ := strings.Cut(mode, ":")
	if mode == "fresh" {
		termination, checkpoint = "", "ready"
	}
	mark := func(name string, value any) {
		data, err := json.Marshal(value)
		if err == nil {
			err = os.WriteFile(filepath.Join(dir, name), data, 0o644)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	mark("session.json", interruptionSession{Session: testcontainers.SessionID(), PID: os.Getpid()})
	t.Cleanup(func() { mark("cleanup-ran", true) })
	stop := func() {
		mark("checkpoint-"+checkpoint+".json", map[string]string{"termination": termination})
		switch termination {
		case "sigkill", "timeout":
			// The controller kills this process, or the test timeout ends it.
			select {}
		case "panic":
			// Panic only once the controller holds the owned identities:
			// a panic that ends the process first leaves nothing to judge.
			for {
				if _, err := os.Stat(filepath.Join(dir, interruptionObservedMark)); err == nil {
					break
				}
				time.Sleep(100 * time.Millisecond)
			}
			go func() { panic(interruptionPanicText) }()
			select {}
		}
	}
	ctx := context.Background()
	image, opts := harness.IntegrationImages(t)
	if checkpoint == "creation" {
		var once sync.Once
		opts = append(opts, testcontainers.WithAdditionalLifecycleHooks(testcontainers.ContainerLifecycleHooks{
			PostCreates: []testcontainers.ContainerHook{func(context.Context, testcontainers.Container) error {
				once.Do(stop)
				return nil
			}},
		}))
	}
	cluster, err := ceph.Run(ctx, image, opts...)
	if cluster != nil {
		testcontainers.CleanupContainer(t, cluster)
	}
	if err != nil {
		t.Fatal(err)
	}
	harness.CephCommand(t, ctx, cluster, "osd", "pool", "create", "tc-interruption", "8")
	harness.CephCommand(t, ctx, cluster, "osd", "pool", "application", "enable", "tc-interruption", "rados")
	client, err := testcontainers.Run(ctx, harness.NativeClientImage(t, image), cluster.WithClient(),
		ceph.WithIdleEntrypoint(),
		testcontainers.WithWaitStrategy(wait.ForExec([]string{"ceph", "--connect-timeout", "5", "status"})),
	)
	if client != nil {
		testcontainers.CleanupContainer(t, client)
	}
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("ctg-process-interruption\n"), 512)
	if err := client.CopyToContainer(ctx, payload, "/tmp/payload", 0o600); err != nil {
		t.Fatal(err)
	}
	harness.ExecCommand(t, ctx, client, "rados", "-p", "tc-interruption", "put", "object", "/tmp/payload")
	harness.ExecCommand(t, ctx, client, "rados", "-p", "tc-interruption", "get", "object", "/tmp/read-back")
	harness.ExecCommand(t, ctx, client, "cmp", "/tmp/payload", "/tmp/read-back")
	stop()
}

// runtimeCleanupChecker runs .github/scripts/check_runtime_cleanup.py, the
// read-only before/after comparison CI uses around a batch.
type runtimeCleanupChecker struct{ script string }

func cleanupChecker(t *testing.T) runtimeCleanupChecker {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		script := filepath.Join(dir, ".github", "scripts", "check_runtime_cleanup.py")
		if _, err := os.Stat(script); err == nil {
			return runtimeCleanupChecker{script: script}
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("check_runtime_cleanup.py is not above the test's directory")
		}
		dir = parent
	}
}

func (c runtimeCleanupChecker) run(t *testing.T, action, dir string, args ...string) {
	t.Helper()
	out, err := exec.Command("python3", append([]string{c.script, action, "--directory", dir}, args...)...).CombinedOutput()
	if err != nil {
		t.Fatalf("runtime cleanup %s: %v\n%s", action, err, out)
	}
	t.Logf("runtime cleanup %s: %s", action, strings.TrimSpace(string(out)))
}

// check compares the engine with the baseline in a new directory, because
// the checker never overwrites a result.
func (c runtimeCleanupChecker) check(t *testing.T, baseline, dir string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(baseline, "before.json"))
	if err == nil {
		err = os.MkdirAll(dir, 0o755)
	}
	if err == nil {
		err = os.WriteFile(filepath.Join(dir, "before.json"), data, 0o644)
	}
	if err != nil {
		t.Fatal(err)
	}
	c.run(t, "check", dir, "--grace-seconds", "60")
}
