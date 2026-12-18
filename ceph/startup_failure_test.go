package ceph

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/containerd/errdefs"
	dockercontainer "github.com/moby/moby/api/types/container"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// startupContainer is a container handle with only an ID.
type startupContainer struct {
	testcontainers.Container
	id string
}

func (c *startupContainer) GetContainerID() string { return c.id }

// startupDockerFake answers the inspection and the log read of the startup
// context from per-ID entries and records the calls.
type startupDockerFake struct {
	states  map[string]*dockercontainer.State
	logs    map[string]string
	inspect func(ctx context.Context, id string) error
	read    func(ctx context.Context, id string) error
	calls   []string
	tails   []string
}

func (d *startupDockerFake) ContainerInspect(ctx context.Context, id string, _ mobycl.ContainerInspectOptions) (mobycl.ContainerInspectResult, error) {
	d.calls = append(d.calls, "inspect "+id)
	if d.inspect != nil {
		if err := d.inspect(ctx, id); err != nil {
			return mobycl.ContainerInspectResult{}, err
		}
	}
	state, ok := d.states[id]
	if !ok {
		return mobycl.ContainerInspectResult{}, errdefs.ErrNotFound.WithMessage("no such container")
	}
	// A TTY log is not multiplexed, so the fake returns the text as it is.
	return mobycl.ContainerInspectResult{Container: dockercontainer.InspectResponse{ID: id, State: state, Config: &dockercontainer.Config{Tty: true}}}, nil
}

func (d *startupDockerFake) ContainerLogs(ctx context.Context, id string, options mobycl.ContainerLogsOptions) (mobycl.ContainerLogsResult, error) {
	d.calls = append(d.calls, "logs "+id)
	d.tails = append(d.tails, options.Tail)
	if d.read != nil {
		if err := d.read(ctx, id); err != nil {
			return nil, err
		}
	}
	return io.NopCloser(strings.NewReader(d.logs[id])), nil
}

// fixed returns a dial that hands out docker.
func (d *startupDockerFake) fixed() startupDial {
	return func(context.Context, []startupTarget) (startupDocker, func(), string) { return d, nil, "" }
}

const startupStartedAt = "2026-12-10T01:02:03.000000004Z"

func exitedState(code int) *dockercontainer.State {
	return &dockercontainer.State{Status: dockercontainer.StateExited, ExitCode: code, StartedAt: startupStartedAt, FinishedAt: startupStartedAt}
}

func startupFailureOf(t *testing.T, err error) *StartupFailure {
	t.Helper()
	var failure *StartupFailure
	if !errors.As(err, &failure) {
		t.Fatalf("no startup context in %v", err)
	}
	return failure
}

func TestStartupContextOfARefusedFirstMonitor(t *testing.T) {
	docker := &startupDockerFake{
		states: map[string]*dockercontainer.State{"mon": exitedState(1)},
		logs:   map[string]string{"mon": "starting\ntc-ceph: unsupported: aes256k keys need ceph-authtool --key-type\n"},
	}
	refused := &OperationError{Kind: ErrUnsupported, Target: "mon.a", Err: errors.New("aes256k keys need ceph-authtool --key-type: wait until ready: container exited with code 1")}
	err := startupContext(t.Context(), time.Second, docker.fixed(), "", fmt.Errorf("run ceph monitor: %w", refused),
		[]startupTarget{{"mon.a", &startupContainer{id: "mon"}}})

	failure := startupFailureOf(t, err)
	if failure.Phase != "readiness" || len(failure.Targets) != 1 {
		t.Fatalf("failure = %+v", failure)
	}
	got := failure.Targets[0]
	if got.Target != "mon.a" || got.ContainerID != "mon" || got.Status != "exited" || got.ExitCode != 1 || got.OOMKilled || got.Unavailable != "" ||
		!strings.Contains(got.Logs, "tc-ceph: unsupported: aes256k") {
		t.Fatalf("evidence = %+v", got)
	}
	var operation *OperationError
	if !errors.Is(err, ErrUnsupported) || !errors.As(err, &operation) || operation != refused {
		t.Fatalf("the refusal is not kept: %v", err)
	}
	if !strings.HasPrefix(err.Error(), "run ceph monitor: aes256k keys") || !strings.Contains(err.Error(), "mon.a: container mon exited with code 1") {
		t.Fatalf("text = %q", err)
	}
}

func TestStartupContextOfAnExitedDaemon(t *testing.T) {
	docker := &startupDockerFake{
		states: map[string]*dockercontainer.State{"osd": exitedState(3)},
		logs:   map[string]string{"osd": "OSD bootstrap refused: block device number differs\n"},
	}
	cause := errors.New("wait until ready: container exited with code 3")
	err := startupContext(t.Context(), time.Second, docker.fixed(), "", cause, []startupTarget{{"osd.0", &startupContainer{id: "osd"}}})
	failure := startupFailureOf(t, err)
	if failure.Phase != "readiness" || failure.Targets[0].ExitCode != 3 || failure.Targets[0].Logs != "OSD bootstrap refused: block device number differs" {
		t.Fatalf("failure = %+v", failure)
	}
	if !errors.Is(err, cause) || classified(err) {
		t.Fatalf("an exited daemon changed the failure's classification: %v", err)
	}
	if got := docker.tails; len(got) != 1 || got[0] != fmt.Sprint(StartupLogLines) {
		t.Fatalf("log tails = %q", got)
	}
}

func TestStartupContextOfAReadinessTimeoutWithTheDaemonRunning(t *testing.T) {
	docker := &startupDockerFake{
		states: map[string]*dockercontainer.State{"mgr": {Status: dockercontainer.StateRunning, Running: true, StartedAt: startupStartedAt}},
		logs:   map[string]string{"mgr": "waiting for the monitors\n"},
	}
	cause := fmt.Errorf("register manager a: %w", context.DeadlineExceeded)
	err := startupContext(t.Context(), time.Second, docker.fixed(), "readiness", cause, []startupTarget{{"mgr.a", &startupContainer{id: "mgr"}}})
	failure := startupFailureOf(t, err)
	if failure.Phase != "readiness" || failure.Targets[0].Status != "running" || failure.Targets[0].Logs != "waiting for the monitors" {
		t.Fatalf("failure = %+v", failure)
	}
	if !errors.Is(err, context.DeadlineExceeded) || classified(err) {
		t.Fatalf("a timeout changed the failure's classification: %v", err)
	}
	if !strings.Contains(err.Error(), "startup context (readiness):\n  mgr.a: container mgr running\n    last log lines (redacted):\n    | waiting for the monitors") {
		t.Fatalf("text = %q", err)
	}
}

func TestStartupContextOfAContainerThatNeverStarted(t *testing.T) {
	docker := &startupDockerFake{states: map[string]*dockercontainer.State{"rgw": {Status: dockercontainer.StateCreated, StartedAt: "0001-01-01T00:00:00Z"}}}
	err := startupContext(t.Context(), time.Second, docker.fixed(), "", errors.New("start container: port is already allocated"),
		[]startupTarget{{"rgw.default", &startupContainer{id: "rgw"}}})
	failure := startupFailureOf(t, err)
	if failure.Phase != "start" || failure.Targets[0].Status != "created" || failure.Targets[0].Logs != "" {
		t.Fatalf("failure = %+v", failure)
	}
	if !strings.Contains(err.Error(), "rgw.default: container rgw created; no log lines") {
		t.Fatalf("text = %q", err)
	}
}

func TestStartupContextBeforeAContainerExists(t *testing.T) {
	docker := &startupDockerFake{}
	cause := errors.New("create container: pull access denied")
	var typedNil *testcontainers.DockerContainer
	for _, ctr := range []testcontainers.Container{nil, typedNil} {
		err := startupContext(t.Context(), time.Second, docker.fixed(), "", cause, []startupTarget{{"mon.a", ctr}})
		failure := startupFailureOf(t, err)
		want := StartupEvidence{Target: "mon.a", Unavailable: "no container was created"}
		if failure.Phase != "create" || len(failure.Targets) != 1 || failure.Targets[0] != want || !errors.Is(err, cause) {
			t.Fatalf("failure = %+v", failure)
		}
	}
	if len(docker.calls) != 0 {
		t.Fatalf("a failure before creation observed a container: %q", docker.calls)
	}
	if _, _, unreachable := dialStartupDocker(t.Context(), []startupTarget{{"mon.a", nil}}); unreachable != "no container was created" {
		t.Fatalf("dial without a container = %q", unreachable)
	}
}

func TestStartupContextKeepsTheFailureWhenInspectionIsUnavailable(t *testing.T) {
	cause := errors.New("wait until ready: context deadline exceeded")
	refused := errors.New("Cannot connect to the Docker daemon; token=abc123")
	cases := []struct {
		name        string
		docker      *startupDockerFake
		dial        func(*startupDockerFake) startupDial
		unavailable string
	}{
		{"inspection fails", &startupDockerFake{inspect: func(context.Context, string) error { return refused }},
			(*startupDockerFake).fixed, "inspect: Cannot connect to the Docker daemon; token=[REDACTED]"},
		{"container removed", &startupDockerFake{}, (*startupDockerFake).fixed, "the container was removed"},
		{"engine unreachable", &startupDockerFake{}, func(*startupDockerFake) startupDial {
			return func(context.Context, []startupTarget) (startupDocker, func(), string) {
				return nil, nil, "the Docker engine could not be reached: dial refused"
			}
		}, "the Docker engine could not be reached: dial refused"},
		{"logs fail", &startupDockerFake{states: map[string]*dockercontainer.State{"mds": exitedState(1)}, read: func(context.Context, string) error { return refused }},
			(*startupDockerFake).fixed, "logs: Cannot connect to the Docker daemon; token=[REDACTED]"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := startupContext(t.Context(), time.Second, tc.dial(tc.docker), "", cause, []startupTarget{{"mds.fs-a", &startupContainer{id: "mds"}}})
			failure := startupFailureOf(t, err)
			if got := failure.Targets[0]; got.Unavailable != tc.unavailable || got.Logs != "" {
				t.Fatalf("evidence = %+v", got)
			}
			if failure.Err != cause || !strings.HasPrefix(err.Error(), cause.Error()+"\n") || strings.Contains(err.Error(), "abc123") {
				t.Fatalf("the failure is not first and intact: %q", err)
			}
		})
	}
}

func TestStartupContextIsBoundedAfterTheCallerContextEnded(t *testing.T) {
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	var live []bool
	stall := func(ctx context.Context, _ string) error {
		live = append(live, ctx.Err() == nil)
		<-ctx.Done()
		return ctx.Err()
	}
	docker := &startupDockerFake{
		states: map[string]*dockercontainer.State{"osd": {Status: dockercontainer.StateExited, ExitCode: 137, OOMKilled: true, StartedAt: startupStartedAt}},
		read:   stall,
	}
	cause := fmt.Errorf("run ceph osd.0: %w", context.Canceled)
	start := time.Now()
	err := startupContext(ended, 50*time.Millisecond, docker.fixed(), "", cause, []startupTarget{{"osd.0", &startupContainer{id: "osd"}}})
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("collection took %s", elapsed)
	}
	failure := startupFailureOf(t, err)
	got := failure.Targets[0]
	if len(live) != 1 || !live[0] || got.Status != "exited" || !got.OOMKilled || !got.LogsTruncated ||
		!strings.HasPrefix(got.Unavailable, "logs: ") || !strings.Contains(got.Unavailable, "deadline exceeded") {
		t.Fatalf("evidence after the caller's context ended = %+v (live %v)", got, live)
	}
	// The ended call is never classified by what it observed.
	if failure.Err != cause || !errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || classified(err) {
		t.Fatalf("failure = %v", err)
	}
}

func TestStartupContextClassifiesAnObservedOutOfMemoryKill(t *testing.T) {
	docker := &startupDockerFake{states: map[string]*dockercontainer.State{
		"osd": {Status: dockercontainer.StateExited, ExitCode: 137, OOMKilled: true, StartedAt: startupStartedAt},
	}}
	cause := errors.New("wait until ready: container crashed with out-of-memory (OOMKilled)")
	err := startupContext(t.Context(), time.Second, docker.fixed(), "", cause, []startupTarget{{"osd.1", &startupContainer{id: "osd"}}})
	var operation *OperationError
	if !errors.Is(err, ErrEnvironmentUnavailable) || !errors.As(err, &operation) || operation.Target != "osd.1" || operation.Capability != "memory" || !errors.Is(err, cause) {
		t.Fatalf("an observed OOM kill is not an environment failure: %v", err)
	}
	if !strings.Contains(err.Error(), "osd.1: container osd exited with code 137, killed for lack of memory") {
		t.Fatalf("text = %q", err)
	}

	// A failure that already has a category keeps it.
	refused := &OperationError{Kind: ErrImageCapability, Capability: "python3", Err: cause}
	err = startupContext(t.Context(), time.Second, docker.fixed(), "", refused, []startupTarget{{"osd.1", &startupContainer{id: "osd"}}})
	if errors.Is(err, ErrEnvironmentUnavailable) || !errors.Is(err, ErrImageCapability) {
		t.Fatalf("an OOM kill replaced the category: %v", err)
	}
}

func TestStartupContextRedactsAndBoundsTheLogTail(t *testing.T) {
	const key = "AQBzVgxpAAAAABAAqZ0vDgPV3VyGzjYKOxkWJg=="
	var log strings.Builder
	log.WriteString("partial first line of the window " + key[:20] + "\n")
	for i := range 200 {
		fmt.Fprintf(&log, "line %03d of a daemon that writes a lot of output before it fails\n", i)
	}
	log.WriteString("\tkey = " + key + "\n")
	log.WriteString("secret_key=0123456789opaque access_key: ABCDEF\n")
	log.WriteString("+ radosgw-admin user create --access-key AKIAEXAMPLESYNTHETIC --secret-key syntheticSecret0123456789abcdefghijklmnopqrstuvwxyz\n")
	log.WriteString("+ true --password 'syntheticPrefix'\\''unmaskedTail' --secret-key=\"syntheticValue\\\" unmaskedTail\"\n")
	log.WriteString("-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASC\n-----END PRIVATE KEY-----\n")
	log.WriteString("bell\a and escape \x1b[31m end\n")
	docker := &startupDockerFake{
		states: map[string]*dockercontainer.State{"rgw": exitedState(1)},
		logs:   map[string]string{"rgw": log.String()},
	}
	err := startupContext(t.Context(), time.Second, docker.fixed(), "", errors.New("run ceph rgw.default: failed"),
		[]startupTarget{{"rgw.default", &startupContainer{id: "rgw"}}})
	got := startupFailureOf(t, err).Targets[0]
	for _, secret := range []string{key, key[:20], "0123456789opaque", "ABCDEF", "AKIAEXAMPLESYNTHETIC", "syntheticSecret", "syntheticPrefix", "syntheticValue", "unmaskedTail", "MIIEvQIBADANBgkqhkiG9w0BAQEFAASC", "\a", "\x1b"} {
		if strings.Contains(got.Logs, secret) || strings.Contains(err.Error(), secret) {
			t.Fatalf("%q is not redacted:\n%s", secret, got.Logs)
		}
	}
	if len(got.Logs) > MaxStartupLogBytes || !got.LogsTruncated || strings.HasPrefix(got.Logs, "partial") ||
		!strings.Contains(got.Logs, "key = [REDACTED]") || !strings.HasSuffix(got.Logs, "bell  and escape  [31m end") {
		t.Fatalf("logs (%d bytes, truncated %v):\n%s", len(got.Logs), got.LogsTruncated, got.Logs)
	}
	if !strings.Contains(got.Logs, "--secret-key [REDACTED]\n+ true --password [REDACTED] --secret-key=[REDACTED]\n") {
		t.Fatalf("credential lines are not masked whole on their own lines:\n%s", got.Logs)
	}
	if !strings.HasPrefix(got.Logs, "line ") {
		t.Fatalf("the bounded tail does not start with a whole line:\n%s", got.Logs)
	}
}

func TestStartupContextObservesAtMostMaxStartupTargets(t *testing.T) {
	docker := &startupDockerFake{states: map[string]*dockercontainer.State{}}
	var targets []startupTarget
	for i := range MaxStartupTargets + 2 {
		id := fmt.Sprintf("osd%d", i)
		docker.states[id] = &dockercontainer.State{Status: dockercontainer.StateRunning, Running: true, StartedAt: startupStartedAt}
		targets = append(targets, startupTarget{fmt.Sprintf("osd.%d", i), &startupContainer{id: id}})
	}
	err := startupContext(t.Context(), time.Second, docker.fixed(), "readiness", errors.New("wait for osd up/in"), targets)
	failure := startupFailureOf(t, err)
	if len(failure.Targets) != MaxStartupTargets || failure.Targets[MaxStartupTargets-1].Target != fmt.Sprintf("osd.%d", MaxStartupTargets-1) {
		t.Fatalf("targets = %+v", failure.Targets)
	}
	if len(docker.calls) != 2*MaxStartupTargets {
		t.Fatalf("calls = %q", docker.calls)
	}
}

func TestStartupContextCollectsNothingWithoutAFailureAndOnce(t *testing.T) {
	dialed := 0
	dial := func(context.Context, []startupTarget) (startupDocker, func(), string) {
		dialed++
		return nil, nil, "unused"
	}
	if err := startupContext(t.Context(), time.Second, dial, "", nil, []startupTarget{{"mon.a", &startupContainer{id: "mon"}}}); err != nil || dialed != 0 {
		t.Fatalf("a successful start collected: err %v, dials %d", err, dialed)
	}
	first := startupContext(t.Context(), time.Second, dial, "", errors.New("failed"), []startupTarget{{"osd.0", &startupContainer{id: "osd"}}})
	again := startupContext(t.Context(), time.Second, dial, "readiness", fmt.Errorf("start initial OSDs: %w", first), []startupTarget{{"osd.0", &startupContainer{id: "osd"}}})
	if dialed != 1 || !errors.Is(again, first) || strings.Count(again.Error(), "startup context") != 1 {
		t.Fatalf("a startup context was collected twice: dials %d, %q", dialed, again)
	}
}

func TestQuietKeepsTheStartupContext(t *testing.T) {
	native := &NativeFailure{Program: "ceph", ExitCode: 1, Errno: "ENOENT", Reason: "raw native output"}
	startup := &StartupFailure{Phase: "readiness", Targets: []StartupEvidence{{Target: "mds.fs-a", ContainerID: "mds", Status: "exited", ExitCode: 1}}, Err: native}
	err := quiet(errors.New("start initial MDS service"), fmt.Errorf("start mds: %w", startup))
	text := err.Error()
	if !strings.HasPrefix(text, "start initial MDS service\nstartup context (readiness):") || strings.Contains(text, "raw native output") {
		t.Fatalf("text = %q", text)
	}
	failure := startupFailureOf(t, err)
	var kept *NativeFailure
	if failure.Targets[0].Target != "mds.fs-a" || !errors.Is(err, ErrNativeFailure) || !errors.As(err, &kept) || kept.Reason != "" {
		t.Fatalf("quiet error = %#v", err)
	}
}

func TestNativeRedactionMasksCompleteCredentialValues(t *testing.T) {
	const secret = "syntheticSecret0123456789"
	for _, line := range []string{
		"--secret-key " + secret,
		"+ radosgw-admin user create --uid u --access-key " + secret + " --secret-key " + secret,
		"radosgw-admin realm pull --url http://gw:8080 --access-key " + secret + " --secret " + secret,
		"radosgw-admin user modify --access_key " + secret + " --secret_key '" + secret + " unmaskedTail'",
		`radosgw-admin key create --secret-key "` + secret + ` unmaskedTail" --uid u`,
		"ceph --name client.admin --key " + secret + " status",
		"tool -password\t" + secret,
		"tool --token " + secret + " --TOKEN " + secret,
		// An unterminated quote masks to the end of the line.
		`tool --secret-key "` + secret + " unmaskedTail",
		// The xtrace form of a value that contains an apostrophe.
		`+ true --password '` + secret + `'\''unmaskedTail'`,
		`+ tool --secret-key "` + secret + `\" unmaskedTail"`,
		`+ tool --secret-key=` + secret + `\ unmaskedTail`,
		"+ tool --secret-key='" + secret + " unmaskedTail'",
		`+ tool --key="` + secret + ` unmaskedTail"'more unmaskedTail'`,
		"+ SECRET_KEY='" + secret + " unmaskedTail' radosgw-admin user list",
		`{"user": "u", "password": "` + secret + ` unmaskedTail", "token": "` + secret + `"}`,
		"secret_key: '" + secret + " unmaskedTail'",
	} {
		got := redactNativeLine(line)
		if strings.Contains(got, "synthetic") || strings.Contains(got, "unmaskedTail") || !strings.Contains(got, "[REDACTED]") {
			t.Errorf("redactNativeLine(%q) = %q", line, got)
		}
	}
	for line, want := range map[string]string{
		`radosgw-admin key create --secret-key "a b" --uid u`: `radosgw-admin key create --secret-key [REDACTED] --uid u`,
		`+ true --password 'a'\''b' --uid u`:                  `+ true --password [REDACTED] --uid u`,
		"+ tool --secret-key='a b' --uid u":                   "+ tool --secret-key=[REDACTED] --uid u",
		"+ SECRET_KEY='a b' radosgw-admin user list":          "+ SECRET_KEY=[REDACTED] radosgw-admin user list",
		`{"user": "u", "password": "a b", "pool": "p"}`:       `{"user": "u", "password": [REDACTED] "pool": "p"}`,
		"--access-key A --secret-key B --uid u":               "--access-key [REDACTED] --secret-key [REDACTED] --uid u",
	} {
		if got := redactNativeLine(line); got != want {
			t.Errorf("redactNativeLine(%q) = %q, want %q", line, got, want)
		}
	}
	for _, line := range []string{
		"ceph --keyring /etc/ceph/ceph.client.admin.keyring status",
		"rbd create --key-type aes pool/image",
		"radosgw-admin user info --uid secret",
		"monkey token-bucket accesskey",
		`{"user": "u", "pool": "p"}`,
	} {
		if got := redactNativeLine(line); got != line {
			t.Errorf("redactNativeLine(%q) = %q, want it unchanged", line, got)
		}
	}
}
