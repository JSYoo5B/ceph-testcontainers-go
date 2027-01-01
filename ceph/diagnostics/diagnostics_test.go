package diagnostics

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/netip"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidence"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	dockercontainer "github.com/moby/moby/api/types/container"
	dockernetwork "github.com/moby/moby/api/types/network"
	dockerclient "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

type diagnosticsTestContainer struct {
	testcontainers.Container
	id   string
	exec func(context.Context, []string, ...tcexec.ProcessOption) (int, io.Reader, error)
}

func (c *diagnosticsTestContainer) GetContainerID() string { return c.id }

func (c *diagnosticsTestContainer) Exec(ctx context.Context, argv []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if c.exec != nil {
		return c.exec(ctx, argv, opts...)
	}
	return 0, strings.NewReader(diagnosticsSupervisorResult("native observation", 0, false, false)), nil
}

type diagnosticsTestDocker struct {
	inspect func(context.Context, string, dockerclient.ContainerInspectOptions) (dockerclient.ContainerInspectResult, error)
	logs    func(context.Context, string, dockerclient.ContainerLogsOptions) (dockerclient.ContainerLogsResult, error)
	network func(context.Context, string, dockerclient.NetworkInspectOptions) (dockerclient.NetworkInspectResult, error)
}

func (d diagnosticsTestDocker) ContainerInspect(ctx context.Context, id string, opts dockerclient.ContainerInspectOptions) (dockerclient.ContainerInspectResult, error) {
	if d.inspect != nil {
		return d.inspect(ctx, id, opts)
	}
	return dockerclient.ContainerInspectResult{Container: dockercontainer.InspectResponse{ID: id, Config: &dockercontainer.Config{Tty: true}, State: &dockercontainer.State{Running: true}}}, nil
}

func (d diagnosticsTestDocker) ContainerLogs(ctx context.Context, id string, opts dockerclient.ContainerLogsOptions) (dockerclient.ContainerLogsResult, error) {
	if d.logs != nil {
		return d.logs(ctx, id, opts)
	}
	return io.NopCloser(strings.NewReader("daemon log")), nil
}

func (d diagnosticsTestDocker) NetworkInspect(ctx context.Context, id string, opts dockerclient.NetworkInspectOptions) (dockerclient.NetworkInspectResult, error) {
	if d.network != nil {
		return d.network(ctx, id, opts)
	}
	return dockerclient.NetworkInspectResult{Network: dockernetwork.Inspect{Network: dockernetwork.Network{ID: id, Name: "public", Driver: "bridge"}}}, nil
}

// diagnosticsSupervisorResult is the supervisor's report of a diagnostic query
// whose output went to stdout.
func diagnosticsSupervisorResult(output string, exit int, timedOut, clipped bool) string {
	return diagnosticsSupervisorStreams(output, "", exit, timedOut, clipped)
}

// diagnosticsSupervisorStreams is the supervisor's report with both streams.
func diagnosticsSupervisorStreams(stdout, stderr string, exit int, timedOut, clipped bool) string {
	data, _ := json.Marshal(map[string]any{"schema_version": 1,
		"stdout": base64.StdEncoding.EncodeToString([]byte(stdout)), "stderr": base64.StdEncoding.EncodeToString([]byte(stderr)),
		"exit_code": exit, "timed_out": timedOut, "stdout_truncated": clipped, "stderr_truncated": false})
	return string(data)
}

func diagnosticsUnitConfig(t *testing.T) Config {
	t.Helper()
	config, err := normalizeDiagnosticsConfig(Config{Timeout: time.Second, OperationTimeout: 200 * time.Millisecond, MaxOutputBytes: 4096})
	if err != nil {
		t.Fatal(err)
	}
	return config
}

func diagnosticsUnitReport() *Report {
	return &Report{SchemaVersion: 1, StartedAt: time.Now().UTC()}
}

func TestDiagnosticsConfigLimits(t *testing.T) {
	defaults, err := normalizeDiagnosticsConfig(Config{})
	if err != nil || defaults.Timeout != time.Minute || defaults.OperationTimeout != 10*time.Second || defaults.MaxOutputBytes != 64<<10 || defaults.LogTail != 1000 || defaults.Concurrency != 4 || defaults.MaxContainers != 128 {
		t.Fatalf("unexpected defaults: %+v, %v", defaults, err)
	}
	cases := []struct {
		name   string
		config Config
	}{
		{"negative-total-timeout", Config{Timeout: -1}},
		{"excess-total-timeout", Config{Timeout: 5*time.Minute + 1}},
		{"negative-probe-timeout", Config{OperationTimeout: -1}},
		{"excess-probe-timeout", Config{OperationTimeout: time.Minute + 1}},
		{"negative-bytes", Config{MaxOutputBytes: -1}},
		{"excess-bytes", Config{MaxOutputBytes: 1<<20 + 1}},
		{"negative-tail", Config{LogTail: -1}},
		{"excess-tail", Config{LogTail: 10001}},
		{"negative-workers", Config{Concurrency: -1}},
		{"excess-workers", Config{Concurrency: 9}},
		{"negative-containers", Config{MaxContainers: -1}},
		{"excess-containers", Config{MaxContainers: 129}},
		{"excess-extras", Config{AdditionalContainers: make([]Target, 65)}},
		{"excess-secret-count", Config{RedactValues: make([]string, 129)}},
		{"excess-secret-size", Config{RedactValues: []string{strings.Repeat("s", 4097)}}},
		{"long-role", Config{AdditionalContainers: []Target{{Role: strings.Repeat("r", 65)}}}},
		{"long-name", Config{AdditionalContainers: []Target{{Name: strings.Repeat("n", 129)}}}},
		{"nul-role", Config{AdditionalContainers: []Target{{Role: "client\x00"}}}},
		{"newline-name", Config{AdditionalContainers: []Target{{Name: "client\nother"}}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := normalizeDiagnosticsConfig(tc.config); err == nil {
				t.Fatal("invalid input accepted")
			}
		})
	}
	for _, config := range []Config{
		{Timeout: 1, OperationTimeout: 1, MaxOutputBytes: 1, LogTail: 1, Concurrency: 1, MaxContainers: 1},
		{Timeout: 5 * time.Minute, OperationTimeout: time.Minute, MaxOutputBytes: 1 << 20, LogTail: 10000, Concurrency: 8, MaxContainers: 128, AdditionalContainers: make([]Target, 64), RedactValues: make([]string, 128)},
	} {
		if _, err := normalizeDiagnosticsConfig(config); err != nil {
			t.Fatalf("valid boundary rejected: %v", err)
		}
	}
}

func TestDiagnosticsTypedNilHandlesRemainInspectable(t *testing.T) {
	var missing *diagnosticsTestContainer
	// The cluster's inventory has normalized its own typed-nil handles.
	inventory := evidence.Inventory{Members: []evidence.Member{{Role: "mon", Name: "joining"}, {Role: "rgw", Name: "rgw:partial"}}}
	config := diagnosticsUnitConfig(t)
	config.AdditionalContainers = []Target{{Role: "mirror", Name: "failed-mirror", Container: missing}}
	snapshot, _ := evidence.SnapshotOf(inventory, nil, config.AdditionalContainers, config.RedactValues, config.MaxContainers)
	foundExtra, foundOwned := false, false
	for _, target := range snapshot.Containers {
		if target.Container != nil {
			t.Fatalf("snapshot retained a typed-nil handle: %+v", target)
		}
		foundExtra = foundExtra || target.Role == "mirror" && target.Name == "failed-mirror"
		foundOwned = foundOwned || target.Role == "rgw" && target.Name == "rgw:partial"
	}
	if !foundExtra || !foundOwned {
		t.Fatalf("missing owned or caller-owned creation attempts were discarded: %+v", snapshot.Containers)
	}
	var queries atomic.Int32
	docker := diagnosticsTestDocker{inspect: func(context.Context, string, dockerclient.ContainerInspectOptions) (dockerclient.ContainerInspectResult, error) {
		queries.Add(1)
		return dockerclient.ContainerInspectResult{}, nil
	}}
	report, err := collectDiagnostics(t.Context(), config, snapshot, docker, diagnosticsUnitReport())
	if err == nil || report.Complete || queries.Load() != 0 {
		t.Fatalf("missing handles claimed success or queried Docker: complete=%v, queries=%d, err=%v", report.Complete, queries.Load(), err)
	}
	for _, artifact := range report.Artifacts {
		if artifact.Error == "" || artifact.Data != "" {
			t.Fatalf("missing handle did not retain an explicit artifact failure: %+v", artifact)
		}
	}
}

func TestDiagnosticsInspectAllowlist(t *testing.T) {
	inspection := dockercontainer.InspectResponse{
		ID: "owned", Name: "node", Image: "image-id", Path: "private-command", Args: []string{"private-argument"},
		Config:     &dockercontainer.Config{Image: "public-image", Env: []string{"SECRET=private-env"}, Cmd: []string{"private-cmd"}, Labels: map[string]string{"private-label": "private-value"}},
		State:      &dockercontainer.State{Running: false, ExitCode: 7, OOMKilled: true, Error: "private-state-error", Health: &dockercontainer.Health{Log: []*dockercontainer.HealthcheckResult{{Output: "private-health-output"}}}},
		HostConfig: &dockercontainer.HostConfig{NetworkMode: "host", Binds: []string{"private-host-path:/data"}},
		Mounts:     []dockercontainer.MountPoint{{Source: "private-mount"}},
	}
	data, err := json.Marshal(diagnosticContainerInspection(inspection))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "private-") || !strings.Contains(string(data), `"exit_code":7`) || !strings.Contains(string(data), `"oom_killed":true`) || !strings.Contains(string(data), `"network_mode":"host"`) {
		t.Fatalf("inspect leaked excluded fields or lost failure state: %s", data)
	}
	nw := dockernetwork.Inspect{
		Network:    dockernetwork.Network{ID: "network", Name: "public", Driver: "bridge", Options: map[string]string{"private-option": "secret"}, Labels: map[string]string{"private-label": "secret"}, IPAM: dockernetwork.IPAM{Config: []dockernetwork.IPAMConfig{{Subnet: netip.MustParsePrefix("172.30.0.0/24"), Gateway: netip.MustParseAddr("172.30.0.1")}}}},
		Containers: map[string]dockernetwork.EndpointResource{"owned": {Name: "owned-node"}, "external": {Name: "explicit-client"}, "foreign": {Name: "private-foreign-node"}},
	}
	data, err = json.Marshal(diagnosticNetworkInspection(nw, map[string]bool{"owned": true, "external": true}))
	if err != nil || strings.Contains(string(data), "private-") || strings.Contains(string(data), "foreign") || !strings.Contains(string(data), "explicit-client") || !strings.Contains(string(data), "172.30.0.0/24") {
		t.Fatalf("network inspect leaked unselected endpoints or dropped selected subnet: %s, %v", data, err)
	}
}

type diagnosticsCloseReader struct {
	io.Reader
	closed atomic.Int32
}

func (r *diagnosticsCloseReader) Close() error { r.closed.Add(1); return nil }

type diagnosticsByteReader struct{ io.Reader }

func (r diagnosticsByteReader) Read(p []byte) (int, error) {
	if len(p) > 1 {
		p = p[:1]
	}
	return r.Reader.Read(p)
}

func diagnosticsFrame(kind byte, data string) []byte {
	header := make([]byte, 8)
	header[0] = kind
	binary.BigEndian.PutUint32(header[4:], uint32(len(data)))
	return append(header, data...)
}

func TestDiagnosticLogsBoundsAndFrames(t *testing.T) {
	hugeHeader := make([]byte, 8)
	hugeHeader[0] = 1
	binary.BigEndian.PutUint32(hugeHeader[4:], ^uint32(0))
	cases := []struct {
		name      string
		tty       bool
		input     []byte
		want      string
		truncated bool
		wantErr   bool
	}{
		{"tty-tail", true, []byte("old-last"), "last", true, false},
		{"exact-bound", true, []byte("last"), "last", false, false},
		{"split-mux-tail", false, append(diagnosticsFrame(1, "old-"), diagnosticsFrame(2, "last")...), "last", true, false},
		{"empty", false, nil, "", false, false},
		{"huge-advertised-frame", false, append(hugeHeader, []byte("x")...), "x", false, true},
		{"short-header", false, []byte{1, 0}, "", false, true},
		{"invalid-frame-kind", false, diagnosticsFrame(3, "daemon-error"), "", false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			config := diagnosticsUnitConfig(t)
			config.MaxOutputBytes, config.LogTail = 4, 7
			reader := &diagnosticsCloseReader{Reader: diagnosticsByteReader{bytes.NewReader(tc.input)}}
			docker := diagnosticsTestDocker{
				inspect: func(_ context.Context, _ string, opts dockerclient.ContainerInspectOptions) (dockerclient.ContainerInspectResult, error) {
					if opts.Size {
						t.Error("expensive container size inspection requested")
					}
					return dockerclient.ContainerInspectResult{Container: dockercontainer.InspectResponse{Config: &dockercontainer.Config{Tty: tc.tty}}}, nil
				},
				logs: func(_ context.Context, id string, opts dockerclient.ContainerLogsOptions) (dockerclient.ContainerLogsResult, error) {
					if id != "owned" || !opts.ShowStdout || !opts.ShowStderr || opts.Follow || opts.Details || opts.Tail != "7" {
						t.Errorf("logs were not bounded read-only tail requests: %s, %+v", id, opts)
					}
					return reader, nil
				},
			}
			output, clipped, err := diagnosticLogs(t.Context(), docker, "owned", config)
			if output != tc.want || clipped != tc.truncated || (err != nil) != tc.wantErr || reader.closed.Load() == 0 {
				t.Fatalf("unexpected log result: %q, clipped=%v, closed=%d, err=%v", output, clipped, reader.closed.Load(), err)
			}
		})
	}
}

type diagnosticsBlockingReader struct {
	closed chan struct{}
	once   sync.Once
	exited chan struct{}
}

func (r *diagnosticsBlockingReader) Read([]byte) (int, error) {
	<-r.closed
	close(r.exited)
	return 0, io.ErrClosedPipe
}

func (r *diagnosticsBlockingReader) Close() error {
	r.once.Do(func() { close(r.closed) })
	return nil
}

func TestDiagnosticLogsCancelClosesBlockedStream(t *testing.T) {
	reader := &diagnosticsBlockingReader{closed: make(chan struct{}), exited: make(chan struct{})}
	docker := diagnosticsTestDocker{logs: func(context.Context, string, dockerclient.ContainerLogsOptions) (dockerclient.ContainerLogsResult, error) {
		return reader, nil
	}}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, _, err := diagnosticLogs(ctx, docker, "owned", diagnosticsUnitConfig(t))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("stream cancellation cause lost: %v", err)
	}
	select {
	case <-reader.exited:
	default:
		t.Fatal("blocked stream reader did not finish before return")
	}
}

func TestDiagnosticCephCommandProtocol(t *testing.T) {
	cases := []struct {
		name      string
		result    string
		code      int
		want      string
		truncated bool
		wantErr   bool
		deadline  bool
	}{
		{"success", diagnosticsSupervisorResult("abc", 0, false, false), 0, "abc", false, false, false},
		{"native-failure-retains-output", diagnosticsSupervisorResult("abc", 2, false, false), 0, "abc", false, true, false},
		{"timeout-retains-output", diagnosticsSupervisorResult("abc", -9, true, false), 0, "abc", false, true, true},
		{"native-clipped", diagnosticsSupervisorResult("abc", 0, false, true), 0, "abc", true, false, false},
		{"oversize-output", diagnosticsSupervisorResult("abcdef", 0, false, false), 0, "abcd", true, false, false},
		{"stderr-follows-stdout", diagnosticsSupervisorStreams("ab", "c", 0, false, false), 0, "abc", false, false, false},
		{"missing-exit", `{"schema_version":1,"stdout":"YWJj","stderr":"","timed_out":false,"stdout_truncated":false,"stderr_truncated":false}`, 0, "", false, true, false},
		{"null-exit", `{"schema_version":1,"stdout":"YWJj","stderr":"","exit_code":null,"timed_out":false,"stdout_truncated":false,"stderr_truncated":false}`, 0, "", false, true, false},
		{"missing-stdout", `{"schema_version":1,"stderr":"","exit_code":0,"timed_out":false,"stdout_truncated":false,"stderr_truncated":false}`, 0, "", false, true, false},
		{"null-timeout", `{"schema_version":1,"stdout":"YWJj","stderr":"","exit_code":0,"timed_out":null,"stdout_truncated":false,"stderr_truncated":false}`, 0, "", false, true, false},
		{"wrong-schema", `{"schema_version":2,"stdout":"YWJj","stderr":"","exit_code":0,"timed_out":false,"stdout_truncated":false,"stderr_truncated":false}`, 0, "", false, true, false},
		{"invalid-json", `{"stdout":`, 0, "", false, true, false},
		{"invalid-base64", `{"schema_version":1,"stdout":"???","stderr":"","exit_code":0,"timed_out":false,"stdout_truncated":false,"stderr_truncated":false}`, 0, "", false, true, false},
		{"supervisor-failure", "private-supervisor-stderr", 9, "", false, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			control := &diagnosticsTestContainer{exec: func(_ context.Context, argv []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
				if len(argv) != 12 || !slices.Equal(argv[:3], []string{"python3", "-c", supervised.Script}) || argv[3] != "4" || argv[4] != "4" || !slices.Equal(argv[6:], []string{"ceph", "--connect-timeout", "2", "status", "--format", "json"}) || len(opts) != 2 {
					t.Fatalf("supervisor did not receive the bounded fixed argv: %v", argv)
				}
				seconds, err := strconv.ParseFloat(argv[5], 64)
				if err != nil || seconds <= 0 || seconds > 0.75 {
					t.Fatalf("supervisor deadline outside caller budget: %q, %v", argv[4], err)
				}
				return tc.code, strings.NewReader(tc.result), nil
			}}
			output, clipped, err := diagnosticCephCommand(ctx, control, []string{"status", "--format", "json"}, 4)
			if output != tc.want || clipped != tc.truncated || (err != nil) != tc.wantErr || tc.deadline && !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("unexpected supervisor result: %q, clipped=%v, err=%v", output, clipped, err)
			}
			if err != nil && strings.Contains(err.Error(), "private-supervisor-stderr") {
				t.Fatal("supervisor stderr was embedded in an error")
			}
		})
	}
	control := &diagnosticsTestContainer{exec: func(context.Context, []string, ...tcexec.ProcessOption) (int, io.Reader, error) {
		t.Fatal("Exec called without usable deadline")
		return 0, nil, nil
	}}
	if _, _, err := diagnosticCephCommand(t.Context(), control, nil, 4); err == nil {
		t.Fatal("unbounded command accepted")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := diagnosticCephCommand(ctx, nil, nil, 4); err == nil {
		t.Fatal("missing control handle accepted")
	}
}

func TestDiagnosticCephQueryAllowlist(t *testing.T) {
	want := map[string][]string{
		"version": {"--version"}, "status": {"status", "--format", "json"}, "health": {"health", "detail", "--format", "json"},
		"pgs": {"pg", "dump", "pgs_brief", "--format", "json"}, "quorum": {"quorum_status", "--format", "json"},
		"monmap": {"mon", "dump", "--format", "json"}, "mgrmap": {"mgr", "dump", "--format", "json"},
		"osdmap": {"osd", "dump", "--format", "json"}, "fsmap": {"fs", "dump", "--format", "json"},
	}
	if len(diagnosticCephQueries) != len(want) {
		t.Fatal("fixed read-only query inventory changed")
	}
	for _, query := range diagnosticCephQueries {
		if !slices.Equal(query.args, want[query.name]) {
			t.Fatalf("unexpected Ceph query %q: %v", query.name, query.args)
		}
		delete(want, query.name)
	}
	if len(want) != 0 {
		t.Fatalf("missing queries: %v", want)
	}
}

type diagnosticsPartialReader struct{ delivered bool }

func (r *diagnosticsPartialReader) Read(data []byte) (int, error) {
	if r.delivered {
		return 0, io.ErrUnexpectedEOF
	}
	r.delivered = true
	return copy(data, "partial daemon log"), io.ErrUnexpectedEOF
}

func TestCollectDiagnosticsPreservesPartialFailures(t *testing.T) {
	config := diagnosticsUnitConfig(t)
	control := &diagnosticsTestContainer{id: "owned", exec: func(_ context.Context, argv []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
		if slices.Contains(argv, "status") {
			return 0, strings.NewReader(diagnosticsSupervisorResult("partial native status", 1, false, false)), nil
		}
		return 0, strings.NewReader(diagnosticsSupervisorResult("native success", 0, false, false)), nil
	}}
	docker := diagnosticsTestDocker{logs: func(context.Context, string, dockerclient.ContainerLogsOptions) (dockerclient.ContainerLogsResult, error) {
		return io.NopCloser(&diagnosticsPartialReader{}), nil
	}}
	snapshot := evidence.Snapshot[Target]{Containers: []Target{{Role: "mon", Name: "a", Container: control}, {Role: "osd", Name: "missing"}}, Networks: []evidence.Network{{ID: "public", Name: "public"}}, Control: control, Omitted: 1}
	report, err := collectDiagnostics(t.Context(), config, snapshot, docker, diagnosticsUnitReport())
	if err == nil || report.Complete || report.FinishedAt.IsZero() {
		t.Fatalf("partial failure presented as complete: %+v, %v", report, err)
	}
	found := map[string]bool{}
	for _, artifact := range report.Artifacts {
		switch {
		case artifact.Kind == "container-logs" && artifact.Name == "a":
			found["logs"] = artifact.Data == "partial daemon log" && artifact.Error != ""
		case artifact.Kind == "ceph" && artifact.Name == "status":
			found["native"] = artifact.Data == "partial native status" && artifact.Error != ""
		case artifact.Kind == "container-inspect" && artifact.Name == "a":
			found["inspect"] = artifact.Data != "" && artifact.Error == ""
		case artifact.Kind == "network-inspect":
			found["network"] = artifact.Data != "" && artifact.Error == ""
		case artifact.Kind == "container-inspect" && artifact.Name == "missing":
			found["missing"] = artifact.Data == "" && artifact.Error != ""
		case artifact.Kind == "inventory" && artifact.Name == "container-limit":
			found["omitted"] = artifact.Error != ""
		}
	}
	for _, section := range []string{"logs", "native", "inspect", "network", "missing", "omitted"} {
		if !found[section] {
			t.Fatalf("partial report lost %s: %+v", section, report.Artifacts)
		}
	}
}

// The report order is the plan's: each container's inspection and logs in
// snapshot order, each distinct network once, the fixed Ceph queries, then the
// container-limit inventory; concurrent workers never reorder it.
func TestCollectDiagnosticsReportOrderIsThePlan(t *testing.T) {
	config := diagnosticsUnitConfig(t)
	config.Concurrency = 4
	control := &diagnosticsTestContainer{id: "owned", exec: func(context.Context, []string, ...tcexec.ProcessOption) (int, io.Reader, error) {
		return 0, strings.NewReader(diagnosticsSupervisorResult("native", 0, false, false)), nil
	}}
	docker := diagnosticsTestDocker{logs: func(context.Context, string, dockerclient.ContainerLogsOptions) (dockerclient.ContainerLogsResult, error) {
		return io.NopCloser(strings.NewReader("")), nil
	}}
	snapshot := evidence.Snapshot[Target]{
		Containers: []Target{{Role: "mon", Name: "a", Container: control}, {Role: "osd", Name: "missing"}},
		Networks:   []evidence.Network{{ID: "public", Name: "public"}, {ID: "public", Name: "public"}, {ID: "cluster", Name: "cluster"}},
		Control:    control, Omitted: 2,
	}
	report, _ := collectDiagnostics(t.Context(), config, snapshot, docker, diagnosticsUnitReport())
	want := []string{"container-inspect/a", "container-logs/a", "container-inspect/missing", "container-logs/missing", "network-inspect/public", "network-inspect/cluster"}
	for _, query := range diagnosticCephQueries {
		want = append(want, "ceph/"+query.name)
	}
	want = append(want, "inventory/container-limit")
	var got []string
	for _, artifact := range report.Artifacts {
		got = append(got, artifact.Kind+"/"+artifact.Name)
	}
	if !slices.Equal(got, want) {
		t.Fatalf("artifact order:\n got %v\nwant %v", got, want)
	}
}

func TestCollectDiagnosticsCanceledBeforeQueries(t *testing.T) {
	var queries atomic.Int32
	docker := diagnosticsTestDocker{inspect: func(context.Context, string, dockerclient.ContainerInspectOptions) (dockerclient.ContainerInspectResult, error) {
		queries.Add(1)
		return dockerclient.ContainerInspectResult{}, nil
	}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	control := &diagnosticsTestContainer{id: "owned", exec: func(context.Context, []string, ...tcexec.ProcessOption) (int, io.Reader, error) {
		queries.Add(1)
		return 0, nil, nil
	}}
	report, err := collectDiagnostics(ctx, diagnosticsUnitConfig(t), evidence.Snapshot[Target]{Containers: []Target{{Container: control}}, Control: control}, docker, diagnosticsUnitReport())
	if !errors.Is(err, context.Canceled) || report.Complete || queries.Load() != 0 {
		t.Fatalf("canceled collection queried Docker or claimed completion: queries=%d, complete=%v, err=%v", queries.Load(), report.Complete, err)
	}
}

func TestCollectDiagnosticsRedactsAllArtifactSurfaces(t *testing.T) {
	const secret = "private-application-secret"
	config := diagnosticsUnitConfig(t)
	control := &diagnosticsTestContainer{id: secret, exec: func(context.Context, []string, ...tcexec.ProcessOption) (int, io.Reader, error) {
		return 0, strings.NewReader(diagnosticsSupervisorResult(`{"token":"opaque-native-token","observation":"`+secret+`"}`, 1, false, false)), nil
	}}
	docker := diagnosticsTestDocker{
		inspect: func(_ context.Context, id string, _ dockerclient.ContainerInspectOptions) (dockerclient.ContainerInspectResult, error) {
			if id == "logs-node" {
				return dockerclient.ContainerInspectResult{Container: dockercontainer.InspectResponse{Config: &dockercontainer.Config{Tty: true}}}, nil
			}
			return dockerclient.ContainerInspectResult{}, errors.New("inspect " + secret + ": password=opaque-error-password")
		},
		logs: func(context.Context, string, dockerclient.ContainerLogsOptions) (dockerclient.ContainerLogsResult, error) {
			return io.NopCloser(strings.NewReader("observation " + secret + ` secret_key="opaque-log-secret`)), nil
		},
		network: func(context.Context, string, dockerclient.NetworkInspectOptions) (dockerclient.NetworkInspectResult, error) {
			return dockerclient.NetworkInspectResult{}, errors.New("network " + secret)
		},
	}
	snapshot := evidence.Snapshot[Target]{Containers: []Target{{Role: secret, Name: secret, Container: control}, {Role: "client", Name: "logs-node", Container: &diagnosticsTestContainer{id: "logs-node"}}}, Networks: []evidence.Network{{ID: "public", Name: secret}}, Control: control, Secrets: []string{secret}}
	report, err := collectDiagnostics(t.Context(), config, snapshot, docker, diagnosticsUnitReport())
	data, marshalErr := json.Marshal(report)
	if err == nil || marshalErr != nil || !strings.Contains(string(data), "REDACTED") {
		t.Fatalf("redacted failure report unavailable: %s, %v, %v", data, err, marshalErr)
	}
	for _, value := range []string{secret, "opaque-native-token", "opaque-error-password", "opaque-log-secret"} {
		if strings.Contains(string(data), value) || strings.Contains(err.Error(), value) {
			t.Fatalf("secret retained in report or aggregate error: %q", value)
		}
	}
	redact := evidence.Redactor([]string{secret})
	for _, raw := range []string{`secret_key="incomplete-private-token`, "key = incomplete-private-key", "Bearer private-bearer-token",
		"Authorization: Bearer private-bearer-token"} {
		result := redact(raw)
		if strings.Contains(result, "incomplete-private") || strings.Contains(result, "private-bearer-token") {
			t.Fatalf("truncated or plain-text credential retained: %q", result)
		}
	}
}

func TestCollectDiagnosticsTruncationAndUTF8Budget(t *testing.T) {
	for _, raw := range []string{"abcdefgh", "\xff"} {
		t.Run(strconv.Quote(raw), func(t *testing.T) {
			config := diagnosticsUnitConfig(t)
			config.MaxOutputBytes = 1
			control := &diagnosticsTestContainer{id: "owned"}
			docker := diagnosticsTestDocker{logs: func(context.Context, string, dockerclient.ContainerLogsOptions) (dockerclient.ContainerLogsResult, error) {
				return io.NopCloser(strings.NewReader(raw)), nil
			}}
			report, err := collectDiagnostics(t.Context(), config, evidence.Snapshot[Target]{Containers: []Target{{Container: control}}, Control: control}, docker, diagnosticsUnitReport())
			if err != nil || report.Complete {
				t.Fatalf("truncation should retain partial report without an error: complete=%v, err=%v", report.Complete, err)
			}
			for _, artifact := range report.Artifacts {
				if len(artifact.Data) > config.MaxOutputBytes || !utf8.ValidString(artifact.Data) {
					t.Fatalf("artifact exceeded byte budget or retained invalid UTF8: %+v", artifact)
				}
			}
		})
	}
}

func TestCollectDiagnosticsHostNetworkNeedsNoNetworkInspect(t *testing.T) {
	config := diagnosticsUnitConfig(t)
	control := &diagnosticsTestContainer{id: "owned"}
	docker := diagnosticsTestDocker{network: func(context.Context, string, dockerclient.NetworkInspectOptions) (dockerclient.NetworkInspectResult, error) {
		t.Error("shared host network was inspected")
		return dockerclient.NetworkInspectResult{}, nil
	}}
	report, err := collectDiagnostics(t.Context(), config, evidence.Snapshot[Target]{HostNetwork: true, PublicAddress: "127.0.0.1", Networks: []evidence.Network{{ID: "host", Name: "host"}}, Control: control}, docker, diagnosticsUnitReport())
	if err != nil || !report.Complete {
		t.Fatalf("host network summary unavailable: %+v, %v", report, err)
	}
	for _, artifact := range report.Artifacts {
		if artifact.Kind == "network-inspect" && strings.Contains(artifact.Data, `"shared":true`) && strings.Contains(artifact.Data, "127.0.0.1") {
			return
		}
	}
	t.Fatal("host network summary missing")
}

func TestCollectDiagnosticsProbeDeadlineRetainsStoppedState(t *testing.T) {
	config := diagnosticsUnitConfig(t)
	config.OperationTimeout = 20 * time.Millisecond
	control := &diagnosticsTestContainer{id: "stopped"}
	stream := &diagnosticsBlockingReader{closed: make(chan struct{}), exited: make(chan struct{})}
	docker := diagnosticsTestDocker{
		inspect: func(_ context.Context, id string, opts dockerclient.ContainerInspectOptions) (dockerclient.ContainerInspectResult, error) {
			if opts.Size {
				t.Error("container inspection requested filesystem size")
			}
			return dockerclient.ContainerInspectResult{Container: dockercontainer.InspectResponse{ID: id, Config: &dockercontainer.Config{Tty: true}, State: &dockercontainer.State{Status: "exited", ExitCode: 17}}}, nil
		},
		logs: func(context.Context, string, dockerclient.ContainerLogsOptions) (dockerclient.ContainerLogsResult, error) {
			return stream, nil
		},
		network: func(_ context.Context, _ string, opts dockerclient.NetworkInspectOptions) (dockerclient.NetworkInspectResult, error) {
			if opts.Verbose || opts.Scope != "" {
				t.Error("network inspection expanded beyond the fixed local request")
			}
			return dockerclient.NetworkInspectResult{Network: dockernetwork.Inspect{Network: dockernetwork.Network{ID: "owned-network", Driver: "bridge"}}}, nil
		},
	}
	report, err := collectDiagnostics(t.Context(), config, evidence.Snapshot[Target]{Containers: []Target{{Name: "stopped", Role: "osd", Container: control}}, Networks: []evidence.Network{{ID: "owned-network", Name: "public"}}, Control: control}, docker, diagnosticsUnitReport())
	if err == nil || report.Complete {
		t.Fatalf("timed-out log stream claimed success: %+v, %v", report, err)
	}
	foundState, foundTimeout, foundNative := false, false, false
	for _, artifact := range report.Artifacts {
		if artifact.Kind == "container-inspect" {
			foundState = artifact.Error == "" && strings.Contains(artifact.Data, `"exit_code":17`) && strings.Contains(artifact.Data, `"status":"exited"`)
		}
		if artifact.Kind == "container-logs" {
			foundTimeout = strings.Contains(artifact.Error, context.DeadlineExceeded.Error())
		}
		if artifact.Kind == "ceph" && artifact.Name == "status" {
			foundNative = artifact.Error == "" && artifact.Data == "native observation"
		}
	}
	if !foundState || !foundTimeout || !foundNative {
		t.Fatalf("one timed-out probe discarded other observations: state=%v timeout=%v native=%v", foundState, foundTimeout, foundNative)
	}
	select {
	case <-stream.exited:
	default:
		t.Fatal("probe deadline returned with a live stream reader")
	}
}

func TestCollectDiagnosticsMasksKnownSecretCrossingLogTailBoundary(t *testing.T) {
	const secret = "a-known-opaque-value"
	for _, tc := range []struct {
		name  string
		log   string
		limit int
		want  string
	}{
		{"cut", "old " + secret + " end", len("opaque-value end"), "[REDACTED] end"},
		{"whole", "old " + secret + " end", len(secret + " end"), "[REDACTED] end"},
		{"uncut suffix", "opaque-value end", 32, "opaque-value end"},
		{"clean EOF at partial prefix", "line a-known-opa", 32, "line a-known-opa"},
		{"front cut with clean EOF", "older line a-known-opa", len("line a-known-opa"), "line a-known-opa"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := diagnosticsUnitConfig(t)
			config.MaxOutputBytes = tc.limit
			control := &diagnosticsTestContainer{id: "owned"}
			docker := diagnosticsTestDocker{logs: func(context.Context, string, dockerclient.ContainerLogsOptions) (dockerclient.ContainerLogsResult, error) {
				return io.NopCloser(strings.NewReader(tc.log)), nil
			}}
			report, err := collectDiagnostics(t.Context(), config, evidence.Snapshot[Target]{Containers: []Target{{Container: control}}, Control: control, Secrets: []string{secret}}, docker, diagnosticsUnitReport())
			if err != nil {
				t.Fatal(err)
			}
			for _, artifact := range report.Artifacts {
				if artifact.Kind == "container-logs" {
					if artifact.Data != tc.want || artifact.Truncated != (len(tc.log) > tc.limit) {
						t.Fatalf("log tail %q, truncated %t", artifact.Data, artifact.Truncated)
					}
					return
				}
			}
			t.Fatal("no log artifact")
		})
	}
}

func TestDiagnosticLogArtifactWithIncompleteFrame(t *testing.T) {
	const secret = "a-known-opaque-value"
	for _, tc := range []struct {
		name, payload, want string
		limit               int
		secrets             []string
	}{
		{"end cut", "line a-known-opa", "line [REDACTED]", 64, []string{secret}},
		{"both ends", "old-known-opaque-value safe a-known-opa", "[REDACTED] safe [REDACTED]", len("known-opaque-value safe a-known-opa"), []string{secret}},
		{"middle of one value", "old a-known-opaq", "REDACTED]", len("nown-opaq"), []string{secret}},
		{"overlapping fragments", "old 123456789abc", "[REDACTED]", 12, []string{"prefix12345678", "6789abc-suffix"}},
		{"overlapping whole match", "old 123456789abc", "[REDACTED]", 12, []string{"prefix1234", "3456789a", "9abc-suffix"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := diagnosticsUnitConfig(t)
			config.MaxOutputBytes = tc.limit
			frame := diagnosticsFrame(1, tc.payload+"missing end")
			docker := diagnosticsTestDocker{
				inspect: func(context.Context, string, dockerclient.ContainerInspectOptions) (dockerclient.ContainerInspectResult, error) {
					return dockerclient.ContainerInspectResult{}, nil // multiplexed stream
				},
				logs: func(context.Context, string, dockerclient.ContainerLogsOptions) (dockerclient.ContainerLogsResult, error) {
					return io.NopCloser(bytes.NewReader(frame[:8+len(tc.payload)])), nil
				},
			}
			run := diagnosticCollection{config: config, snapshot: evidence.Snapshot[Target]{Secrets: tc.secrets}, redact: evidence.Redactor(tc.secrets)}
			a := Artifact{Kind: "container-logs"}
			run.collectOne(t.Context(), diagnosticTask{collect: func(ctx context.Context) (string, bool, error) {
				return diagnosticLogs(ctx, docker, "owned", config)
			}}, &a)
			if a.Data != tc.want || !a.Truncated || a.Error == "" || !strings.HasPrefix(evidence.ErrLogFrameCut.Error(), a.Error) {
				t.Fatalf("incomplete frame artifact = %+v, want %q with error and truncation", a, tc.want)
			}
		})
	}
}

func TestDiagnosticLogTailKeepsNewestBytesAfterRedaction(t *testing.T) {
	for _, tc := range []struct {
		name, data, want string
		limit            int
	}{
		{"short fragment", "e: panic at the newest line\n", "]: panic at the newest line\n", len("e: panic at the newest line\n")},
		{"UTF-8 cut", "🐈🐈🐈key!", "🐈[REDACTED]!", len("🐈🐈🐈key!")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			config := diagnosticsUnitConfig(t)
			config.MaxOutputBytes = tc.limit
			secrets := []string{"rgw-secret-ending-in-e", "key"}
			run := diagnosticCollection{config: config, snapshot: evidence.Snapshot[Target]{Secrets: secrets}, redact: evidence.Redactor(secrets)}
			a := Artifact{Kind: "container-logs"}
			run.collectOne(t.Context(), diagnosticTask{collect: func(context.Context) (string, bool, error) { return tc.data, true, nil }}, &a)
			if a.Data != tc.want || !a.Truncated || !utf8.ValidString(a.Data) {
				t.Fatalf("log tail %+v, want %q", a, tc.want)
			}
		})
	}
}

func TestDiagnosticTTYLogDeadlineMasksPartialPayload(t *testing.T) {
	blocked := &diagnosticsBlockingReader{closed: make(chan struct{}), exited: make(chan struct{})}
	docker := diagnosticsTestDocker{logs: func(context.Context, string, dockerclient.ContainerLogsOptions) (dockerclient.ContainerLogsResult, error) {
		return struct {
			io.Reader
			io.Closer
		}{io.MultiReader(strings.NewReader("line a-known-opa"), blocked), blocked}, nil
	}}
	config := diagnosticsUnitConfig(t)
	config.OperationTimeout = 25 * time.Millisecond
	secrets := []string{"a-known-opaque-value"}
	run := diagnosticCollection{config: config, snapshot: evidence.Snapshot[Target]{Secrets: secrets}, redact: evidence.Redactor(secrets)}
	a := Artifact{Kind: "container-logs"}
	run.collectOne(t.Context(), diagnosticTask{collect: func(ctx context.Context) (string, bool, error) {
		return diagnosticLogs(ctx, docker, "owned", config)
	}}, &a)
	if a.Data != "line [REDACTED]" || !a.Truncated || !strings.Contains(a.Error, context.DeadlineExceeded.Error()) {
		t.Fatalf("partial TTY artifact: %+v", a)
	}
}

func TestDiagnosticBoundaryPreservesStructuredRedaction(t *testing.T) {
	const sensitive = "sample-private-value"
	for _, tc := range []struct{ name, text, known string }{
		{"field", "password=" + sensitive + " end", "opaque-p"},
		{"bearer", "Bearer " + sensitive + " end", "opaque-B"},
		{"private key", "-----BEGIN PRIVATE KEY-----\n" + sensitive + "\n-----END PRIVATE KEY----- end", "opaque-"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := diagnosticsUnitConfig(t)
			cfg.MaxOutputBytes = len(tc.text)
			secrets := []string{tc.known}
			run := diagnosticCollection{config: cfg, snapshot: evidence.Snapshot[Target]{Secrets: secrets}, redact: evidence.Redactor(secrets)}
			a := Artifact{Kind: "container-logs"}
			run.collectOne(t.Context(), diagnosticTask{collect: func(context.Context) (string, bool, error) { return tc.text, true, nil }}, &a)
			if strings.Contains(a.Data, sensitive) || !strings.Contains(a.Data, "[REDACTED") || !strings.HasSuffix(a.Data, " end") {
				t.Fatalf("redacted artifact: %+v", a)
			}
		})
	}
}

func TestDiagnosticLogArtifactsMaskPartialPrivateKeys(t *testing.T) {
	const begin = "-----BEGIN RSA PRIVATE KEY-----\n"
	const end = "-----END RSA PRIVATE KEY-----\n"
	const payload = "synthetic-base64-payload\n"
	const marker = "[REDACTED PRIVATE KEY]"
	const latest = "mgr: latest observation\n"
	for _, tc := range []struct {
		name, stream, want   string
		byteLimit, lineLimit int
		interrupted          bool
		literals             []string
	}{
		{"missing BEGIN at byte limit", begin + payload + end + latest, marker + "\n" + latest, len(payload + end + latest), 20, false, nil},
		{"missing BEGIN at Docker line limit", begin + payload + end + latest, marker + "\n" + latest, 1024, 3, false, nil},
		{"missing END in a short frame", latest + begin + payload, latest + marker, 1024, 20, true, nil},
		{"producer still emitting at EOF", latest + begin + payload, latest + marker, 1024, 20, false, nil},
		{"complete block before open block", latest + begin + payload + end + latest + begin + payload,
			latest + marker + "\n" + latest + marker, 1024, 20, true, nil},
		{"both cuts and overlapping values", begin + payload + end + "token=abc status ok\n" + begin + payload,
			marker + "\ntoken=[REDACTED] status ok\n" + marker, len(payload + end + "token=abc status ok\n" + begin + payload), 20, true, []string{"PRIVATE KEY", "abc"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := diagnosticsUnitConfig(t)
			cfg.MaxOutputBytes, cfg.LogTail = tc.byteLimit, tc.lineLimit
			docker := diagnosticsTestDocker{
				inspect: func(context.Context, string, dockerclient.ContainerInspectOptions) (dockerclient.ContainerInspectResult, error) {
					return dockerclient.ContainerInspectResult{}, nil
				},
				logs: func(_ context.Context, _ string, opts dockerclient.ContainerLogsOptions) (dockerclient.ContainerLogsResult, error) {
					tail, err := strconv.Atoi(opts.Tail)
					if err != nil {
						t.Fatal(err)
					}
					text := lastLines(tc.stream, tail)
					frame := diagnosticsFrame(1, text)
					if tc.interrupted {
						frame = diagnosticsFrame(1, text+"rest")
						frame = frame[:len(frame)-4]
					}
					return io.NopCloser(bytes.NewReader(frame)), nil
				},
			}
			run := diagnosticCollection{config: cfg, snapshot: evidence.Snapshot[Target]{Secrets: tc.literals}, redact: evidence.Redactor(tc.literals)}
			a := Artifact{Kind: "container-logs"}
			run.collectOne(t.Context(), diagnosticTask{collect: func(ctx context.Context) (string, bool, error) { return diagnosticLogs(ctx, docker, "owned", cfg) }}, &a)
			if a.Data != tc.want || (a.Error != "") != tc.interrupted || a.Truncated != (len(tc.stream) > tc.byteLimit || tc.interrupted) {
				t.Fatalf("log artifact %+v, want %q", a, tc.want)
			}
		})
	}
}

// The synthetic Exec accepts a query before losing its reply. Its cancellation
// result models settlement only; this test starts no native process.
func TestDiagnosticsPreservesUnconfirmedSettlementAfterRedaction(t *testing.T) {
	for _, callerCanceled := range []bool{false, true} {
		for _, cancelFails := range []bool{false, true} {
			t.Run(strconv.FormatBool(callerCanceled)+"/cancel-fails="+strconv.FormatBool(cancelFails), func(t *testing.T) {
				const secret = "private-diagnostic-transport"
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				running, cancels := false, 0
				control := &diagnosticsTestContainer{exec: func(cleanupCtx context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
					switch args[2] {
					case supervised.Script:
						running = true
						if callerCanceled {
							cancel()
							return 0, nil, context.Canceled
						}
						return 0, nil, errors.New("transport lost " + secret)
					case supervised.CancelScript:
						cancels++
						if cleanupCtx.Err() != nil {
							t.Fatal("cleanup inherited the canceled caller")
						}
						if _, ok := cleanupCtx.Deadline(); !ok {
							t.Fatal("cleanup is unbounded")
						}
						if cancelFails {
							return 0, nil, errors.New("cleanup unavailable " + secret)
						}
						running = false
						return 0, strings.NewReader(""), nil
					default:
						t.Fatal("unexpected supervisor command")
						return 0, nil, nil
					}
				}}
				config, err := normalizeDiagnosticsConfig(Config{})
				if err != nil {
					t.Fatal(err)
				}
				run := diagnosticCollection{config: config, snapshot: evidence.Snapshot[Target]{Secrets: []string{secret}}, redact: evidence.Redactor([]string{secret})}
				artifact := Artifact{Kind: "ceph", Name: "status"}
				task := diagnosticTask{collect: func(queryCtx context.Context) (string, bool, error) {
					return diagnosticCephCommand(queryCtx, control, []string{"status"}, config.MaxOutputBytes)
				}}
				run.collectOne(ctx, task, &artifact)
				report, aggregate := run.finish(ctx, &Report{Artifacts: []Artifact{artifact}})
				if aggregate == nil || report.Complete || cancels != 1 || running != cancelFails {
					t.Fatalf("settlement model: complete=%t running=%t cancels=%d err=%v", report.Complete, running, cancels, aggregate)
				}
				const uncertain = "diagnostic query settlement unconfirmed"
				if strings.Contains(report.Artifacts[0].Error, uncertain) != cancelFails ||
					strings.Contains(aggregate.Error(), uncertain) != cancelFails {
					t.Fatalf("settlement uncertainty lost or invented: artifact=%q aggregate=%v", report.Artifacts[0].Error, aggregate)
				}
				raw, err := json.Marshal(report)
				if err != nil || strings.Contains(string(raw), secret) || strings.Contains(aggregate.Error(), secret) {
					t.Fatalf("unredacted diagnostic failure: %s, %v, %v", raw, aggregate, err)
				}
			})
		}
	}
}
