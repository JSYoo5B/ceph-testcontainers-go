package integration_test

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testgate"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/testcontainers/testcontainers-go"
)

// The startup benchmark policy of an OSD comes from WithStartupBenchmark, which
// a restart and a reopen keep although the configuration file says the
// opposite, and from the central configuration when it is unset.
func TestOSDBenchmarkStartupPolicy(t *testing.T) {
	testgate.Docker(t)
	harness.ParallelWhenEnabled(t)
	for _, policy := range []ceph.OSDBenchmarkPolicy{ceph.OSDBenchmarkSkip, ceph.OSDBenchmarkNative} {
		t.Run(string(policy), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
			defer cancel()
			skip := policy == ceph.OSDBenchmarkSkip
			local := filepath.Join(t.TempDir(), "benchmark.conf")
			if err := os.WriteFile(local, []byte("[osd]\nosd_mclock_skip_benchmark = "+strconv.FormatBool(!skip)+"\nosd_mclock_force_run_benchmark_on_init = false\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			image, opts := harness.IntegrationImages(t)
			opts = append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1).WithPoolDefaults(1, 1)), ceph.WithOSDStorage(ceph.OSDStorage{}.WithVolume().WithStartupBenchmark(policy)), ceph.WithConfigFile(local))
			cluster, err := ceph.Run(ctx, image, opts...)
			if cluster != nil {
				testcontainers.CleanupContainer(t, cluster)
			}
			if err != nil {
				t.Fatal(err)
			}
			original := clusteraccess.OSDs(t, cluster)[0]
			originalCID, identity := original.GetContainerID(), osdMemoryIdentities(t, ctx, cluster)[original.ID]
			policyOSDSettings(t, ctx, original, skip, true, "initial")

			noout, err := override.SetOSDFlag(ctx, cluster, ceph.OSDFlagNoOut, true)
			harness.RestoreOnCleanup(t, "noout", noout)
			if err != nil {
				t.Fatal(err)
			}
			grace := 3 * time.Second
			if err := original.Stop(ctx, &grace); err != nil {
				t.Fatal(err)
			}
			policyOSDWaitDown(t, ctx, cluster, original.ID)
			if err := original.Start(ctx); err != nil {
				t.Fatal(err)
			}
			if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
				t.Fatal(err)
			}
			if original.GetContainerID() != originalCID || osdMemoryIdentities(t, ctx, cluster)[original.ID] != identity {
				t.Fatal("same-container restart changed identity")
			}
			policyOSDSettings(t, ctx, original, skip, true, "same-container-restart")

			detached, err := original.Detach(ctx)
			if err != nil {
				t.Fatal(err)
			}
			reopened, err := detached.Reopen(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if reopened.ID != original.ID || reopened.GetContainerID() == originalCID || detached.UUID() != identity {
				t.Fatal("retained reopen changed native identity or reused old container")
			}
			if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
				t.Fatal(err)
			}
			policyOSDSettings(t, ctx, reopened, skip, true, "retained-reopen")
		})
	}
	t.Run("unspecified-respects-central", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
		defer cancel()
		image, opts := harness.NativeIntegrationImages(t)
		opts = append(opts, ceph.WithClusterConfig(ceph.ClusterConfig{}.WithNoInitialOSDs()))
		cluster, err := ceph.Run(ctx, image, opts...)
		if cluster != nil {
			testcontainers.CleanupContainer(t, cluster)
		}
		if err != nil {
			t.Fatal(err)
		}
		change, err := override.SetConfig(ctx, cluster, ceph.ConfigSetting{Section: "osd", Name: "osd_mclock_skip_benchmark", Value: "true"})
		harness.RestoreOnCleanup(t, "osd_mclock_skip_benchmark", change)
		if err != nil {
			t.Fatal(err)
		}
		first, err := cluster.AddOSD(ctx)
		if err != nil {
			t.Fatal(err)
		}
		policyOSDSettings(t, ctx, first, true, false, "unspecified-central-true")
		if err := change.Restore(ctx); err != nil {
			t.Fatal(err)
		}
		second, err := cluster.AddOSD(ctx)
		if err != nil {
			t.Fatal(err)
		}
		policyOSDSettings(t, ctx, second, false, false, "unspecified-restored-default")
	})
}

func policyOSDSettings(t *testing.T, ctx context.Context, osd *ceph.OSDContainer, skip, pinned bool, phase string) {
	t.Helper()
	values := map[string]string{}
	for _, name := range []string{"osd_op_queue", "osd_mclock_skip_benchmark", "osd_mclock_force_run_benchmark_on_init", "osd_mclock_max_capacity_iops_hdd", "osd_mclock_max_capacity_iops_ssd", "osd_mclock_max_sequential_bandwidth_hdd", "osd_mclock_max_sequential_bandwidth_ssd"} {
		raw, err := osd.AdminSocket(ctx, "config", "get", name)
		if err != nil {
			t.Fatal(err)
		}
		var value map[string]string
		if err := json.Unmarshal(raw, &value); err != nil {
			t.Fatal(err)
		}
		if value[name] == "" {
			t.Fatalf("missing effective %s: %s", name, raw)
		}
		values[name] = value[name]
	}
	if values["osd_op_queue"] != "mclock_scheduler" || values["osd_mclock_skip_benchmark"] != strconv.FormatBool(skip) || values["osd_mclock_force_run_benchmark_on_init"] != "false" {
		t.Fatalf("effective scheduler/policy/force differs: %+v", values)
	}
	if pinned {
		raw, err := osd.AdminSocket(ctx, "config", "diff")
		if err != nil {
			t.Fatal(err)
		}
		var reply struct {
			Diff map[string]map[string]json.RawMessage `json:"diff"`
		}
		if err := json.Unmarshal(raw, &reply); err != nil {
			t.Fatal(err)
		}
		layers := reply.Diff["osd_mclock_skip_benchmark"]
		if string(layers["file"]) != strconv.FormatBool(!skip) || string(layers["final"]) != strconv.FormatBool(skip) {
			t.Fatalf("%s: conflicting file=%s and effective value=%s required; observed file=%s final=%s", phase, strconv.FormatBool(!skip), strconv.FormatBool(skip), layers["file"], layers["final"])
		}
	}
	args := strings.Split(strings.TrimSuffix(harness.ExecOutput(t, ctx, osd, "cat", "/proc/1/cmdline"), "\x00"), "\x00")
	found := 0
	for _, arg := range args {
		if strings.HasPrefix(arg, "--osd-mclock-skip-benchmark=") {
			found++
			if arg != "--osd-mclock-skip-benchmark="+strconv.FormatBool(skip) {
				t.Fatal("policy argv differs", arg)
			}
		}
	}
	if pinned && found != 1 || !pinned && found != 0 {
		t.Fatalf("benchmark argv count=%d pinned=%t", found, pinned)
	}
	encoded, _ := json.Marshal(values)
	t.Logf("OSD_BENCHMARK_EFFECTIVE phase=%s osd=%d pinned=%t values=%s", phase, osd.ID, pinned, encoded)
	logs, err := osd.Logs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(logs)
	closeErr := logs.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("read owned OSD calibration logs: read=%v close=%v", err, closeErr)
	}
	text := string(data)
	benchmarks := strings.Count(text, "running osd bench with")
	if skip && benchmarks != 0 {
		t.Fatalf("skip policy ran calibration: phase=%s count=%d", phase, benchmarks)
	}
	if pinned && !skip && phase == "initial" {
		if benchmarks != 1 || !strings.Contains(text, "Prefill took") || !strings.Contains(text, "Clean-up done.") || !strings.Contains(text, "osd bench result -") {
			t.Fatalf("fresh explicit native OSD lacks a complete calibration receipt: count=%d", benchmarks)
		}
	}
	t.Logf("OSD_BENCHMARK_CALIBRATION phase=%s osd=%d skip=%t count=%d", phase, osd.ID, skip, benchmarks)
}

func policyOSDWaitDown(t *testing.T, parent context.Context, cluster *ceph.Container, id int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(parent, time.Minute)
	defer cancel()
	want := expect.OSDs{Select: []ceph.OSDState{{ID: id}}, Up: false, In: true}
	for {
		states, err := harness.ObserveCluster(cluster).OSDStates(ctx)
		if err != nil {
			t.Fatal(err)
		}
		result, err := want.Evaluate(states)
		if err != nil {
			t.Fatal(err)
		}
		if result.Matched {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("owned OSD did not become down/in: %v: %v", ctx.Err(), result)
		case <-time.After(200 * time.Millisecond):
		}
	}
}
