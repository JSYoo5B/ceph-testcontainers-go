package blockio

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// Limit the real subprocess calls to the Python 3.6 interface used by
// the keeper. Newer interpreters would accept capture_output and text.
const python36Run = `
import subprocess
_run = subprocess.run
def run36(args, *, stdout, stderr, universal_newlines, timeout):
    if stdout != subprocess.PIPE or stderr != subprocess.PIPE or not universal_newlines:
        raise AssertionError("expected separate text streams")
    if not 0 < timeout <= 20:
        raise ValueError("unbounded block command")
    return _run(args, stdout=stdout, stderr=stderr, universal_newlines=universal_newlines, timeout=timeout)
subprocess.run = run36
`

// runBlockScript puts only the supplied shell scripts on PATH.
func runBlockScript(t *testing.T, tools map[string]string, script string, args ...string) []byte {
	t.Helper()
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 is not available")
	}
	shell, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("sh is not available")
	}
	dir := t.TempDir()
	for name, body := range tools {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!"+shell+"\n"+body+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cmd := exec.CommandContext(t.Context(), python, append([]string{"-I", "-c", python36Run + script}, args...)...)
	cmd.Env = []string{"PATH=" + dir}
	raw, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("block script: %v: %s", err, raw)
	}
	return raw
}

func TestObserveRequiresConfirmedAbsence(t *testing.T) {
	for _, tc := range []struct {
		name, listing string
		absent        bool
	}{
		{"absent", "echo other; echo owned >&2", true},
		{"still listed", "echo '  owned  '", false},
		{"listing failed", "echo other; exit 1", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tools := map[string]string{"dmsetup": `
if [ "$2" = owned ]; then echo "lookup failed" >&2; exit 1; fi
` + tc.listing}
			raw := runBlockScript(t, tools, Script, "observe", "owned")
			view, err := Parse(raw, "observe")
			if view.Name != "owned" || view.Exists || (err == nil) != tc.absent ||
				(!tc.absent && view.Error != "lookup failed") {
				t.Fatalf("observe: %+v, %v", view, err)
			}
		})
	}
}

func runProbe(t *testing.T, tools map[string]string) Probe {
	t.Helper()
	raw := runBlockScript(t, tools, ProbeScript)
	probe, err := ParseProbe(raw)
	if err != nil {
		t.Fatalf("%v: %s", err, raw)
	}
	return probe
}

func TestProbeScriptReportsMissingToolsAndSkipsHostGates(t *testing.T) {
	probe := runProbe(t, map[string]string{"sh": "exit 0", "sleep": "exit 0", "losetup": "exit 0"})
	tools := probe.Gates[0]
	if tools.State != "unavailable" || tools.Kind != "image" || !slices.Equal(tools.Missing, []string{"dmsetup", "blockdev"}) {
		t.Fatalf("tools gate: %+v", tools)
	}
	for _, gate := range probe.Gates[1:] {
		if gate.State != "not-run" {
			t.Fatalf("gate after a missing tool ran: %+v", gate)
		}
	}
	if len(probe.Targets) != 0 {
		t.Fatalf("targets without a probe: %v", probe.Targets)
	}
}

func TestProbeScriptReportsUnusableToolAsImageCapability(t *testing.T) {
	probe := runProbe(t, map[string]string{"sh": "exit 0", "sleep": "exit 0", "dmsetup": "exit 0", "blockdev": "exit 0", "losetup": "echo broken >&2; exit 3"})
	if tools := probe.Gates[0]; tools.State != "unavailable" || tools.Kind != "image" || !strings.Contains(tools.Error, "losetup exited 3") {
		t.Fatalf("tools gate: %+v", tools)
	}
}

// With every tool present, the host gates run on the test host. Whatever
// it registers, each gate is observed, conclusively unavailable or unknown,
// and a gate after one that is not observed is not run.
func TestProbeScriptRunsHostGatesInOrder(t *testing.T) {
	ok := "exit 0"
	probe := runProbe(t, map[string]string{"sh": ok, "sleep": ok, "losetup": ok, "blockdev": ok, "dmsetup": `[ "$1" = targets ] && printf 'linear v1.4.0\nerror v1.6.0\n'; exit 0`})
	if probe.Gates[0].State != "observed" {
		t.Fatalf("tools gate: %+v", probe.Gates[0])
	}
	stopped := false
	for _, gate := range probe.Gates[1:] {
		if stopped && gate.State != "not-run" {
			t.Fatalf("gate after a failed gate ran: %+v", probe.Gates)
		}
		stopped = stopped || gate.State != "observed"
	}
	if !stopped && !slices.Equal(probe.Targets, []string{"linear", "error"}) {
		t.Fatalf("targets: %v", probe.Targets)
	}
}

func TestParseProbeRefusesIncompleteOutput(t *testing.T) {
	gates := func(states ...string) string {
		var parts []string
		for i, state := range states {
			kind := ""
			if state == "unavailable" {
				kind = "environment"
			}
			parts = append(parts, `{"key":"`+string(ProbeGates[i])+`","state":"`+state+`","kind":"`+kind+`"}`)
		}
		return "[" + strings.Join(parts, ",") + "]"
	}
	for name, raw := range map[string]string{
		"not json":             `targets: linear`,
		"missing gate":         `{"gates":` + gates("observed", "observed", "observed") + `,"targets":[]}`,
		"unknown state":        `{"gates":` + gates("observed", "observed", "observed", "maybe") + `,"targets":[]}`,
		"reordered":            `{"gates":[{"key":"drivers","state":"observed"},{"key":"tools","state":"observed"},{"key":"control","state":"observed"},{"key":"targets","state":"observed"}],"targets":[]}`,
		"unavailable no kind":  `{"gates":[{"key":"tools","state":"unavailable"},{"key":"drivers","state":"not-run"},{"key":"control","state":"not-run"},{"key":"targets","state":"not-run"}],"targets":[]}`,
		"targets not observed": `{"gates":` + gates("observed", "observed", "observed", "unknown") + `,"targets":["linear"]}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseProbe([]byte(raw)); err == nil {
				t.Fatal("incomplete probe output was accepted")
			}
		})
	}
	if _, err := ParseProbe([]byte(`{"gates":` + gates("observed", "observed", "observed", "observed") + `,"targets":["linear"]}`)); err != nil {
		t.Fatal(err)
	}
}

func TestImageProbeSharesKeeperToolsGate(t *testing.T) {
	for _, missing := range append([]string{""}, ProbeTools...) {
		t.Run("missing-"+missing, func(t *testing.T) {
			tools := map[string]string{}
			for _, tool := range ProbeTools {
				if tool != missing {
					tools[tool] = "exit 0"
				}
			}
			// A host target command must not run in the image-only probe.
			tools["dmsetup"] = `[ "$1" = help ] || exit 99; exit 0`
			if missing == "dmsetup" {
				delete(tools, "dmsetup")
			}
			gate, err := ParseImageProbe(runBlockScript(t, tools, ImageProbeScript))
			if err != nil {
				t.Fatal(err)
			}
			native := runProbe(t, tools).Gate(GateTools)
			if gate.State != native.State || gate.Kind != native.Kind || !slices.Equal(gate.Missing, native.Missing) {
				t.Fatalf("image/keeper differ: %+v / %+v", gate, native)
			}
			if missing == "" && gate.State != GateObserved {
				t.Fatalf("valid image refused: %+v", gate)
			}
			if missing != "" && (gate.State != GateUnavailable || gate.Kind != GateImage || !slices.Equal(gate.Missing, []string{missing})) {
				t.Fatalf("missing tool accepted: %+v", gate)
			}
		})
	}
}

func TestProbesReportTheErrorTextOfAnUnusableTool(t *testing.T) {
	tools := map[string]string{"sh": "exit 0", "sleep": "exit 0", "losetup": "exit 0", "blockdev": "exit 0", "dmsetup": "echo 'no device-mapper library' >&2; exit 1"}
	gate, err := ParseImageProbe(runBlockScript(t, tools, ImageProbeScript))
	if err != nil {
		t.Fatal(err)
	}
	const want = "dmsetup exited 1: no device-mapper library\n"
	if gate.State != GateUnavailable || gate.Kind != GateImage || gate.Error != want {
		t.Fatalf("image probe: %+v, want the error %q", gate, want)
	}
	if native := runProbe(t, tools).Gate(GateTools); native.Error != want {
		t.Fatalf("keeper probe: %+v, want the error %q", native, want)
	}
}

func TestParseImageProbeRejectsInconclusiveReports(t *testing.T) {
	for _, raw := range []string{`{}`, `{"key":"drivers","state":"observed"}`, `{"key":"tools","state":"unknown"}`, `{"key":"tools","state":"unavailable","kind":"environment"}`, `{"key":"tools","state":"observed","missing":["sh"]}`} {
		if _, err := ParseImageProbe([]byte(raw)); err == nil {
			t.Fatalf("accepted %s", raw)
		}
	}
}
