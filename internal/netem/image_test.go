package netem

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestImageContractAndOperationRejectTheSameTools(t *testing.T) {
	for _, name := range []string{"sh", "sleep", "tc", "ip"} {
		report := Report{Missing: []string{name}, Broken: []string{}}
		if !errors.Is(report.CheckImage(), ErrImageUnsupported) || !errors.Is((Preflight{}).Check(report), ErrImageUnsupported) {
			t.Fatalf("missing %s did not refuse both checks", name)
		}
	}
	valid := Report{Missing: []string{}, Broken: []string{}}
	if err := valid.CheckImage(); err != nil {
		t.Fatal(err)
	}
	if !errors.Is((Preflight{}).Check(valid), ErrPermissionDenied) {
		t.Fatal("image verdict consumed the engine's NET_ADMIN decision")
	}
	if err := (Report{Missing: []string{}}).CheckImage(); err == nil || errors.Is(err, ErrImageUnsupported) {
		t.Fatal("incomplete tool report was judged as image evidence")
	}
	if !errors.Is((Report{Missing: []string{}, Broken: []string{"tc -V"}}).CheckImage(), ErrImageUnsupported) {
		t.Fatal("accepted a completed broken tool check")
	}
}

func TestImageProbeDoesNotModifyLoopback(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	shell, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("sh unavailable")
	}
	dir := t.TempDir()
	for _, tool := range []string{"sh", "sleep", "tc", "ip"} {
		body := `case "$*" in
-V) echo iproute2; exit 0;;
"-j -s qdisc show dev lo"|"-j address show") echo '[]'; exit 0;;
*) echo MUTATION >&2; exit 91;;
esac`
		if err := os.WriteFile(filepath.Join(dir, tool), []byte("#!"+shell+"\n"+body), 0700); err != nil {
			t.Fatal(err)
		}
	}
	command := exec.Command(python, "-c", Script, "image")
	command.Env = []string{"PATH=" + dir}
	raw, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("image script: %s %v", raw, err)
	}
	var report Report
	if err := json.Unmarshal(raw, &report); err != nil {
		t.Fatal(err)
	}
	if err := report.CheckImage(); err != nil {
		t.Fatal(err)
	}
	if len(report.Add) != 0 || strings.Contains(string(raw), "MUTATION") {
		t.Fatalf("image probe modified qdiscs: %s", raw)
	}
}

func TestImageProbeKilledToolDoesNotReportABrokenImage(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	shell, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("sh unavailable")
	}
	dir := t.TempDir()
	// The substituted tc terminates its own process. The shared Python
	// probe must not turn that execution failure into a broken-tool report.
	for _, name := range []string{"sh", "sleep", "tc", "ip"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("#!"+shell+"\nkill -KILL $$\n"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	command := exec.Command(python, "-c", Script, "image")
	command.Env = []string{"PATH=" + dir}
	if raw, err := command.CombinedOutput(); err == nil {
		t.Fatalf("killed tool produced a completed image report: %s", raw)
	}
}
