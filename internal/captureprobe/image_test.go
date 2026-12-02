package captureprobe

import (
	"errors"
	"slices"
	"testing"
)

func TestImageContractDoesNotRequireAnInterfaceOrCapture(t *testing.T) {
	uid := 65532
	valid := Report{UID: &uid, EUID: &uid, Missing: []string{}, Version: CommandResult{float64(0), "tcpdump version 4.99.5", ""}, Filter: CommandResult{float64(0), "compiled", ""}}
	if err := valid.CheckImage(); err != nil {
		t.Fatal(err)
	}
	if err := valid.Check("lo", "probe", "00:00:00:00:00:00"); err == nil {
		t.Fatal("image result substituted for interface ownership")
	}
	for _, tool := range []string{"sh", "sleep", "tcpdump", "python3"} {
		report := valid
		report.Missing = []string{tool}
		if !errors.Is(report.CheckImage(), ErrImageUnsupported) || !errors.Is(report.Check("lo", "probe", "00:00:00:00:00:00"), ErrImageUnsupported) {
			t.Fatalf("missing %s did not refuse both paths", tool)
		}
	}
	root := 0
	valid.EUID = &root
	if !errors.Is(valid.CheckImage(), ErrImageUnsupported) {
		t.Fatal("root image accepted")
	}
	if !slices.Equal(ImageArgv(), Argv("lo", "tcp", false)) {
		t.Fatal("image probe does not use the operation's probe")
	}
}
