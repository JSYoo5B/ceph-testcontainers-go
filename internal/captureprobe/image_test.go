package captureprobe

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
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

func TestImageAndOperationRejectInconclusiveExecutionAsNativeFailure(t *testing.T) {
	uid := 65532
	valid := Report{UID: &uid, EUID: &uid, Missing: []string{}, Version: CommandResult{float64(0), "tcpdump version 4.99.5", ""}, Filter: CommandResult{float64(0), "compiled", ""}}
	encoded, err := json.Marshal(valid)
	if err != nil {
		t.Fatal(err)
	}
	for _, result := range []Result{
		{ExitCode: 137}, {ExitCode: 1}, {ExitCode: 137, Stdout: encoded},
		{ExitCode: 137, Stderr: []byte("permission denied before interruption")},
		{Stdout: []byte("malformed")}, {Stdout: []byte(`{}`)}, {Stdout: []byte(`null`)},
	} {
		report, err := Parse(result)
		if err == nil {
			err = report.CheckImage()
			operationErr := report.Check("lo", "probe", "00:00:00:00:00:00")
			if !errors.Is(operationErr, ceph.ErrNativeFailure) || errors.Is(operationErr, ErrImageUnsupported) {
				t.Fatalf("operation inferred image failure: %v", operationErr)
			}
		}
		if !errors.Is(err, ceph.ErrNativeFailure) || errors.Is(err, ErrImageUnsupported) {
			t.Fatalf("probe inferred image failure: %v", err)
		}
	}
	for _, stage := range []string{"version", "filter", "missing version", "missing filter", "fractional exit"} {
		report := valid
		switch stage {
		case "version":
			report.Version = CommandResult{float64(-9), "", ""}
		case "filter":
			report.Filter = CommandResult{float64(137), "", ""}
		case "missing version":
			report.Version = nil
		case "missing filter":
			report.Filter = nil
		case "fractional exit":
			report.Version = CommandResult{float64(0.5), "tcpdump version 4.99.5", ""}
		}
		if err := report.CheckImage(); !errors.Is(err, ceph.ErrNativeFailure) || errors.Is(err, ErrImageUnsupported) {
			t.Fatalf("%s inferred image failure: %v", stage, err)
		}
	}
	for _, code := range []int{126, 127} {
		if _, err := Parse(Result{ExitCode: code}); !errors.Is(err, ErrImageUnsupported) {
			t.Fatalf("missing Python exit %d lost image refusal: %v", code, err)
		}
	}
}
