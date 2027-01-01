package harness

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
)

// ReceiptFacts are the fields that every receipt starts with.
type ReceiptFacts struct {
	// Release is the version that the named daemon reports.
	Release string `json:"release"`
	// Platform is the system that the Ceph containers run on, such as
	// linux/arm64. The test process can run on another one.
	Platform string `json:"platform"`
	// Run is "<run ID>/<run attempt>" of the workflow, empty outside CI.
	Run string `json:"run,omitempty"`
}

// ReceiptFactsOf reads the release from daemon, such as "osd.0", and the
// platform from ctr, a container of the same engine.
func ReceiptFactsOf(t *testing.T, ctx context.Context, cluster *ceph.Container, ctr testcontainers.Container, daemon string) ReceiptFacts {
	t.Helper()
	raw, err := cluster.Ceph(ctx, "tell", daemon, "version")
	if err != nil {
		t.Fatalf("release of %s: %v", daemon, err)
	}
	release, err := daemonRelease(raw)
	if err != nil {
		t.Fatalf("release of %s: %v", daemon, err)
	}
	return ReceiptFacts{Release: release, Platform: ContainerPlatform(t, ctx, ctr), Run: workflowRun(os.Getenv)}
}

// ContainerPlatform returns the system of ctr in the form of a Go platform.
func ContainerPlatform(t *testing.T, ctx context.Context, ctr testcontainers.Container) string {
	t.Helper()
	platform, err := unamePlatform(ExecOutput(t, ctx, ctr, "uname", "-sm"))
	if err != nil {
		t.Fatal(err)
	}
	return platform
}

func daemonRelease(raw []byte) (string, error) {
	var version struct {
		Version string `json:"version"`
	}
	if err := json.Unmarshal(raw, &version); err != nil {
		return "", fmt.Errorf("decode version: %w: %.256s", err, raw)
	}
	if version.Version == "" {
		return "", fmt.Errorf("the daemon reports no version: %.256s", raw)
	}
	return version.Version, nil
}

func unamePlatform(out string) (string, error) {
	fields := strings.Fields(out)
	if len(fields) != 2 {
		return "", fmt.Errorf("unexpected uname -sm output %q", out)
	}
	machine := fields[1]
	switch machine {
	case "x86_64":
		machine = "amd64"
	case "aarch64":
		machine = "arm64"
	}
	return strings.ToLower(fields[0]) + "/" + machine, nil
}

func workflowRun(getenv func(string) string) string {
	run := getenv("GITHUB_RUN_ID")
	if run == "" {
		return ""
	}
	return run + "/" + getenv("GITHUB_RUN_ATTEMPT")
}
