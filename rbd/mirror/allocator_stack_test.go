package mirror

import (
	"maps"
	"slices"
	"testing"

	"github.com/testcontainers/testcontainers-go"
)

// A receiver starts with the stack method of the build: Ceph's own on the
// ordinary path, frame pointers under ceph_bug_76967. The caller's options come
// later and can replace it. make test runs this test in both builds.
func TestDaemonStartCarriesTheBuildStackMethod(t *testing.T) {
	const method = "TCMALLOC_STACKTRACE_METHOD"
	want := map[string]string{}
	if daemonEnv != nil {
		want[method] = "generic_fp"
	}
	request := func(later ...testcontainers.ContainerCustomizer) *testcontainers.GenericContainerRequest {
		t.Helper()
		req := &testcontainers.GenericContainerRequest{}
		for _, option := range append(daemonStart(TimingProfile{}, "client.rbd-mirror.test"), later...) {
			if err := option.Customize(req); err != nil {
				t.Fatal(err)
			}
		}
		return req
	}
	req := request()
	if !maps.Equal(req.Env, want) {
		t.Fatalf("receiver environment %q, want %q", req.Env, want)
	}
	if !slices.Equal(req.Entrypoint, []string{"rbd-mirror"}) || !slices.Contains(req.Cmd, "client.rbd-mirror.test") {
		t.Fatalf("receiver command %q %q", req.Entrypoint, req.Cmd)
	}
	if req := request(testcontainers.WithEnv(map[string]string{method: "libgcc"})); req.Env[method] != "libgcc" {
		t.Fatalf("the caller's stack method was replaced: %q", req.Env)
	}
}
