package integration_test

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/testcontainers/testcontainers-go"
)

// verificationCluster declares a cluster whose logs a test verifies. Its pool
// gives WaitForClean a PG. The MON updates POOL_NO_REDUNDANCY some time after
// a pool with one replica appears, also after WaitForClean, so the check is
// off to keep that warning out of the verified window.
func verificationCluster(t *testing.T, osds int) []testcontainers.ContainerCustomizer {
	t.Helper()
	path := filepath.Join(t.TempDir(), "verification.conf")
	if err := os.WriteFile(path, []byte("[global]\nmon_warn_on_pool_no_redundancy = false\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return []testcontainers.ContainerCustomizer{ceph.WithConfigFile(path),
		ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(osds).WithPoolDefaults(1, 1).WithPools(ceph.PoolConfig{Name: "tc-clean", Application: "rados"}))}
}

// finalizationRecorder is the test for a finalization whose failures the
// test expects: it records them instead of failing the test, and runs the
// finalization once, when the test calls finalize or at the latest in the
// test's cleanup.
type finalizationRecorder struct {
	testing.TB
	mu      sync.Mutex
	failed  bool
	errors  []string
	cleanup func()
	once    sync.Once
}

func (r *finalizationRecorder) Cleanup(cleanup func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cleanup = cleanup
}

func (r *finalizationRecorder) finalize() {
	r.once.Do(func() {
		r.mu.Lock()
		cleanup := r.cleanup
		r.mu.Unlock()
		if cleanup != nil {
			cleanup()
		}
	})
}

func (r *finalizationRecorder) Failed() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.failed
}

func (r *finalizationRecorder) Errorf(format string, args ...any) {
	r.mu.Lock()
	r.failed = true
	r.errors = append(r.errors, fmt.Sprintf(format, args...))
	r.mu.Unlock()
	r.TB.Logf("recorded finalization failure: "+format, args...)
}

func (r *finalizationRecorder) Error(args ...any) { r.Errorf("%s", fmt.Sprint(args...)) }
func (r *finalizationRecorder) Fail()             { r.Errorf("failed") }

func (r *finalizationRecorder) FailNow() {
	r.Fail()
	runtime.Goexit()
}

func (r *finalizationRecorder) Fatalf(format string, args ...any) {
	r.Errorf(format, args...)
	runtime.Goexit()
}

func (r *finalizationRecorder) Fatal(args ...any) {
	r.Error(args...)
	runtime.Goexit()
}

func (r *finalizationRecorder) failures() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.errors)
}
