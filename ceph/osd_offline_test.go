package ceph

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	mobycl "github.com/moby/moby/client"
)

func TestOSDOfflineAdmissionRejectsStaleAndCompetingAttachments(t *testing.T) {
	f := newRetainedFixture(t)
	d, err := osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	stale := *d
	if tool, err := stale.OpenOfflineTool(t.Context(), "tool"); tool != nil || !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("stale tool = %v, %v", tool, err)
	}
	if tool, err := d.OpenOfflineTool(t.Context(), "  "); tool != nil || !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("blank image = %v, %v", tool, err)
	}
	d.offlineTool = &OSDOfflineTool{detached: d, tool: newOfflineStoreTool()}
	if tool, err := d.OpenOfflineTool(t.Context(), "tool"); tool != nil || !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("competing tool = %v, %v", tool, err)
	}
	if osd, err := d.Reopen(t.Context()); osd != nil || !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("attached reopen = %v, %v", osd, err)
	}
	if f.runs != 0 || d.reopened {
		t.Fatal("an attachment consumed or reopened the store")
	}
}

// An unreachable canceler leaves the same invocation owned and refuses a
// second writer even after the container itself becomes usable again.
func TestOfflineToolRetainsUnconfirmedWriter(t *testing.T) {
	target := newNativeTarget(t, "offline-unconfirmed")
	state, err := target.State(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	c := &Container{}
	tool := &offlineStoreTool{cluster: c, container: target, started: state.StartedAt, ready: true}
	v := newOSDVolumeStorage()
	w := &workspaceGeneration{storage: v, name: "shared", users: map[*offlineStoreTool]bool{tool: true}}
	v.workspaces = map[string]*workspaceGeneration{w.name: w}
	tool.workspace.generation = w
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { _, err := tool.run(ctx, waiterCommand(target, "offline-uncertain", time.Minute)); done <- err }()
	target.published(t, "offline-uncertain", "command")
	target.set(func(f *nativeTarget) { f.refuseCancel = true })
	cancel()
	if err := <-done; err == nil {
		t.Fatal("an unconfirmed writer returned success")
	}
	if tool.marker == "" || tool.invocation == nil || c.native.calls.registered() != 1 {
		t.Fatal("the uncertain writer lost its ownership")
	}
	if err := tool.releaseWorkspace(t.Context()); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("release with uncertain writer: %v", err)
	}
	target.set(func(f *nativeTarget) { f.refuseCancel = false })
	if _, err := tool.run(t.Context(), NativeCommand{Argv: []string{"true"}, Timeout: time.Second, MaxStdout: 1024, MaxStderr: 1024}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("another writer was admitted: %v", err)
	}
	if errs := c.native.stopAll(t.Context()); len(errs) != 0 {
		t.Fatal(errs)
	}
}

// The substitute executes the real supervisor against local processes. This
// checks cancellation ownership, not Docker mounting or native Ceph tools.
func TestOfflineToolNativeInvocationCancelsBeforeTopologyCleanup(t *testing.T) {
	target := newNativeTarget(t, "offline-tool")
	state, err := target.State(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	c := &Container{}
	tool := &offlineStoreTool{cluster: c, container: target, started: state.StartedAt, ready: true}
	done := make(chan error, 1)
	go func() {
		_, err := tool.run(t.Context(), NativeCommand{Argv: []string{"python3", "-c", "import time; time.sleep(30)"}, Timeout: time.Minute, MaxStdout: 1024, MaxStderr: 1024})
		done <- err
	}()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for c.native.calls.registered() == 0 {
		select {
		case <-deadline.C:
			t.Fatal("offline command never registered")
		case <-time.After(time.Millisecond):
		}
	}
	c.native.cancelAll()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("cancellation succeeded as a command result")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("native cancellation did not unblock the topology owner")
	}
	if c.native.calls.registered() != 0 {
		t.Fatal("confirmed offline cancellation remained owned")
	}
}

func TestOSDOfflineVolumeSubpathAPI(t *testing.T) {
	for _, tc := range []struct {
		server, pin, effective string
		supported              bool
	}{
		{"1.56", "1.43", "1.43", false},
		{"1.56", "1.45", "1.45", true},
		{"1.44", "", "1.44", false},
		{"1.45", "", "1.45", true},
	} {
		t.Run("server-"+tc.server+"-pin-"+tc.pin, func(t *testing.T) {
			t.Setenv("DOCKER_API_VERSION", tc.pin)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/_ping" {
					t.Errorf("unexpected Docker request: %s", r.URL.Path)
				}
				w.Header().Set("API-Version", tc.server)
			}))
			defer server.Close()
			docker, err := mobycl.New(mobycl.WithHost("tcp://"+server.Listener.Addr().String()), mobycl.WithAPIVersionFromEnv())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = docker.Close() }()
			err = checkVolumeSubpath(t.Context(), docker)
			if docker.ClientVersion() != tc.effective || (err == nil) != tc.supported {
				t.Fatalf("client API %s, mount check: %v", docker.ClientVersion(), err)
			}
			if err != nil && !strings.Contains(err.Error(), tc.effective) {
				t.Fatalf("missing effective API: %v", err)
			}
		})
	}
}

// Replay the helper after a lost success reply, including after name reuse.
func TestWorkspaceReleaseReplay(t *testing.T) {
	root := t.TempDir()
	run := func(path, id, action string) string {
		t.Helper()
		out, err := exec.CommandContext(t.Context(), "python3", "-c", workspaceScript, root, path, id, action).CombinedOutput()
		if err != nil {
			t.Fatalf("%s: %s: %v", action, out, err)
		}
		return strings.TrimSpace(string(out))
	}
	old := run("work/old", "", "open")
	sibling := run("work/sibling", "", "open")
	if err := os.Symlink("../sibling", filepath.Join(root, "work/old/link")); err != nil {
		t.Fatal(err)
	}
	run("work/old", old, "release")
	if _, err := os.Stat(filepath.Join(root, "work/old")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("old directory remains", err)
	}
	run("work/old", old, "release")
	fresh := run("work/fresh", "", "open")
	run("work/old", old, "release")
	run("work/fresh", fresh, "open")
	run("work/sibling", sibling, "open")
}
