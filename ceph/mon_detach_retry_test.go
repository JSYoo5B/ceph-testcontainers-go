package ceph

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/monstore"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

const detachRetryChildEnv = "CEPH_TEST_DETACH_RETRY_CHILD"

// detachRetryControl adds the replacement material reads to the MON lifecycle
// control.
type detachRetryControl struct{ *monitorLifecycleControl }

func (control detachRetryControl) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	call := strings.Join(args, " ")
	switch {
	case strings.HasSuffix(call, " auth get mon."):
		return 0, healthDetailsFixtureStream("[mon.]\n\tkey = fixture\n"), nil
	case strings.HasSuffix(call, " fsid"):
		return 0, healthDetailsFixtureStream(clientMonitorFSID + "\n"), nil
	case strings.Contains(call, " mon getmap -o "), strings.HasPrefix(call, "rm -f "):
		return 0, healthDetailsFixtureStream(""), nil
	}
	return control.monitorLifecycleControl.Exec(ctx, args, opts...)
}

// An uncertain Replace leaves RemoveRequested on the attachment. Detach of
// that MON repeats the removal and confirms it. Testcontainers reads
// DOCKER_HOST once per process, so a child process runs the calls against a
// small Docker API that holds the store volume and no container.
func TestDetachAcceptsAMonitorWhoseRemovalWasRequested(t *testing.T) {
	if os.Getenv(detachRetryChildEnv) != "" {
		testDetachAfterRequestedRemoval(t)
		return
	}
	var volume map[string]any
	removals := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("API-Version", "1.47")
		reply := any(map[string]any{})
		switch {
		case strings.HasSuffix(r.URL.Path, "/_ping"), strings.HasSuffix(r.URL.Path, "/info"):
		case strings.HasSuffix(r.URL.Path, "/volumes/create"):
			if err := json.NewDecoder(r.Body).Decode(&volume); err != nil {
				t.Error(err)
			}
			volume["CreatedAt"] = "2027-01-01T00:00:00Z"
			reply = volume
		case volume != nil && path.Base(r.URL.Path) == volume["Name"]:
			reply = volume
		case strings.HasSuffix(r.URL.Path, "/containers/json"):
			reply = []any{}
		case r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/containers/removed-monitor"):
			removals++
			w.WriteHeader(http.StatusNoContent)
			return
		default:
			w.WriteHeader(http.StatusNotFound)
			reply = map[string]string{"message": "not found"}
		}
		_ = json.NewEncoder(w).Encode(reply)
	}))
	defer server.Close()
	home := t.TempDir()
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestDetachAcceptsAMonitorWhoseRemovalWasRequested$", "-test.v")
	cmd.Env = append(os.Environ(), detachRetryChildEnv+"=1", "HOME="+home, "USERPROFILE="+home,
		"DOCKER_HOST=tcp://"+server.Listener.Addr().String(), "DOCKER_TLS_VERIFY=", "DOCKER_API_VERSION=", "TESTCONTAINERS_RYUK_DISABLED=true")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("child: %v\n%s", err, out)
	}
	if removals != 1 {
		t.Fatalf("container removals = %d, want 1", removals)
	}
}

func testDetachAfterRequestedRemoval(t *testing.T) {
	control := &monitorLifecycleControl{members: []string{"a", "b", "c"}, quorum: []string{"a", "b", "c"}}
	c := monitorLifecycleFixture(control)
	c.settings.monitorVolume = true
	c.controlPlane.publish(detachRetryControl{control}, nil)
	b := &MonitorContainer{Container: &monitorLifecycleDaemon{}, DaemonName: "b", owner: c}
	c.members.roster.addMonitor("b", b)
	store, err := c.monStores.Begin("b")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Create(t.Context()); err != nil {
		t.Fatal(err)
	}
	store.Phase, store.Endpoint = monstore.Bound, &monstore.Endpoint{}
	store.Attachment = &monstore.Attachment{ID: b.GetContainerID(), RemoveRequested: true}
	d, err := b.Detach(t.Context())
	if err != nil || d == nil || !d.ready || store.Attachment != nil || c.members.roster.monitor("b") != nil {
		t.Fatalf("Detach = %+v, %v; attachment %+v", d, err, store.Attachment)
	}

	// Reopen names its wait for the quorum, but not a refused membership.
	control.quorum = []string{"a"}
	if _, err := d.Reopen(t.Context()); !errors.Is(err, context.DeadlineExceeded) || !strings.HasPrefix(err.Error(), "wait for surviving MON quorum before reopen: ") {
		t.Fatalf("Reopen without a majority: %v", err)
	}
	control.members, control.quorum = []string{"a", "c"}, []string{"a", "c"}
	if _, err := d.Reopen(t.Context()); !errors.Is(err, ErrInvalidRequest) || !strings.HasSuffix(err.Error(), "retained monitor b is no longer a monmap member") || strings.Contains(err.Error(), "wait for") {
		t.Fatalf("Reopen of a removed member: %v", err)
	}
}
