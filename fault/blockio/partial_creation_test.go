package blockio

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	control "github.com/JSYoo5B/ceph-testcontainers-go/internal/blockio"
	mobycl "github.com/moby/moby/client"
	"github.com/testcontainers/testcontainers-go"
)

// partialChain is what a failed build left on the host: a backing file, and
// maybe its loop device and a mapping over it. It answers the keeper's
// commands from that state and records each release. It runs no command, so it
// says nothing about the kernel.
type partialChain struct {
	t                   *testing.T
	b                   *Container
	buildError          string
	file, loop, mapping bool
	uuid, table         string // of the mapping
	bytes               int64  // size of the mapping, or of the file without one
	attempt             string
	released            []string
}

// newPartialChain is a backend whose build ended with buildError and left the
// backing file. The caller adds a loop device and a mapping.
func newPartialChain(t *testing.T, buildError string) (*partialChain, *cleanupKeeper) {
	t.Helper()
	keeper := &cleanupKeeper{}
	b := &Container{Container: keeper, name: "owned", instance: "keeper-generation", size: DefaultSize, creationSent: true}
	chain := &partialChain{t: t, b: b, buildError: buildError, file: true, bytes: DefaultSize,
		uuid: "TC-BLK-owned", table: fmt.Sprintf("0 %d linear 7:1 0", DefaultSize/512)}
	b.nativeCommand = chain.command
	return chain, keeper
}

func (p *partialChain) command(ctx context.Context, args ...string) ([]byte, error) {
	p.t.Helper()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if args[3] == "exec" {
		at := slices.Index(args, control.Script)
		return json.Marshal(p.control(args[at+1], args[at+3:]))
	}
	return json.Marshal(p.owner(args[3], args[9:]))
}

func (p *partialChain) owner(action string, args []string) ownerReply {
	done := true
	reply := ownerReply{Lease: p.b.name, Instance: p.b.instance, Done: &done}
	switch action {
	case "inspect", "file":
		// The manifest keeps the error of the build in both replies.
		reply.Error = p.buildError
		reply.File, reply.Inode, reply.FileDev, reply.Bytes = keeperWork+"/data-owned", 42, 9, p.bytes
		if p.loop {
			reply.Loop, reply.LoopMajor, reply.LoopMinor = "/dev/loop1", 7, 1
		}
	case "start-detach":
		if p.mapping {
			p.t.Error("the loop device was detached under its mapping")
		}
		p.attempt, p.loop = args[0], false
		p.released = append(p.released, "loop")
		reply.Attempt = p.attempt
	case "detached":
		reply.Attempt, reply.Detached = p.attempt, !p.loop
	case "unlink":
		if p.loop {
			p.t.Error("the file was removed under its loop device")
		}
		p.file = false
		p.released = append(p.released, "file")
		reply.FileRemoved = true
	default:
		p.t.Errorf("unexpected owner action %q", action)
	}
	return reply
}

func (p *partialChain) control(action string, args []string) control.View {
	view := control.View{Action: action, Name: p.b.name}
	switch action {
	case "observe":
		if view.Exists = p.mapping; p.mapping {
			view.State, view.UUID, view.Major, view.Minor, view.Live, view.InFlight = "ACTIVE", p.uuid, 253, 1, &p.table, []int64{0, 0}
		}
	case "loopid":
		view.File, view.Inode, view.Holders = keeperWork+"/data-owned", 42, []string{}
	case "step":
		if args[0] != "remove" {
			p.t.Errorf("unexpected step %q", args)
		}
		p.mapping = false
		p.released = append(p.released, "mapping")
		view.Op, view.ID, view.Done = args[0], args[2], true
	default:
		p.t.Errorf("unexpected control action %q", action)
	}
	return view
}

func TestTerminateReleasesWhatAFailedBuildLeft(t *testing.T) {
	for _, tc := range []struct {
		name, buildError string
		left             func(*partialChain)
		released         []string
	}{
		{"file without a loop device", "losetup exited 1", func(*partialChain) {}, []string{"file"}},
		{"loop device without a mapping", "dmsetup exited 1", func(p *partialChain) { p.loop = true }, []string{"loop", "file"}},
		// The build could not read the size, and a later read gives the right one.
		{"mapping whose size was not read", "blockdev exited 1", func(p *partialChain) { p.loop, p.mapping = true, true }, []string{"mapping", "loop", "file"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chain, keeper := newPartialChain(t, tc.buildError)
			tc.left(chain)
			if err := chain.b.Restore(t.Context()); !errors.Is(err, ceph.ErrNativeFailure) || !strings.Contains(err.Error(), tc.buildError) || len(chain.released) != 0 {
				t.Fatalf("Restore of a failed build released %v: %v", chain.released, err)
			}
			// The keeper goes last: its failed removal keeps nothing else.
			keeper.failures = 1
			if err := chain.b.Terminate(t.Context()); err == nil || chain.b.released || !slices.Equal(chain.released, tc.released) {
				t.Fatalf("released %v before the keeper, want %v: %v", chain.released, tc.released, err)
			}
			if chain.file || chain.loop || chain.mapping {
				t.Fatalf("left %+v", chain)
			}
			if err := chain.b.Terminate(t.Context()); err != nil || !chain.b.released || keeper.calls != 2 || !slices.Equal(chain.released, tc.released) {
				t.Fatalf("the retry released %v after %d keeper removals: %v", chain.released, keeper.calls, err)
			}
		})
	}
}

func TestTerminateKeepsAMappingThatIsNotProvenOwned(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*partialChain)
		want string
	}{
		{"another size", func(p *partialChain) { p.bytes -= 512 }, "device size is incomplete"},
		{"another UUID", func(p *partialChain) { p.uuid = "TC-BLK-other" }, "unrecognized mapping"},
		{"another loop device", func(p *partialChain) { p.table = fmt.Sprintf("0 %d linear 7:9 0", DefaultSize/512) }, "unrecognized mapping"},
		{"another target", func(p *partialChain) { p.table = fmt.Sprintf("0 %d error", DefaultSize/512) }, "unrecognized mapping"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chain, keeper := newPartialChain(t, "created mapping has another size")
			chain.loop, chain.mapping = true, true
			own := *chain
			tc.edit(chain)
			for range 2 {
				if err := chain.b.Terminate(t.Context()); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("Terminate: %v, want %q", err, tc.want)
				}
			}
			if len(chain.released) != 0 || !chain.file || !chain.loop || !chain.mapping || keeper.calls != 0 || chain.b.released {
				t.Fatalf("released %v and %d keepers; want everything kept", chain.released, keeper.calls)
			}
			// The same handle releases the chain once the mapping is its own again.
			chain.uuid, chain.table, chain.bytes = own.uuid, own.table, own.bytes
			if err := chain.b.Terminate(t.Context()); err != nil || !slices.Equal(chain.released, []string{"mapping", "loop", "file"}) || keeper.calls != 1 {
				t.Fatalf("retry released %v and %d keepers: %v", chain.released, keeper.calls, err)
			}
		})
	}
}

// helperEngine is a Docker engine that lists one helper and removes it.
type helperEngine struct {
	mu         sync.Mutex
	label      string // the owner label of the helper
	failures   int    // removals that fail first
	filters    string // of the last list
	helper     bool   // the helper exists
	asked      int    // removal requests
	unforeseen []string
}

func (e *helperEngine) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	e.mu.Lock()
	defer e.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	switch {
	case r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/containers/json"):
		e.filters = r.URL.Query().Get("filters")
		list := []map[string]any{}
		if e.helper {
			list = append(list, map[string]any{"Id": "lost-helper", "Labels": map[string]string{ownerLabel: e.label}})
		}
		_ = json.NewEncoder(w).Encode(list)
	case r.Method == http.MethodDelete && strings.HasSuffix(r.URL.Path, "/containers/lost-helper") && r.URL.Query().Get("force") == "1":
		e.asked++
		if e.failures > 0 {
			e.failures--
			http.Error(w, `{"message":"removal failed"}`, http.StatusInternalServerError)
			return
		}
		e.helper = false
		w.WriteHeader(http.StatusNoContent)
	default:
		e.unforeseen = append(e.unforeseen, r.Method+" "+r.URL.String())
		http.Error(w, `{"message":"unexpected"}`, http.StatusNotImplemented)
	}
}

// lostHelper is a backend whose helper was created without a reply.
func lostHelper(t *testing.T, engine *helperEngine) *Container {
	t.Helper()
	server := httptest.NewServer(engine)
	t.Cleanup(server.Close)
	client, err := mobycl.New(mobycl.WithHost("tcp://"+strings.TrimPrefix(server.URL, "http://")), mobycl.WithAPIVersion("1.51"))
	if err != nil {
		t.Fatal(err)
	}
	return &Container{name: "owned", size: DefaultSize, docker: &testcontainers.DockerClient{Client: client}}
}

func TestTerminateRemovesAHelperWhoseCreateReplyWasLost(t *testing.T) {
	engine := &helperEngine{label: "owned", helper: true, failures: 1}
	b := lostHelper(t, engine)
	if err := b.Terminate(t.Context()); err == nil || b.released || !engine.helper {
		t.Fatalf("a failed removal released the backend: %v", err)
	}
	if err := b.Terminate(t.Context()); err != nil || !b.released || engine.helper || engine.asked != 2 {
		t.Fatalf("the helper remains after %d removals: %v", engine.asked, err)
	}
	if !strings.Contains(engine.filters, ownerLabel+"=owned") || len(engine.unforeseen) != 0 {
		t.Fatalf("listed with %s; other requests %v", engine.filters, engine.unforeseen)
	}
}

func TestTerminateKeepsAHelperWithAnotherOwnerLabel(t *testing.T) {
	engine := &helperEngine{label: "another-backend", helper: true}
	b := lostHelper(t, engine)
	if err := b.Terminate(t.Context()); err == nil || !strings.Contains(err.Error(), "helper ownership differs") || b.released || engine.asked != 0 || !engine.helper {
		t.Fatalf("a foreign helper got %d removals: %v", engine.asked, err)
	}
}

// A caller that gave up waiting for a build finds it finished later.
func TestRestoreAdoptsAFinishedBuildOnlyWithItsOwnMapping(t *testing.T) {
	chain, keeper := newPartialChain(t, "")
	chain.loop, chain.mapping, chain.uuid = true, true, "TC-BLK-other"
	if err := chain.b.Restore(t.Context()); err == nil || !strings.Contains(err.Error(), "not confirmed") || chain.b.ready {
		t.Fatalf("a foreign mapping was adopted: %v", err)
	}
	chain.uuid = "TC-BLK-owned"
	if err := chain.b.Restore(t.Context()); err != nil || !chain.b.ready || len(chain.released) != 0 {
		t.Fatalf("the finished build was not adopted: %v", err)
	}
	if status, err := chain.b.Status(t.Context()); err != nil || status.Identity == nil || status.Identity.UUID != "TC-BLK-owned" || status.Identity.Size != DefaultSize {
		t.Fatalf("status %+v: %v", status, err)
	}
	if err := chain.b.Terminate(t.Context()); err != nil || !slices.Equal(chain.released, []string{"mapping", "loop", "file"}) || keeper.calls != 1 {
		t.Fatalf("released %v and %d keepers: %v", chain.released, keeper.calls, err)
	}
}
