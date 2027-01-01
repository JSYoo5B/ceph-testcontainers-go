package quiesce

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/fstest"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/internal/volbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/subvolume"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

type quiesceTestControl struct {
	*clustertest.CannedCommandContainer
	id, state                          string
	version                            uint64
	members                            map[string]any
	timeout, expiration                float64
	mutations                          int
	failQuery, lostCreate, lostRelease bool
	releaseInProgress                  bool
}

func (f *quiesceTestControl) Exec(ctx context.Context, argv []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	args := argv[3:]
	if len(args) < 2 || args[0] != "fs" || args[1] != "quiesce" {
		return f.CannedCommandContainer.Exec(ctx, argv, opts...)
	}
	flag := func(name string) string {
		for i, arg := range args {
			if arg == name && i+1 < len(args) {
				return args[i+1]
			}
		}
		return ""
	}
	f.Calls = append(f.Calls, slices.Clone(args))
	if f.failQuery && slices.Contains(args, "--query") {
		return 0, nil, errors.New("injected query failure")
	}
	if slices.Contains(args, "--release") {
		f.mutations++
		if flag("--if-version") != strconv.FormatUint(f.version, 10) {
			return 0, nil, errors.New("ESTALE")
		}
		f.state = "RELEASED"
		if f.releaseInProgress {
			f.state = "RELEASING"
		}
		f.version++
		if f.lostRelease {
			f.lostRelease = false
			return 0, nil, errors.New("lost release reply")
		}
	} else if !slices.Contains(args, "--query") {
		f.mutations++
		if flag("--if-version") != "0" {
			return 0, nil, errors.New("exclusive create missing")
		}
		f.id = flag("--set-id")
		f.state = "QUIESCED"
		f.version = 12
		f.timeout, _ = strconv.ParseFloat(flag("--timeout"), 64)
		f.expiration, _ = strconv.ParseFloat(flag("--expiration"), 64)
		f.members = map[string]any{"file:/volumes/group/volume/unique-id": map[string]any{"excluded": false}}
		if f.lostCreate {
			f.lostCreate = false
			return 0, nil, errors.New("lost create reply")
		}
	}
	data, _ := json.Marshal(map[string]any{"sets": map[string]any{f.id: map[string]any{"version": f.version, "state": map[string]any{"name": f.state}, "timeout": f.timeout, "expiration": f.expiration, "members": f.members}}})
	var header [8]byte
	header[0] = 1
	binary.BigEndian.PutUint32(header[4:], uint32(len(data)))
	return 0, bytes.NewReader(append(header[:], data...)), nil
}

// quiesceFixture returns the shared filesystem with the confirmed identity of
// its subvolume "volume" in "group", as cephfs/subvolume records it.
func quiesceFixture(t *testing.T) (*fstest.Filesystem, *quiesceTestControl, *volbase.Volume) {
	t.Helper()
	fs := fstest.NewFilesystem()
	volume := &volbase.Volume{Core: fs.Core, FilesystemID: 41, Name: "volume", Group: "group",
		Path: "/volumes/group/volume/unique-id", CreatedAt: "2026-10-03 00:00:01.123456", Ready: true}
	fs.Control.Output["get_command_descriptions"] = `{"cmd000":{"sig":["fs","quiesce",{"name":"vol_name","type":"CephString"}],"help":""}}`
	fake := &quiesceTestControl{CannedCommandContainer: fs.Control}
	fs.Core.Cluster().Container = fake
	return fs, fake, volume
}

func TestMissingQuiesceDoesNotCreateSet(t *testing.T) {
	fs, control, volume := quiesceFixture(t)
	control.Output["get_command_descriptions"] = fstest.ManagerCommands
	control.Output["tell mgr version"] = `{"version":"18.2.8","release":"reef","release_type":"stable"}`
	q, err := start(t.Context(), fs.Core, []*volbase.Volume{volume}, Config{Timeout: time.Second, Expiration: time.Minute})
	var refusal *ceph.OperationError
	if q != nil || !errors.Is(err, ceph.ErrUnsupported) || !errors.As(err, &refusal) || refusal.Target != "active MGR" || refusal.Version != "18.2.8" || control.mutations != 0 {
		t.Fatal(q, err, control.mutations)
	}
}

func TestCephFSQuiesceVersionReleaseAndCopiedHandle(t *testing.T) {
	fs, control, volume := quiesceFixture(t)
	cfg := Config{Timeout: 10 * time.Second, Expiration: 30 * time.Second}
	q, err := start(t.Context(), fs.Core, []*volbase.Volume{volume}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if state, err := q.Status(t.Context()); err != nil || state.State != "QUIESCED" || state.Version != 12 || state.Timeout != cfg.Timeout.Seconds() || state.Expiration != cfg.Expiration.Seconds() {
		t.Fatal(state, err)
	}
	if control.mutations != 1 {
		t.Fatal("query changed native expiration")
	}
	copy := *q
	if err := copy.Release(t.Context()); err != nil {
		t.Fatal(err)
	}
	control.version++
	control.state = "QUIESCED" // An outside later set is preserved.
	if err := q.Release(t.Context()); err != nil || control.mutations != 2 {
		t.Fatal("stale copied handle changed a later native set", err)
	}
}

func TestCephFSQuiesceOutsideEditsAndExpiryRefused(t *testing.T) {
	for _, change := range []string{"version", "members", "expiry"} {
		t.Run(change, func(t *testing.T) {
			fs, control, volume := quiesceFixture(t)
			q, err := start(t.Context(), fs.Core, []*volbase.Volume{volume}, Config{Timeout: 10 * time.Second, Expiration: 30 * time.Second})
			if err != nil {
				t.Fatal(err)
			}
			switch change {
			case "version":
				control.version++
			case "members":
				control.members["file:/volumes/foreign"] = map[string]any{"excluded": false}
			case "expiry":
				control.state = "EXPIRED"
			}
			if err := q.Release(t.Context()); err == nil || control.mutations != 1 {
				t.Fatal("changed checkpoint state accepted release", err)
			}
		})
	}
}

func TestCephFSQuiesceUncertainRepliesRetainRecoveryHandle(t *testing.T) {
	fs, control, volume := quiesceFixture(t)
	control.lostCreate = true
	q, err := start(t.Context(), fs.Core, []*volbase.Volume{volume}, Config{Timeout: 10 * time.Second, Expiration: 30 * time.Second})
	if err == nil || q == nil || !q.state.confirmed {
		t.Fatal("lost persisted create lost its lease", err)
	}
	control.lostRelease = true
	if err := q.Release(t.Context()); err == nil {
		t.Fatal("lost release reply suppressed")
	}
	if err := q.Release(t.Context()); err != nil || control.mutations != 2 {
		t.Fatal("release retry duplicated mutation", err)
	}
}

func TestUnconfirmedQuiesceStartCanBeInspectedButCannotRelease(t *testing.T) {
	fs, control, volume := quiesceFixture(t)
	control.failQuery = true
	q, err := start(t.Context(), fs.Core, []*volbase.Volume{volume}, Config{Timeout: time.Second, Expiration: time.Minute})
	if err == nil || q == nil {
		t.Fatalf("failed readback: %v, %v", q, err)
	}
	control.failQuery = false
	if state, err := q.Status(t.Context()); err != nil || state.State != "QUIESCED" {
		t.Fatalf("inspection: %+v, %v", state, err)
	}
	if err := q.Release(t.Context()); err == nil || control.mutations != 1 {
		t.Fatalf("unconfirmed release: mutations=%d, err=%v", control.mutations, err)
	}
}

func TestReleaseRetryWhileNativeReleaseIsInProgress(t *testing.T) {
	fs, control, volume := quiesceFixture(t)
	q, err := start(t.Context(), fs.Core, []*volbase.Volume{volume}, Config{Timeout: time.Second, Expiration: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	control.lostRelease, control.releaseInProgress = true, true
	if err := q.Release(t.Context()); err == nil {
		t.Fatal("missing lost reply")
	}
	if err := q.Release(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || control.mutations != 2 {
		t.Fatalf("a duplicate release must be refused while the first is in progress: %v", err)
	}
	control.state = "RELEASED"
	if err := q.Release(t.Context()); err != nil || control.mutations != 2 {
		t.Fatalf("release retry: %v, mutations %d", err, control.mutations)
	}
}

func TestCephFSQuiesceValidationAndDecoder(t *testing.T) {
	fs, control, volume := quiesceFixture(t)
	for _, config := range []Config{{}, {Timeout: time.Second}, {Expiration: time.Second}} {
		if _, err := start(t.Context(), fs.Core, []*volbase.Volume{volume}, config); !errors.Is(err, ceph.ErrInvalidRequest) || control.mutations != 0 {
			t.Fatal("unbounded quiesce accepted")
		}
	}
	foreign := *volume
	foreign.Core = fstest.NewFilesystem().Core
	unconfirmed := *volume
	unconfirmed.Ready = false
	removed := *volume
	removed.Removed = true
	for _, volumes := range [][]*volbase.Volume{nil, {nil}, {&foreign}, {volume, volume}} {
		if _, err := start(t.Context(), fs.Core, volumes, Config{Timeout: time.Second, Expiration: time.Second}); !errors.Is(err, ceph.ErrInvalidRequest) || control.mutations != 0 {
			t.Fatalf("invalid quiesce members %v: %v", volumes, err)
		}
	}
	for _, volumes := range [][]*volbase.Volume{{&unconfirmed}, {&removed}} {
		if _, err := start(t.Context(), fs.Core, volumes, Config{Timeout: time.Second, Expiration: time.Second}); err == nil || control.mutations != 0 {
			t.Fatal("invalid quiesce member accepted")
		}
	}
	// A handle that package subvolume did not create has no volume identity.
	if _, err := Start(t.Context(), nil, []*subvolume.Subvolume{{Name: "volume", GroupName: "group"}}, Config{Timeout: time.Second, Expiration: time.Second}); err == nil || control.mutations != 0 {
		t.Fatal("an unowned subvolume descriptor was accepted")
	}
	base := `{"sets":{"id":{"version":12,"state":{"name":"QUIESCED"},"timeout":10.0,"expiration":30.0,"members":{"file:/volumes/owned":{"excluded":false}}}}}`
	for _, data := range []string{"null", `{}`, `{"sets":null}`, `{"sets":{}}`, strings.Replace(base, `"version":12`, `"version":0`, 1), strings.Replace(base, "QUIESCED", "unknown", 1), strings.Replace(base, `"excluded":false`, `"excluded":true`, 1), strings.Replace(base, `,"timeout":10.0`, ``, 1), strings.Replace(base, `,"expiration":30.0`, ``, 1), strings.Replace(base, `"excluded":false`, ``, 1), strings.Replace(base, "file:/", "inode:", 1)} {
		if _, err := decodeSet([]byte(data), "id"); err == nil {
			t.Fatal("invalid native quiesce state accepted", data)
		}
	}
	for _, data := range []string{`{}`, `{"sets":null}`} {
		_, err := decodeSet([]byte(data), "id")
		var lost ownershipError
		if err == nil || errors.As(err, &lost) {
			t.Fatalf("incomplete sets were classified as ownership loss: %s: %v", data, err)
		}
	}
	if _, err := decodeSet([]byte(`{"sets":{}}`), "id"); err == nil {
		t.Fatal("explicit empty sets did not establish absence")
	} else {
		var lost ownershipError
		if !errors.As(err, &lost) {
			t.Fatalf("explicit empty sets should establish absence: %v", err)
		}
	}
	if state, err := decodeSet([]byte(base), "id"); err != nil || state.Timeout != 10 || state.Expiration != 30 || len(state.Members) != 1 {
		t.Fatalf("complete native quiesce state: %+v %v", state, err)
	}
}

// A Set that Start did not return refuses every operation without a command.
func TestSetWithoutAStartIsUnavailable(t *testing.T) {
	for name, q := range map[string]*Set{"nil": nil, "zero": {}} {
		if q.ID() != "" {
			t.Errorf("%s: ID = %q", name, q.ID())
		}
		if _, err := q.Status(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s: Status error = %v", name, err)
		}
		if err := q.Release(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s: Release error = %v", name, err)
		}
	}
}
