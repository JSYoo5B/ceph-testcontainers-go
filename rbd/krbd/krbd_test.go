package krbd

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelowner"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// probeHelper returns a completed child command inside a successful
// supervisor reply. Cleanup finds no mapping for this partial fixture.
type probeHelper struct {
	testcontainers.Container
	probe supervised.Result
	calls []string
}

func (h *probeHelper) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	if !clustertest.Supervised(args) || len(args) < 8 {
		return 1, nil, errors.New("expected a supervised command")
	}
	cmd := args[6:]
	switch {
	case slices.Equal(cmd, []string{"cat", "/proc/filesystems"}):
		h.calls = append(h.calls, "probe")
		return 0, bytes.NewReader(clustertest.QuorumEnvelope(h.probe.Stdout, h.probe.Stderr, h.probe.ExitCode, false, false)), nil
	case len(cmd) == 7 && cmd[4] == "observe" && cmd[5] == "record":
		return 0, bytes.NewReader(clustertest.QuorumEnvelope(h.probe.Stdout, nil, 0, false, false)), nil
	case len(cmd) == 7 && cmd[4] == "unmap" && cmd[5] == "record":
		h.calls = append(h.calls, "unmap")
		return 0, bytes.NewReader(clustertest.QuorumEnvelope([]byte(`{"status":"ok","outcome":"released"}`), nil, 0, false, false)), nil
	default:
		h.calls = append(h.calls, cmd[0])
		return 1, nil, errors.New("unexpected helper command")
	}
}

func (h *probeHelper) Terminate(context.Context, ...testcontainers.TerminateOption) error {
	h.calls = append(h.calls, "terminate")
	return nil
}

func TestExt4Registered(t *testing.T) {
	for name, tc := range map[string]struct {
		exit   int
		stdout string
		want   error
	}{
		"registered":            {0, "\text4\n", nil},
		"absent":                {0, "", ceph.ErrEnvironmentUnavailable},
		"failed with ext4":      {1, "\text4\n", ceph.ErrNativeFailure},
		"failed without output": {1, "", ceph.ErrNativeFailure},
	} {
		t.Run(name, func(t *testing.T) {
			helper := &probeHelper{probe: supervised.Result{ExitCode: tc.exit, Stdout: []byte(tc.stdout)}}
			c := &Container{Container: helper}
			if err := c.checkRegistration(t.Context(), "ext4", false); !errors.Is(err, tc.want) {
				t.Fatalf("ext4 probe returned %v, want %v", err, tc.want)
			}
		})
	}
}

func TestPrepareImageStopsOnFailedExt4Probe(t *testing.T) {
	for mode, fs := range map[string]*Ext4{
		"create": {SizeMiB: 64, FormatImage: "formatter"},
		"clone":  {Source: &SnapshotSource{Pool: "pool", Image: "seed", Snapshot: "base"}},
	} {
		for output, stdout := range map[string]string{"partial": "\text4\n", "empty": ""} {
			t.Run(mode+"/"+output, func(t *testing.T) {
				helper := &probeHelper{probe: supervised.Result{ExitCode: 1, Stdout: []byte(stdout), Stderr: []byte("read failed")}}
				plan, err := filesystemOf(fs)
				if err != nil {
					t.Fatal(err)
				}
				c := &Container{Container: helper, RecordID: "record", config: Config{Pool: "pool", Image: "dest", Filesystem: fs}, plan: plan,
					runRBD: func(args []string) (supervised.Result, error) {
						helper.calls = append(helper.calls, strings.Join(args, " "))
						return supervised.Result{}, errors.New("unexpected RBD command")
					},
				}
				err = c.prepareImage(t.Context())
				var failure *ceph.NativeFailure
				if !errors.As(err, &failure) || failure.Program != "cat" || failure.ExitCode != 1 || failure.Reason != "read failed" {
					t.Errorf("missing probe failure: %v", err)
				}
				if c.owned.started {
					t.Error("claimed an image after a failed probe")
				}
				if err := c.Terminate(t.Context()); err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(helper.calls, []string{"probe", "unmap", "terminate"}) {
					t.Errorf("helper and RBD commands: %v", helper.calls)
				}
			})
		}
	}
}

func TestValidate(t *testing.T) {
	cluster, client := &ceph.Container{}, &ceph.ClientConfig{}
	base := Config{Cluster: cluster, Client: client, Pool: "krbd", Image: "subject"}
	config, _, err := validate("img", base)
	if err != nil || config.Timeout != defaultTimeout {
		t.Fatalf("valid config: %+v, %v", config, err)
	}
	for name, mutate := range map[string]func(*Config){
		"no cluster":         func(c *Config) { c.Cluster = nil },
		"no client":          func(c *Config) { c.Client = nil },
		"no pool":            func(c *Config) { c.Pool = "" },
		"image path":         func(c *Config) { c.Image = "a/b" },
		"bad namespace":      func(c *Config) { c.Namespace = "a/b" },
		"writable snapshot":  func(c *Config) { c.Snapshot = "s" },
		"exclusive readonly": func(c *Config) { c.Exclusive, c.ReadOnly = true, true },
		"negative timeout":   func(c *Config) { c.Timeout = -1 },
	} {
		c := base
		mutate(&c)
		if _, _, err := validate("img", c); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, _, err := validate("", base); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Errorf("no image: %v", err)
	}
	snapshot := base
	snapshot.Snapshot, snapshot.ReadOnly = "s", true
	if _, _, err := validate("img", snapshot); err != nil {
		t.Errorf("read-only snapshot: %v", err)
	}
}

func TestRunNeedsOneConfig(t *testing.T) {
	if _, err := Run(t.Context(), "img"); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "requires WithConfig") {
		t.Fatalf("Run without WithConfig: %v", err)
	}
	if _, err := Run(t.Context(), "img", WithConfig(Config{}), WithConfig(Config{})); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "more than one WithConfig") {
		t.Fatalf("Run with two WithConfig: %v", err)
	}
}

func TestMapFailure(t *testing.T) {
	unsupported := kernelowner.Reply{Status: kernelowner.StatusFailed, Raw: []byte(`{"code": 6, "error": "rbd: sysfs write failed\nrbd: map failed: (6) No such device or address"}`)}
	if err := mapFailure(unsupported); !errors.Is(err, ceph.ErrUnsupported) {
		t.Errorf("unsupported features: %v", err)
	}
	other := kernelowner.Reply{Status: kernelowner.StatusFailed, Raw: []byte(`{"code": 1, "error": "rbd: map failed: (1) Operation not permitted"}`)}
	var exit *ceph.NativeFailure
	if err := mapFailure(other); !errors.As(err, &exit) || exit.Program != "rbd" || exit.ExitCode != 1 || !errors.Is(err, ceph.ErrNativeFailure) || !strings.Contains(err.Error(), "nothing was mapped") {
		t.Errorf("other failure: %v", err)
	}
	// rbd device map exits with the low byte of ENOTSUPP (524) and prints it
	// in full; only a non-AES key makes that a missing kernel cipher.
	keyType := kernelowner.Reply{Status: kernelowner.StatusFailed, Raw: []byte(`{"code": 12, "key_type": 2, "error": "rbd: sysfs write failed\nrbd: map failed: (524) Unknown error 524"}`)}
	var classified *ceph.OperationError
	if err := mapFailure(keyType); !errors.Is(err, ceph.ErrEnvironmentUnavailable) || !errors.As(err, &classified) || classified.Capability != "Cephx key type" {
		t.Errorf("aes256k key refused: %v", err)
	}
	for name, raw := range map[string]string{
		"aes key":           `{"code": 12, "key_type": 1, "error": "rbd: map failed: (524) Unknown error 524"}`,
		"no key type":       `{"code": 12, "error": "rbd: map failed: (524) Unknown error 524"}`,
		"ENOMEM":            `{"code": 12, "key_type": 2, "error": "rbd: map failed: (12) Cannot allocate memory"}`,
		"EACCES":            `{"code": 13, "key_type": 2, "error": "rbd: map failed: (13) Permission denied"}`,
		"not the last line": `{"code": 12, "key_type": 2, "error": "rbd: map failed: (524) Unknown error 524\nrbd: other"}`,
	} {
		err := mapFailure(kernelowner.Reply{Status: kernelowner.StatusFailed, Raw: []byte(raw)})
		if !errors.Is(err, ceph.ErrNativeFailure) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// TestMissingSourceOfPlainMapping refuses a plain mapping of an image or a
// snapshot that does not exist: rbd's own failure for the image, and a
// request that names the image and the snapshot for the snapshot.
func TestMissingSourceOfPlainMapping(t *testing.T) {
	const noImage = "rbd: error opening image subject: (2) No such file or directory"
	for name, tc := range map[string]struct {
		info     supervised.Result
		snapshot string
		kind     error
		text     []string
	}{
		"image":    {supervised.Result{ExitCode: 2, Stderr: []byte(noImage)}, "", ceph.ErrNativeFailure, []string{"info krbd/ns/subject", noImage}},
		"snapshot": {supervised.Result{Stdout: []byte(`{"name":"subject","id":"c1"}`)}, "gone", ceph.ErrInvalidRequest, []string{`image krbd/ns/subject has no snapshot "gone"`}},
		"neither":  {supervised.Result{Stdout: []byte(`{"name":"subject","id":"c1"}`)}, "kept", nil, nil},
	} {
		t.Run(name, func(t *testing.T) {
			c := &Container{runRBD: func(args []string) (supervised.Result, error) {
				switch strings.Join(args, " ") {
				case "info --format json krbd/ns/subject":
					return tc.info, nil
				case "snap ls --format json krbd/ns/subject":
					return supervised.Result{Stdout: []byte(`[{"id":4,"name":"kept"}]`)}, nil
				}
				return supervised.Result{}, errors.New("unexpected RBD command")
			}}
			id, err := c.imageIdentity(t.Context(), Config{Pool: "krbd", Namespace: "ns", Image: "subject", Snapshot: tc.snapshot, ReadOnly: true})
			if !errors.Is(err, tc.kind) || (tc.kind == nil) != (id == "c1") {
				t.Fatalf("image ID %q, error %v, want %v", id, err, tc.kind)
			}
			for _, want := range tc.text {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("%v does not name %q", err, want)
				}
			}
		})
	}
}

// rbdHelper answers rbd info and rbd snap ls with supervisor replies, so
// that an error also shows the name the supervisor was given.
type rbdHelper struct {
	testcontainers.Container
	info, list []byte
}

func (h *rbdHelper) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	if slices.Contains(args, "info") {
		return 0, bytes.NewReader(h.info), nil
	}
	return 0, bytes.NewReader(h.list), nil
}

// TestReaderErrorTexts keeps the errors of the image readers, which name the
// commands differently for a plain mapping and for the filesystem mode.
func TestReaderErrorTexts(t *testing.T) {
	reply := func(stdout, stderr string, code int) []byte {
		return clustertest.QuorumEnvelope([]byte(stdout), []byte(stderr), code, false, false)
	}
	const noKeyring = "unable to find a keyring: (2) No such file or directory"
	found := reply(`{"name":"i","id":"c1"}`, "", 0)
	timedOut := clustertest.QuorumEnvelope(nil, nil, 124, true, false)
	clipped := clustertest.QuorumEnvelope(nil, nil, 0, false, true)
	for name, tc := range map[string]struct {
		info, list        []byte
		plain, filesystem string
	}{
		"info failure": {reply("", noKeyring, 2), nil,
			"info p/i: rbd exited 2 (ENOENT): " + noKeyring, "info: rbd exited 2 (ENOENT): " + noKeyring},
		"info timeout": {timedOut, nil, "rbd info process timed out", "rbd info process timed out"},
		"list failure": {found, reply("", "rbd: listing failed", 5),
			"snap ls p/i: rbd exited 5: rbd: listing failed", "snap ls: rbd exited 5: rbd: listing failed"},
		"list output":    {found, reply("!", "", 0), "decode rbd snap ls p/i: invalid", "decode rbd snap ls: invalid"},
		"list timeout":   {found, timedOut, "rbd snap ls process timed out", "rbd snap process timed out"},
		"list truncated": {found, clipped, "rbd snap ls process output was truncated", "rbd snap process output was truncated"},
	} {
		t.Run(name, func(t *testing.T) {
			c := &Container{Container: &rbdHelper{info: tc.info, list: tc.list}, config: Config{Client: &ceph.ClientConfig{}},
				plan: filesystemPlan{Source: &SnapshotSource{Pool: "p", Image: "i", Snapshot: "s"}}}
			_, plain := c.imageIdentity(t.Context(), Config{Pool: "p", Image: "i", Snapshot: "s", ReadOnly: true})
			_, filesystem := c.sourceIdentity(t.Context())
			for _, got := range []struct {
				mode string
				err  error
				want string
			}{{"plain mapping", plain, tc.plain}, {"filesystem", filesystem, tc.filesystem}} {
				if got.err == nil || !strings.Contains(got.err.Error(), got.want) {
					t.Errorf("%s: %v, want %q", got.mode, got.err, got.want)
				}
			}
		})
	}
}

func TestTerminateNil(t *testing.T) {
	var c *Container
	if err := c.Terminate(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestValidateFilesystem(t *testing.T) {
	cluster, client := &ceph.Container{}, &ceph.ClientConfig{}
	fresh := func() *Ext4 {
		return &Ext4{SizeMiB: 64, FormatImage: "debian:bookworm-slim", UID: 1000, GID: 1000, Mode: 0o750}
	}
	clone := func() *Ext4 {
		return &Ext4{Source: &SnapshotSource{Pool: "krbd", Image: "seed", Snapshot: "base"}}
	}
	base := Config{Cluster: cluster, Client: client, Pool: "krbd", Image: "volume"}
	for name, f := range map[string]*Ext4{"fresh": fresh(), "clone": clone()} {
		c := base
		c.Filesystem = f
		if _, _, err := validate("img", c); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	// ReadOnly admits the snapshot of a plain mapping, so only the filesystem
	// rule can refuse this one.
	snapshot := base
	snapshot.Filesystem, snapshot.Snapshot, snapshot.ReadOnly = fresh(), "s", true
	if _, _, err := validate("img", snapshot); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "excludes Snapshot") {
		t.Errorf("snapshot: %v", err)
	}
	for name, mutate := range map[string]func(*Config){
		"read-only":             func(c *Config) { c.Filesystem = fresh(); c.ReadOnly = true },
		"no size":               func(c *Config) { c.Filesystem = fresh(); c.Filesystem.(*Ext4).SizeMiB = 0 },
		"no formatter":          func(c *Config) { c.Filesystem = fresh(); c.Filesystem.(*Ext4).FormatImage = "" },
		"mode with type bits":   func(c *Config) { c.Filesystem = fresh(); c.Filesystem.(*Ext4).Mode = 0o750 | 1<<31 },
		"negative owner":        func(c *Config) { c.Filesystem = fresh(); c.Filesystem.(*Ext4).UID = -1 },
		"clone with size":       func(c *Config) { c.Filesystem = clone(); c.Filesystem.(*Ext4).SizeMiB = 64 },
		"clone with formatter":  func(c *Config) { c.Filesystem = clone(); c.Filesystem.(*Ext4).FormatImage = "debian" },
		"clone with owner":      func(c *Config) { c.Filesystem = clone(); c.Filesystem.(*Ext4).UID = 1000 },
		"clone without snap":    func(c *Config) { c.Filesystem = clone(); c.Filesystem.(*Ext4).Source.Snapshot = "" },
		"clone with bad image":  func(c *Config) { c.Filesystem = clone(); c.Filesystem.(*Ext4).Source.Image = "a/b" },
		"clone without pool":    func(c *Config) { c.Filesystem = clone(); c.Filesystem.(*Ext4).Source.Pool = "" },
		"clone with bad space":  func(c *Config) { c.Filesystem = clone(); c.Filesystem.(*Ext4).Source.Namespace = "a/b" },
		"bad destination image": func(c *Config) { c.Filesystem = fresh(); c.Image = "a@b" },
	} {
		c := base
		mutate(&c)
		if _, _, err := validate("img", c); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// TestFilesystemHandOffNeedsMount refuses the hand-offs, the remount and the
// observation of a fixture that holds no confirmed filesystem mount, and the
// raw device hand-off of a filesystem fixture.
func TestFilesystemHandOffNeedsMount(t *testing.T) {
	unmounted := &Container{confirmed: true, config: Config{Filesystem: &Ext4{}}}
	req := &testcontainers.GenericContainerRequest{}
	if err := unmounted.WithMount("/data")(req); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Errorf("WithMount without a mount: %v", err)
	}
	if err := unmounted.WithDevice("/dev/xvdb")(req); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Errorf("WithDevice of a filesystem fixture: %v", err)
	}
	if err := unmounted.Remount(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Errorf("Remount without a mount: %v", err)
	}
	if _, _, err := unmounted.ObserveMount(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Errorf("ObserveMount without a mount: %v", err)
	}
	mounted := &Container{confirmed: true, mounted: true, Mount: kernelclient.RBDMount{MountPoint: "/run/ctg-kernel-clients/mounts/x"},
		config: Config{Filesystem: &Ext4{}}}
	if err := mounted.WithMount("data")(req); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Errorf("relative target: %v", err)
	}
	if err := mounted.WithMount("/data")(req); err != nil || req.HostConfigModifier == nil {
		t.Fatalf("WithMount of a mounted fixture: %v", err)
	}
	host := &container.HostConfig{}
	req.HostConfigModifier(host)
	if len(host.Mounts) != 1 || host.Mounts[0].Source != mounted.Mount.MountPoint || host.Mounts[0].Target != "/data" || host.Mounts[0].ReadOnly {
		t.Fatalf("the hand-off is %+v", host.Mounts)
	}
}

func TestCreateFailure(t *testing.T) {
	for name, tc := range map[string]struct {
		result supervised.Result
		kind   error
	}{
		"unprotected":   {supervised.Result{ExitCode: 22, Stderr: []byte("rbd: clone error: (22) Invalid argument\n2026 -1 librbd: parent snapshot must be protected")}, ceph.ErrInvalidRequest},
		"missing":       {supervised.Result{ExitCode: 2, Stderr: []byte("rbd: error opening pool: (2) No such file or directory")}, ceph.ErrInvalidRequest},
		"other failure": {supervised.Result{ExitCode: 5, Stderr: []byte("rbd: create error: (5) Input/output error")}, ceph.ErrNativeFailure},
	} {
		if err := createFailure("op", "clone", tc.result); !errors.Is(err, tc.kind) || !strings.Contains(err.Error(), "partial image under the reserved name") {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// TestClaim claims an image under the reserved name only with the parent
// that the fixture's own create or clone gives it, and reports any other
// image as retained without claiming it.
func TestClaim(t *testing.T) {
	type parent = struct {
		Pool      string `json:"pool"`
		Namespace string `json:"pool_namespace"`
		Image     string `json:"image"`
		ID        string `json:"id"`
		Snapshot  string `json:"snapshot"`
		Trash     bool   `json:"trash"`
	}
	source := &SnapshotSource{Pool: "krbd", Image: "seed", Snapshot: "base", ImageID: "aa", SnapshotID: 4}
	for name, tc := range map[string]struct {
		source *SnapshotSource
		found  *imageInfo
		claim  bool
	}{
		"created":              {nil, &imageInfo{ID: "c1"}, true},
		"created as clone":     {nil, &imageInfo{ID: "c1", Parent: &parent{ID: "aa", Snapshot: "base"}}, false},
		"clone":                {source, &imageInfo{ID: "c1", Parent: &parent{ID: "aa", Snapshot: "base"}}, true},
		"clone without parent": {source, &imageInfo{ID: "c1"}, false},
		"clone of another":     {source, &imageInfo{ID: "c1", Parent: &parent{ID: "bb", Snapshot: "base"}}, false},
		"clone of snapshot":    {source, &imageInfo{ID: "c1", Parent: &parent{ID: "aa", Snapshot: "other"}}, false},
	} {
		c := &Container{owned: ownedImage{started: true, uncertain: true, succeeded: true, reserved: "ctg-fs-x"}, Prepared: PreparedImage{Pool: "krbd", Parent: tc.source}}
		err := c.claim("op", tc.found)
		claimed := err == nil && !c.owned.uncertain && c.Prepared.ID == "c1"
		retainedErr := errors.Is(err, kernelclient.ErrUnresolved) && c.owned.uncertain && c.Prepared.ID == "" && !c.owned.removed
		if claimed != tc.claim || (!tc.claim && !retainedErr) {
			t.Errorf("%s: %v, owned %+v, prepared %+v", name, err, c.owned, c.Prepared)
		}
	}
}

// TestTerminateKeepsUnresolvedOutcome returns the unresolved outcome of the
// Terminate that removed the helper again on every later call.
func TestTerminateKeepsUnresolvedOutcome(t *testing.T) {
	retainedErr := retained("op", "the image %s stays", "x")
	c := &Container{helperOff: true, terminal: retainedErr}
	for range 2 {
		if err := c.Terminate(t.Context()); !errors.Is(err, kernelclient.ErrUnresolved) {
			t.Fatalf("a later Terminate returned %v", err)
		}
	}
	if err := (&Container{helperOff: true}).Terminate(t.Context()); err != nil {
		t.Fatalf("a released fixture's later Terminate returned %v", err)
	}
}

// TestTrashMoveFailure retries only an EBUSY refusal, which librbd returns
// before it moves anything, and reports every other failed trash move as
// retained with no known outcome, since librbd can fail after it added the
// trash entry.
func TestTrashMoveFailure(t *testing.T) {
	busy := supervised.Result{ExitCode: ebusy, Stderr: []byte("rbd: error: image still has watchers")}
	for name, tc := range map[string]struct {
		moved   supervised.Result
		expired bool
		retry   bool
		known   bool
		kind    error
	}{
		"busy":         {busy, false, true, true, nil},
		"busy expired": {busy, true, false, true, ceph.ErrNativeFailure},
		"io error":     {supervised.Result{ExitCode: 5, Stderr: []byte("rbd: deferred delete error: (5) Input/output error")}, false, false, false, kernelclient.ErrUnresolved},
		"stale":        {supervised.Result{ExitCode: 116, Stderr: []byte("rbd: deferred delete error: (116) Stale file handle")}, true, false, false, kernelclient.ErrUnresolved},
	} {
		retry, known, err := trashMoveFailure("op", "krbd/img", "c1", tc.moved, tc.expired)
		if retry != tc.retry || known != tc.known || (tc.kind == nil) != (err == nil) || (tc.kind != nil && !errors.Is(err, tc.kind)) {
			t.Errorf("%s: retry %v known %v err %v", name, retry, known, err)
		}
		if !tc.known && (err == nil || !strings.Contains(err.Error(), "no known outcome")) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// failingHelper is a helper container whose removal fails a given number of
// times.
type failingHelper struct {
	testcontainers.Container
	failures int
}

func (h *failingHelper) Terminate(context.Context, ...testcontainers.TerminateOption) error {
	if h.failures > 0 {
		h.failures--
		return errors.New("helper removal failed")
	}
	return nil
}

// TestTerminateKeepsUnknownTrashMove keeps a trash move with no known
// outcome reported, and changes the image no further, when the helper's
// removal fails and Terminate runs again: the failed move may have left the
// owned ID in the trash, which a later removal would otherwise remove by ID.
func TestTerminateKeepsUnknownTrashMove(t *testing.T) {
	var calls [][]string
	inTrash := false
	c := &Container{
		Container: &failingHelper{failures: 1},
		released:  true,
		owned:     ownedImage{started: true, reserved: "ctg-fs-x"},
		Prepared:  PreparedImage{Pool: "krbd", ID: "c1"},
		runRBD: func(args []string) (supervised.Result, error) {
			calls = append(calls, args)
			switch args[0] + " " + args[1] {
			case "trash ls":
				if inTrash {
					return supervised.Result{Stdout: []byte(`[{"id":"c1","name":"fs"}]`)}, nil
				}
				return supervised.Result{Stdout: []byte(`[]`)}, nil
			case "info --format":
				return supervised.Result{Stdout: []byte(`{"id":"c1","name":"fs"}`)}, nil
			case "trash mv":
				// The move failed after it added the trash entry.
				inTrash = true
				return supervised.Result{ExitCode: 5, Stderr: []byte("rbd: deferred delete error: (5) Input/output error")}, nil
			}
			return supervised.Result{ExitCode: 1}, nil
		},
	}
	if err := c.Terminate(t.Context()); !errors.Is(err, kernelclient.ErrUnresolved) || !strings.Contains(err.Error(), "helper removal failed") {
		t.Fatalf("the first Terminate returned %v", err)
	}
	first := len(calls)
	for range 2 {
		if err := c.Terminate(t.Context()); !errors.Is(err, kernelclient.ErrUnresolved) || !strings.Contains(err.Error(), "no known outcome") {
			t.Fatalf("a later Terminate returned %v", err)
		}
	}
	if len(calls) != first {
		t.Fatalf("a later Terminate ran rbd %q", calls[first:])
	}
	if !c.helperOff || c.owned.removed {
		t.Fatalf("helper removed %v, image removed %v", c.helperOff, c.owned.removed)
	}
}

func TestTerminateMissingFilesystemScope(t *testing.T) {
	for message, absent := range map[string]bool{
		"rbd: error opening pool 'krbd': (2) No such file or directory":                                                            true,
		"rbd: error opening default pool 'krbd'\nEnsure that the default pool has been created or specify an alternate pool name.": true,
		"rbd: namespace 'ns' does not exist.":                                                                                      true,
		"rbd: namespace 'other' does not exist.":                                                                                   false,
		"unable to find a keyring: (2) No such file or directory":                                                                  false,
		"monclient: get_monmap_and_config cannot identify monitors to contact":                                                     false,
	} {
		for _, uncertain := range []bool{true, false} {
			c := &Container{Container: &failingHelper{}, released: true, owned: ownedImage{started: true, uncertain: uncertain, reserved: "ctg-fs-x"},
				Prepared: PreparedImage{Pool: "krbd", Namespace: "ns", ID: "c1"},
				runRBD: func(args []string) (supervised.Result, error) {
					return supervised.Result{ExitCode: 2, Stderr: []byte(message)}, nil
				}}
			err := c.Terminate(t.Context())
			if (err == nil) != absent || c.helperOff != absent || c.owned.removed != absent || (!absent && !errors.Is(err, ceph.ErrNativeFailure)) {
				t.Fatalf("%q uncertain=%t: removed=%t helperOff=%t err=%v", message, uncertain, c.owned.removed, c.helperOff, err)
			}
		}
	}
}

func TestFilesystemCarrier(t *testing.T) {
	type wrapped struct{ Filesystem }
	for _, value := range []Filesystem{(*Ext4)(nil), wrapped{Ext4{SizeMiB: 64, FormatImage: "formatter"}}} {
		if _, err := validateFilesystem(WithConfig(Config{Filesystem: value}).config); err == nil {
			t.Fatalf("accepted %T", value)
		}
	}
	for _, pointer := range []bool{false, true} {
		s := SnapshotSource{Pool: "pool", Image: "original", Snapshot: "snap", ImageID: "abc", SnapshotID: 7}
		f := Ext4{Source: &s}
		var v Filesystem = f
		if pointer {
			v = &f
		}
		option := WithConfig(Config{Filesystem: v})
		s.Image, s.ImageID, s.SnapshotID = "other", "xyz", 8
		f.Source = nil
		got := option.config.Filesystem.(Ext4)
		if got.Source == nil || got.Source.Image != "original" || got.Source.ImageID != "abc" || got.Source.SnapshotID != 7 {
			t.Fatalf("caller redirected source: %+v", got.Source)
		}
	}
}

func TestFormatterMode(t *testing.T) {
	source := &SnapshotSource{Pool: "pool", Image: "seed", Snapshot: "base"}
	stalled := make(chan<- struct{})
	for name, tc := range map[string]struct {
		config Config
		valid  bool
	}{
		"normal":                  {Config{Filesystem: Ext4{SizeMiB: 64, FormatImage: "fs"}}, true},
		"ext4 fault":              {Config{Filesystem: Ext4{SizeMiB: 64, FormatImage: "fs", FormatterMode: FormatterFailBefore}}, true},
		"xfs fault":               {Config{Filesystem: XFS{SizeMiB: 512, FormatImage: "fs", FormatterMode: FormatterFailAfter}}, true},
		"btrfs stall":             {Config{Filesystem: Btrfs{SizeMiB: 512, FormatImage: "fs", FormatterMode: FormatterStall}, FormatterStalled: stalled}, true},
		"unknown mode":            {Config{Filesystem: Ext4{SizeMiB: 64, FormatImage: "fs", FormatterMode: "fail"}}, false},
		"ext4 clone with a fault": {Config{Filesystem: Ext4{Source: source, FormatterMode: FormatterFailAfter}}, false},
		"xfs clone with a fault":  {Config{Filesystem: XFS{Source: source, FormatterMode: FormatterFailAfter}}, false},
		"signal without a stall":  {Config{Filesystem: Ext4{SizeMiB: 64, FormatImage: "fs", FormatterMode: FormatterFailAfter}, FormatterStalled: stalled}, false},
	} {
		if _, err := validateFilesystem(tc.config); (err == nil) != tc.valid {
			t.Errorf("%s: valid=%t, got %v", name, tc.valid, err)
		}
	}
}

// formatterExec answers the execs of a formatter with one exit code.
type formatterExec struct {
	testcontainers.Container
	code int
}

func (f formatterExec) Exec(context.Context, []string, ...tcexec.ProcessOption) (int, io.Reader, error) {
	return f.code, strings.NewReader(""), nil
}

func TestInjectedFaultNeverSucceeds(t *testing.T) {
	c := &Container{config: Config{Timeout: time.Minute}}
	for _, mode := range []FormatterMode{FormatterFailBefore, FormatterFailAfter, FormatterStall} {
		for _, code := range []int{0, 1, formatterInjected} {
			err := c.injectFault(t.Context(), formatterExec{code: code}, filesystemPlan{kind: "ext4", FormatterMode: mode}, "id")
			injected := err != nil && strings.Contains(err.Error(), "injected fault")
			if want := code == formatterInjected && mode != FormatterStall; err == nil || injected != want || want && !errors.Is(err, ceph.ErrNativeFailure) {
				t.Errorf("%s exited %d: %v", mode, code, err)
			}
		}
	}
}

func TestXFSPlan(t *testing.T) {
	src := SnapshotSource{Pool: "pool", Image: "seed", Snapshot: "base"}
	option := WithConfig(Config{Filesystem: &XFS{Source: &src}})
	src.Image = "changed"
	plan, err := filesystemOf(option.config.Filesystem)
	if err != nil || plan.kind != "xfs" || plan.Source.Image != "seed" || plan.validate() != nil {
		t.Fatalf("clone %+v: %v", plan, err)
	}
	fresh := XFS{SizeMiB: 512, FormatImage: "formatter"}
	plan, err = filesystemOf(fresh)
	if err != nil || plan.validate() != nil || plan.formatCommand("id", plan.SizeMiB) != `set -e
mkdir /tmp/krbd-id
cd /tmp/krbd-id
mkfs.xfs -q -K -m uuid=id -d file=1,name=volume,size=512m </dev/null
dd if=volume of=/dev/xvdb bs=1M conv=sparse,fsync` {
		t.Fatalf("formatter %+v: %v", plan, err)
	}
	for _, fs := range []Filesystem{(*XFS)(nil), XFS{}, XFS{Source: &src, Mode: 0755}, XFS{Source: &src, FormatImage: "formatter"}, XFS{Source: &src, SizeMiB: 512}} {
		if _, err := validateFilesystem(Config{Filesystem: fs}); err == nil {
			t.Fatalf("accepted %+v", fs)
		}
	}
}

func TestObserveLostMapping(t *testing.T) {
	for _, state := range []string{"absent", "replaced"} {
		h := &probeHelper{probe: supervised.Result{Stdout: []byte(`{"status":"ok","state":"` + state + `"}`)}}
		c := &Container{Container: h, RecordID: "record", confirmed: true}
		if _, err := c.Observe(t.Context()); !errors.Is(err, ErrMappingLost) || !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), state) {
			t.Fatalf("%s: %v", state, err)
		}
	}
	if _, err := (&Container{}).Observe(t.Context()); errors.Is(err, ErrMappingLost) || !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatal(err)
	}
}

// TestObserveUnreadableRecord returns the owner's refusal of a record that
// cannot be read, not a lost mapping: the mapping may still exist.
func TestObserveUnreadableRecord(t *testing.T) {
	h := &probeHelper{probe: supervised.Result{Stdout: []byte(`{"status":"refused","kind":"environment","message":"the owner record cannot be read"}`)}}
	c := &Container{Container: h, RecordID: "record", confirmed: true}
	if _, err := c.Observe(t.Context()); err == nil || errors.Is(err, ErrMappingLost) || !errors.Is(err, ceph.ErrEnvironmentUnavailable) {
		t.Fatalf("an unreadable record: %v", err)
	}
}

// format looks for the held device in PID 1, so the formatter's shell must
// be PID 1 also on a daemon that enables init by default.
func TestFormatterRunsWithoutInit(t *testing.T) {
	for _, device := range []string{"", "/dev/rbd0"} {
		request := testcontainers.GenericContainerRequest{}
		for _, option := range formatterOptions(device) {
			if err := option.Customize(&request); err != nil {
				t.Fatal(err)
			}
		}
		var host container.HostConfig
		request.HostConfigModifier(&host)
		if host.Init == nil || *host.Init {
			t.Errorf("device %q: Init %v, want an explicit false", device, host.Init)
		}
	}
}

// stoppedFormatter is a formatter whose Terminate only records the stop
// timeout of its options.
type stoppedFormatter struct {
	testcontainers.Container
	timeout *time.Duration
}

func (f *stoppedFormatter) Terminate(ctx context.Context, opts ...testcontainers.TerminateOption) error {
	f.timeout = testcontainers.NewTerminateOptions(ctx, opts...).StopTimeout()
	return nil
}

func TestDropFormattersHasNoGracePeriod(t *testing.T) {
	formatter := &stoppedFormatter{}
	c := &Container{formatters: []testcontainers.Container{formatter}}
	if err := c.dropFormatters(t.Context()); err != nil || len(c.formatters) != 0 || formatter.timeout == nil || *formatter.timeout != 0 {
		t.Fatalf("stop timeout %v, kept %d, err %v", formatter.timeout, len(c.formatters), err)
	}
}

func TestFormatterStartError(t *testing.T) {
	for _, cause := range []error{context.Canceled, context.DeadlineExceeded, errors.New("registry unavailable"), errors.New("cannot connect to Docker")} {
		if err := formatterStartError(t.Context(), cause); errors.Is(err, ceph.ErrImageCapability) || !errors.Is(err, cause) {
			t.Fatal(err)
		}
	}
	missing := errors.New(`OCI runtime create failed: exec: "sleep": executable file not found in $PATH`)
	if err := formatterStartError(t.Context(), missing); !errors.Is(err, ceph.ErrImageCapability) || !errors.Is(err, missing) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := formatterStartError(ctx, missing); !errors.Is(err, context.Canceled) || errors.Is(err, ceph.ErrImageCapability) {
		t.Fatal(err)
	}
}

func TestBtrfsPlan(t *testing.T) {
	src := SnapshotSource{Pool: "pool", Image: "seed", Snapshot: "base"}
	option := WithConfig(Config{Filesystem: &Btrfs{Source: &src}})
	src.Image = "changed"
	plan, err := filesystemOf(option.config.Filesystem)
	if err != nil || plan.kind != "btrfs" || plan.Source.Image != "seed" || plan.validate() != nil {
		t.Fatalf("clone %+v: %v", plan, err)
	}
	fresh := Btrfs{SizeMiB: 512, FormatImage: "formatter"}
	plan, err = filesystemOf(fresh)
	if err != nil || plan.validate() != nil || plan.formatCommand("id", plan.SizeMiB) != "mkfs.btrfs -q -K -U id /dev/xvdb </dev/null 2>&1" {
		t.Fatalf("formatter %+v: %v", plan, err)
	}
	for _, fs := range []Filesystem{(*Btrfs)(nil), Btrfs{}, Btrfs{Source: &src, Mode: 0755}, Btrfs{Source: &src, FormatImage: "formatter"}, Btrfs{Source: &src, SizeMiB: 512}} {
		if _, err := validateFilesystem(Config{Filesystem: fs}); err == nil {
			t.Fatalf("accepted %+v", fs)
		}
	}
}

func TestCanceledFixtureQueueKeepsTerminationRetryable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := &probeHelper{}
		c := &Container{Container: h, released: true}
		c.mu.Lock()
		var ctx context.Context
		for _, call := range []func() error{
			func() error { _, err := c.Observe(ctx); return err },
			func() error { return c.Remount(ctx) }, func() error { _, _, err := c.ObserveMount(ctx); return err }, func() error { _, _, err := c.recordedMapping(ctx); return err },
			func() error { return c.Terminate(ctx) },
		} {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(t.Context(), time.Second)
			err := call()
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("queued call: %v", err)
			}
		}
		c.mu.Unlock()
		if c.helperOff {
			t.Fatal("canceled termination consumed the helper")
		}
		if err := c.Terminate(t.Context()); err != nil || !slices.Equal(h.calls, []string{"terminate"}) {
			t.Fatalf("retry: %v", err)
		}
	})
}

func TestRecordedMappingDuringRemount(t *testing.T) {
	c := &Container{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 1000 {
			id := strconv.Itoa(i)
			c.mu.Lock()
			c.Device.Device = id
			c.Mount.MountID = id
			c.mu.Unlock()
		}
	}()
	for range 1000 {
		d, m, err := c.recordedMapping(t.Context())
		if err != nil || d.Device != m.MountID {
			t.Fatalf("inconsistent snapshot: %q %q %v", d.Device, m.MountID, err)
		}
	}
	<-done
}
