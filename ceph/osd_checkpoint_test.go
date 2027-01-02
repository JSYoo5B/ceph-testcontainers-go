package ceph

import (
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestOSDCheckpointLifetimeGuards(t *testing.T) {
	d := &DetachedOSD{}
	p := &OSDCheckpoint{detached: d}
	d.checkpoint = p
	if d.checkCheckpointReopen() == nil || d.checkCheckpointTool() == nil {
		t.Fatal("incomplete checkpoint admitted reopen/tool")
	}
	p.ready = true
	if d.checkCheckpointReopen() == nil || d.checkCheckpointTool() != nil {
		t.Fatal("ready checkpoint must permit mutation but prevent reopen")
	}
	p.restoring = true
	if d.checkCheckpointTool() == nil {
		t.Fatal("interrupted restore admitted a tool")
	}
	p.restoring = false
	p.closing = true
	if d.checkCheckpointTool() == nil {
		t.Fatal("partial checkpoint disposal admitted a tool")
	}
	p.closing = false
	p.marker = "unconfirmed"
	if d.checkCheckpointTool() == nil {
		t.Fatal("unconfirmed copy admitted a tool")
	}
	d.checkpoint = nil
	if d.checkCheckpointReopen() != nil || d.checkCheckpointTool() != nil {
		t.Fatal("closed checkpoint still blocks the detached generation")
	}
	if _, err := (*DetachedOSD)(nil).Checkpoint(context.Background(), 1); err == nil {
		t.Fatal("nil detached handle admitted")
	}
	d.cluster = &Container{closed: true}
	p.closed = true
	if err := p.Close(t.Context()); err != nil {
		t.Fatal("completed checkpoint cleanup stopped being idempotent after cluster termination", err)
	}
}

func TestOSDCheckpointRefusesWrongGenerationBeforeMutation(t *testing.T) {
	for _, scenario := range []string{"stale", "tool", "identity", "missing registration", "replacement registration", "live registration", "foreign key", "interrupted foreign key"} {
		t.Run(scenario, func(t *testing.T) {
			f := newRetainedFixture(t)
			d, err := osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			p := &OSDCheckpoint{detached: d, ready: true, maxBytes: 1 << 30, path: "unused"}
			d.checkpoint = p
			switch scenario {
			case "stale":
				d.reopened = true
			case "tool":
				d.offlineTool = &OSDOfflineTool{}
			case "identity":
				f.helper.write("whoami", "4\n")
				f.helper.write("block", "a block that a restore may replace")
			case "missing registration":
				delete(f.control.native, 3)
			case "replacement registration":
				state := f.control.native[3]
				state.UUID = retainedClusterFSID
				f.control.native[3] = state
			case "live registration":
				state := f.control.native[3]
				state.Up = true
				f.control.native[3] = state
			case "foreign key":
				f.control.key = "foreign"
			case "interrupted foreign key":
				f.control.key = "foreign"
				p.restoring = true
			}
			f.helper.commands = nil
			if err := p.Restore(t.Context()); err == nil {
				t.Fatal("unsafe checkpoint restore admitted")
			} else if scenario == "identity" && !strings.HasSuffix(err.Error(), "changed since detach: whoami") {
				t.Fatalf("the refusal does not name only the changed identity file: %v", err)
			}
			if got := f.helperWrites(); len(got) != 0 {
				t.Fatalf("refusal mutated files: %v", got)
			}
		})
	}
}

// This runs the production filesystem protocol against real files. Linux is
// required because the image contract uses GNU cp's sparse-copy options.
func TestOSDCheckpointScript(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("checkpoint helper uses Linux GNU cp")
	}
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Fatal(err)
	}
	run := func(t *testing.T, op, store, saved string, budget int64, wantOK bool) {
		t.Helper()
		out, err := exec.Command(python, "-c", osdCheckpointScript, op, store, saved, strconv.FormatInt(budget, 10)).CombinedOutput()
		if (err == nil) != wantOK {
			t.Fatalf("%s: error=%v output=%s", op, err, out)
		}
	}
	t.Run("sparse round trip preserves sibling", func(t *testing.T) {
		root := t.TempDir()
		store := filepath.Join(root, "ceph-3")
		saved := filepath.Join(root, ".checkpoint-owned")
		if err := os.Mkdir(store, 0700); err != nil {
			t.Fatal(err)
		}
		block, err := os.Create(filepath.Join(store, "block"))
		if err != nil {
			t.Fatal(err)
		}
		if err := block.Truncate(64 << 20); err != nil {
			t.Fatal(err)
		}
		if _, err := block.WriteAt([]byte("checkpoint payload"), 32<<20); err != nil {
			t.Fatal(err)
		}
		if err := block.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "sibling"), []byte("untouched"), 0600); err != nil {
			t.Fatal(err)
		}
		run(t, "create", store, saved, 65<<20, true)
		check, err := exec.Command(python, "-c", "import os,sys; s=os.stat(sys.argv[1]); assert s.st_size==64*1024*1024; assert s.st_blocks*512<1024*1024", filepath.Join(saved, "block")).CombinedOutput()
		if err != nil {
			t.Fatalf("sparse copy: %v %s", err, check)
		}
		if err := os.WriteFile(filepath.Join(store, "block"), []byte("corrupt"), 0600); err != nil {
			t.Fatal(err)
		}
		run(t, "restore", store, saved, 65<<20, true)
		requireCheckpointBlock(t, store)
		run(t, "restore", store, saved, 65<<20, true)
		// Model a lost reply after moving the original directory but before
		// installing the staged copy. Retry must recover from the saved copy.
		if err := os.Rename(store, saved+".old"); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(saved+".stage", 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(saved+".stage", "partial"), []byte("incomplete"), 0600); err != nil {
			t.Fatal(err)
		}
		run(t, "restore", store, saved, 65<<20, true)
		requireCheckpointBlock(t, store)
		run(t, "close", store, saved, 65<<20, true)
		for _, path := range []string{saved, saved + ".stage", saved + ".old"} {
			if _, err := os.Stat(path); !os.IsNotExist(err) {
				t.Fatalf("%s remains after close: %v", filepath.Base(path), err)
			}
		}
		if got, err := os.ReadFile(filepath.Join(root, "sibling")); err != nil || string(got) != "untouched" {
			t.Fatal("sibling modified", err)
		}
	})
	t.Run("budget refusal precedes copy", func(t *testing.T) {
		root := t.TempDir()
		store := filepath.Join(root, "ceph-3")
		saved := filepath.Join(root, ".checkpoint-owned")
		if err := os.Mkdir(store, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(store, "data"), make([]byte, 8192), 0600); err != nil {
			t.Fatal(err)
		}
		run(t, "create", store, saved, 8192, false)
		if _, err := os.Stat(saved); !os.IsNotExist(err) {
			t.Fatal("over-budget copy created a destination", err)
		}
	})
	t.Run("symlink refusal preserves foreign target", func(t *testing.T) {
		root := t.TempDir()
		store := filepath.Join(root, "ceph-3")
		saved := filepath.Join(root, ".checkpoint-owned")
		foreign := filepath.Join(root, "foreign")
		if err := os.Mkdir(store, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(foreign, []byte("untouched"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(foreign, filepath.Join(store, "block")); err != nil {
			t.Fatal(err)
		}
		run(t, "create", store, saved, 1<<20, false)
		if got, err := os.ReadFile(foreign); err != nil || string(got) != "untouched" {
			t.Fatal("foreign target modified", err)
		}
	})
}

// requireCheckpointBlock fails unless the block file of store has the size and
// the payload that the sparse round trip saved.
func requireCheckpointBlock(t *testing.T, store string) {
	t.Helper()
	block, err := os.Open(filepath.Join(store, "block"))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = block.Close() }()
	info, err := block.Stat()
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() != 64<<20 {
		t.Fatalf("restored block has %d bytes, want %d", info.Size(), 64<<20)
	}
	payload := make([]byte, len("checkpoint payload"))
	if _, err := block.ReadAt(payload, 32<<20); err != nil {
		t.Fatal(err)
	}
	if string(payload) != "checkpoint payload" {
		t.Fatalf("restored payload is %q", payload)
	}
}

// checkpointHelper is the volume helper of a retained store whose restore
// command ends as restore says.
type checkpointHelper struct {
	*retainedHelper
	restore func() (int, error)
}

func (h *checkpointHelper) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if len(args) > 3 && args[2] == supervised.CancelScript {
		return 0, strings.NewReader(""), nil
	}
	if len(args) > 9 && args[2] == supervised.Script && args[8] == osdCheckpointScript {
		code := 0
		if args[9] == "restore" {
			var err error
			if code, err = h.restore(); err != nil {
				return 0, nil, err
			}
		}
		return envelope(true, "", "", code)
	}
	return h.retainedHelper.Exec(ctx, args, opts...)
}

func TestOSDCheckpointRestoreThatChangedNothingReleasesTheOSD(t *testing.T) {
	setup := func(t *testing.T) (*DetachedOSD, *OSDCheckpoint, *checkpointHelper) {
		f := newRetainedFixture(t)
		helper := &checkpointHelper{retainedHelper: f.helper}
		f.cluster.fleet.stores.volume.helper = helper
		d, err := osdHandle(t, t.Context(), f.cluster, 3).Detach(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		p, err := d.Checkpoint(t.Context(), 1<<30)
		if err != nil {
			t.Fatal(err)
		}
		return d, p, helper
	}
	lost := errors.New("the exec stream broke")
	for _, tc := range []struct {
		name string
		code int
		err  error
	}{{"failed after the first rename", 1, nil}, {"end unconfirmed", 0, lost}} {
		t.Run(tc.name, func(t *testing.T) {
			d, p, helper := setup(t)
			helper.restore = func() (int, error) { return tc.code, tc.err }
			if err := p.Restore(t.Context()); err == nil {
				t.Fatal("the failed restore reported success")
			}
			// A retry that changes nothing says nothing about the first attempt.
			helper.restore = func() (int, error) { return checkpointStoreUnchanged, nil }
			for _, step := range []func() error{
				func() error { return p.Close(t.Context()) },
				d.checkCheckpointTool,
				func() error { return p.Restore(t.Context()) },
				func() error { return p.Close(t.Context()) },
				func() error { _, err := d.Reopen(t.Context()); return err },
			} {
				if err := step(); err == nil {
					t.Fatal("a store that may be incomplete was released")
				}
			}
		})
	}
	t.Run("copy failed", func(t *testing.T) {
		d, p, helper := setup(t)
		helper.restore = func() (int, error) { return checkpointStoreUnchanged, nil }
		if err := p.Restore(t.Context()); !errors.Is(err, ErrNativeFailure) {
			t.Fatalf("restore = %v", err)
		}
		if err := d.checkCheckpointTool(); err != nil {
			t.Fatalf("offline tools stay refused: %v", err)
		}
		if err := p.Close(t.Context()); err != nil {
			t.Fatalf("close: %v", err)
		}
		if _, err := d.Reopen(t.Context()); err != nil {
			t.Fatalf("reopen: %v", err)
		}
	})
}

func TestOSDCheckpointScriptReportsAnUnchangedStore(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("needs python3")
	}
	for _, tc := range []struct {
		name, cp, rename string
		old              bool
		code             int
	}{
		{"copy fails", "mkdir \"$target\"; echo part > \"$target/part\"; exit 1", "", false, checkpointStoreUnchanged},
		{"old copy cannot be removed", "mkdir \"$target\"", "", true, checkpointStoreUnchanged},
		{"first rename fails", "mkdir \"$target\"", "raise full", false, checkpointStoreUnchanged},
		{"first rename fails after it moved the store", "mkdir \"$target\"", "real(a,b); raise full", false, 1},
		{"second rename fails", "mkdir \"$target\"", "if b.endswith('.old'): return real(a,b)\n raise full", false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			store, saved, bin := filepath.Join(root, "ceph-3"), filepath.Join(root, ".checkpoint-owned"), filepath.Join(root, "bin")
			for _, dir := range []string{store, saved, bin} {
				if err := os.Mkdir(dir, 0o700); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(filepath.Join(store, "data"), []byte("live"), 0o600); err != nil {
				t.Fatal(err)
			}
			if tc.old {
				if err := os.WriteFile(saved+".old", nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(filepath.Join(bin, "cp"), []byte("#!/bin/sh\nfor target; do :; done\n"+tc.cp+"\n"), 0o700); err != nil {
				t.Fatal(err)
			}
			script := osdCheckpointScript
			if tc.rename != "" {
				script = "import errno,os\nreal=os.rename; full=OSError(errno.ENOSPC,'injected')\ndef rename(a,b):\n " + tc.rename + "\nos.rename=rename\n" + script
			}
			cmd := exec.Command(python, "-c", script, "restore", store, saved, "1048576")
			cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			out, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.ExitCode() != tc.code {
				t.Fatalf("restore ended with %v, want exit %d: %s", err, tc.code, out)
			}
			if data, err := os.ReadFile(filepath.Join(store, "data")); tc.code == checkpointStoreUnchanged && (err != nil || string(data) != "live") {
				t.Fatalf("the live store changed: %q %v", data, err)
			}
			if _, err := os.Stat(saved + ".stage"); tc.code == checkpointStoreUnchanged && !os.IsNotExist(err) {
				t.Fatalf("the stage directory remains: %v", err)
			}
		})
	}
}
