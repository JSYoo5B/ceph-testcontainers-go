package ceph

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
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
				f.helper.files[retainedStoreDir+"/whoami"] = "4\n"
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
		restored, err := os.Open(filepath.Join(store, "block"))
		if err != nil {
			t.Fatal(err)
		}
		payload := make([]byte, len("checkpoint payload"))
		_, err = restored.ReadAt(payload, 32<<20)
		if err != nil {
			t.Fatal(err)
		}
		_ = restored.Close()
		if string(payload) != "checkpoint payload" {
			t.Fatal("checkpoint data was not restored")
		}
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
		run(t, "close", store, saved, 65<<20, true)
		if _, err := os.Stat(saved); !os.IsNotExist(err) {
			t.Fatal("checkpoint remains", err)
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
