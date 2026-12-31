package rgw

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The script runs against a stand-in for /proc and prints the ceph arguments
// instead of running the CLI. This checks the selection, not a native gateway.
func TestCounterSocketScriptSelectsTheGatewaysOwnSocket(t *testing.T) {
	type process struct {
		pid    int
		name   string
		inodes []int
	}
	gateway := process{1, "radosgw", []int{40, 42}}
	for _, tc := range []struct {
		name      string
		processes []process
		files     []string
		// listeners maps the inode of a listening socket to its file.
		listeners map[int]string
		want      string
	}{
		{"own socket", []process{gateway}, []string{"own"}, map[int]string{42: "own"}, "own"},
		{"beside a stale socket and another gateway", []process{gateway}, []string{"other", "own", "stale"}, map[int]string{41: "other", 42: "own"}, "own"},
		{"below an init process", []process{{1, "docker-init", nil}, {7, "radosgw", []int{42}}}, []string{"other", "own"}, map[int]string{41: "other", 42: "own"}, "own"},
		{"beside other processes", []process{{9, "ceph-mon", []int{41}}, gateway, {12, "radosgw-admin", nil}}, []string{"other", "own"}, map[int]string{41: "other", 42: "own"}, "own"},
		{"only another gateway's socket", []process{gateway}, []string{"other"}, map[int]string{41: "other"}, ""},
		{"only another gateway's socket below an init process", []process{{1, "docker-init", nil}, {7, "radosgw", []int{42}}}, []string{"other"}, map[int]string{41: "other"}, ""},
		{"only a stale socket", []process{gateway}, []string{"stale"}, nil, ""},
		{"no gateway process", []process{{1, "sh", []int{42}}}, []string{"own"}, map[int]string{42: "own"}, ""},
		{"two gateway processes", []process{gateway, {8, "radosgw", []int{41}}}, []string{"other", "own"}, map[int]string{41: "other", 42: "own"}, ""},
		{"two sockets of the gateway", []process{gateway}, []string{"own", "second"}, map[int]string{40: "second", 42: "own"}, ""},
		{"removed file", []process{gateway}, []string{"other"}, map[int]string{41: "other", 42: "own"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A socket path has a short limit that t.TempDir can exceed.
			run, err := os.MkdirTemp("/tmp", "tc-asok")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(run) })
			write := func(path, content string, mode os.FileMode) {
				t.Helper()
				if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(content), mode); err != nil {
					t.Fatal(err)
				}
			}
			file := func(name string) string { return filepath.Join(run, name+".asok") }
			for _, name := range tc.files {
				listener, err := net.Listen("unix", file(name))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = listener.Close() })
			}
			write(file("plain"), "", 0o600)

			root := t.TempDir()
			proc, bin := filepath.Join(root, "proc"), filepath.Join(root, "bin")
			for _, p := range tc.processes {
				dir := filepath.Join(proc, fmt.Sprint(p.pid))
				write(filepath.Join(dir, "comm"), p.name+"\n", 0o600)
				if err := os.Mkdir(filepath.Join(dir, "fd"), 0o700); err != nil {
					t.Fatal(err)
				}
				for i, inode := range p.inodes {
					if err := os.Symlink(fmt.Sprintf("socket:[%d]", inode), filepath.Join(dir, "fd", fmt.Sprint(i))); err != nil {
						t.Fatal(err)
					}
				}
			}
			table := "Num       RefCount Protocol Flags    Type St Inode Path\n"
			for inode, name := range tc.listeners {
				table += fmt.Sprintf("0000: 00000002 00000000 00010000 0001 01 %d %s\n", inode, file(name))
			}
			write(filepath.Join(proc, "net", "unix"), table, 0o600)
			write(filepath.Join(bin, "ceph"), "#!/bin/sh\necho \"$@\"\n", 0o700)

			cmd := exec.Command("sh", "-c", strings.ReplaceAll(counterSocketScript, "/proc", proc), "rgw-counters", "counter", "dump")
			cmd.Env = []string{"PATH=" + bin + ":" + os.Getenv("PATH")}
			out, err := cmd.Output()
			for _, name := range append(tc.files, "plain") {
				if _, err := os.Lstat(file(name)); err != nil {
					t.Fatalf("a file of the run directory was removed: %v", err)
				}
			}
			if tc.want == "" {
				if err == nil || len(out) != 0 {
					t.Fatalf("read a socket that is not the gateway's: %q %v", out, err)
				}
				return
			}
			if want := "--admin-daemon " + file(tc.want) + " counter dump\n"; err != nil || string(out) != want {
				t.Fatalf("ran %q, want %q: %v", out, want, err)
			}
		})
	}
}
