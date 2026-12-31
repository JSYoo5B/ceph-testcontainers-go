package rgw

import (
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The script runs with stand-ins for the two /proc reads and the ceph CLI.
// They check the selection, not a native gateway.
func TestCounterSocketScriptSelectsTheGatewaysOwnSocket(t *testing.T) {
	const listening = "0000: 00000002 00000000 00010000 0001 01 "
	for _, tc := range []struct {
		name string
		// sockets lists the socket files; "own" is the one PID 1 listens on.
		sockets []string
		table   string
		want    string
	}{
		{"own socket", []string{"own"}, "own", "own"},
		{"beside a stale one and another daemon", []string{"ceph-mon.a", "own", "stale"}, "own mon", "own"},
		{"another daemon alone is not preferred", []string{"ceph-mon.a", "own"}, "mon own", "own"},
		{"init process, one socket", []string{"own"}, "", "own"},
		{"init process, two sockets", []string{"own", "stale"}, "", ""},
		{"no socket", nil, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A socket path has a short limit that t.TempDir can exceed.
			dir, err := os.MkdirTemp("/tmp", "tc-asok")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			for _, name := range tc.sockets {
				listener, err := net.Listen("unix", filepath.Join(dir, name+".asok"))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = listener.Close() })
			}
			if err := os.WriteFile(filepath.Join(dir, "plain.asok"), nil, 0o600); err != nil {
				t.Fatal(err)
			}
			var table strings.Builder
			for _, row := range strings.Fields(tc.table) {
				if row == "own" {
					table.WriteString(listening + "42 " + filepath.Join(dir, "own.asok") + "\n")
				} else {
					table.WriteString(listening + "77 " + filepath.Join(dir, "ceph-mon.a.asok") + "\n")
				}
			}
			bin := t.TempDir()
			for name, script := range map[string]string{
				"ls":   "echo 'lrwx------ 1 root root 64 Jan 1 00:00 7 -> socket:[42]'",
				"cat":  "printf '%s' '" + table.String() + "'",
				"ceph": `echo "$@"`,
			} {
				if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+script+"\n"), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			cmd := exec.Command("sh", "-c", strings.ReplaceAll(counterSocketScript, "/var/run/ceph", dir), "rgw-counters", "counter", "dump")
			cmd.Env = []string{"PATH=" + bin + ":" + os.Getenv("PATH")}
			out, err := cmd.Output()
			if tc.want == "" {
				if err == nil {
					t.Fatalf("chose a socket: %s", out)
				}
				return
			}
			if want := "--admin-daemon " + filepath.Join(dir, tc.want+".asok") + " counter dump\n"; err != nil || string(out) != want {
				t.Fatalf("ran %q, want %q: %v", out, want, err)
			}
			for _, name := range append(tc.sockets, "plain") {
				if _, err := os.Lstat(filepath.Join(dir, name+".asok")); err != nil {
					t.Fatalf("a socket file was removed: %v", err)
				}
			}
		})
	}
}
