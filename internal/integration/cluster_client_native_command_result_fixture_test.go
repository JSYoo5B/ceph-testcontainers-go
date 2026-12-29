package integration_test

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
)

// A call meant to succeed fails at its own stage on a nonzero exit, also
// when its output looks right, and on an error; the message holds the
// stage, the status and a bounded part of standard error, never standard
// output.
func TestNativeSucceededRequiresExitZero(t *testing.T) {
	version := []byte("ceph version 20.2.4 (abc) tentacle (stable)\n")
	if err := nativeSucceeded("version", ceph.NativeCommandResult{Stdout: version}, nil); err != nil {
		t.Fatalf("an exit 0 call failed: %v", err)
	}
	stderr := append([]byte("partial failure\n"), make([]byte, 4096)...)
	err := nativeSucceeded("version", ceph.NativeCommandResult{Stdout: version, Stderr: stderr, ExitCode: 3}, nil)
	if err == nil || !strings.HasPrefix(err.Error(), "version: exit 3") || !strings.Contains(err.Error(), "partial failure") ||
		strings.Contains(err.Error(), "tentacle") || len(err.Error()) > 8192 {
		t.Fatalf("a nonzero exit with the expected output returned %v", err)
	}
	err = nativeSucceeded("write object", ceph.NativeCommandResult{TimedOut: true}, ceph.ErrNativeCommandIncomplete)
	if !errors.Is(err, ceph.ErrNativeCommandIncomplete) || !strings.HasPrefix(err.Error(), "write object: ") {
		t.Fatalf("a failed call returned %v", err)
	}
}

func TestNativeLaunchStopped(t *testing.T) {
	supervisor := nativeProcess{Argv: []string{"python3", "-c", supervised.Script, "4096", "4096", "60", "python3", "-c", nativeTreeScript, "token"}}
	child := nativeProcess{Argv: supervisor.Argv[6:]}
	late := nativeScan{Processes: []nativeProcess{supervisor}}
	empty := nativeScan{}
	started := nativeScan{TreeStarted: true}
	for _, tc := range []struct {
		name               string
		immediate, delayed nativeScan
		stopped            bool
	}{
		{"never started", empty, empty, true},
		{"already reaped", started, started, true},
		{"transient supervisor", late, empty, true},
		{"persistent supervisor", late, late, false},
		{"child gone by follow-up", nativeScan{Processes: []nativeProcess{child}}, empty, false},
		{"child beside supervisor", nativeScan{Processes: []nativeProcess{supervisor, child}}, empty, false},
		{"late child", empty, nativeScan{Processes: []nativeProcess{child}}, false},
		{"late start and exit", late, started, false},
	} {
		if got := nativeLaunchStopped(tc.immediate, tc.delayed); got != tc.stopped {
			t.Errorf("%s: stopped = %t, want %t", tc.name, got, tc.stopped)
		}
	}
}

func TestNativeDecoderProbe(t *testing.T) {
	for _, tc := range []struct {
		name  string
		files []string
		want  string
	}{
		{"PATH first", []string{"ceph-dencoder", "ceph-dencoder.gz", "osdmaptool"}, "ceph-dencoder"},
		{"archive first", []string{"ceph-dencoder.gz", "osdmaptool"}, "ceph-dencoder.gz"},
		{"optional decoder absent", []string{"osdmaptool"}, "osdmaptool"},
		{"no decoder", nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			// A broken installation must be selected and fail, never look absent.
			for _, file := range tc.files {
				if err := os.WriteFile(filepath.Join(dir, file), []byte("broken"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			archive := filepath.Join(dir, "ceph-dencoder.gz")
			cmd := exec.CommandContext(t.Context(), "python3", "-c", nativeDecoderProbe, archive)
			cmd.Env = append(os.Environ(), "PATH="+dir)
			out, err := cmd.CombinedOutput()
			if tc.want == "" {
				if err == nil || !strings.Contains(string(out), "cannot decode OSDMap") {
					t.Fatalf("missing decoders: %q, %v", out, err)
				}
				return
			}
			if err != nil || strings.TrimSpace(string(out)) != tc.want {
				t.Fatalf("decoder probe: %q, %v, want %s", out, err, tc.want)
			}
			if tc.want == "ceph-dencoder.gz" {
				cmd := exec.CommandContext(t.Context(), "python3", "-c", nativeCompressedDencoder, archive, "version")
				if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "Not a gzipped file") {
					t.Fatalf("corrupt decoder archive: %q, %v", out, err)
				}
			}
		})
	}
}

func TestNativeDecoderVersionMatches(t *testing.T) {
	for _, tc := range []struct {
		decoder, output string
		want            bool
	}{
		{"ceph-dencoder", "19.2.1\n", true},
		{"ceph-dencoder.gz", "19.2.10\n", false},
		{"osdmaptool", "ceph version 19.2.1 (abc) squid (stable)\n", true},
		{"osdmaptool", "ceph version 19.2.10 (abc) squid (stable)\n", false},
		{"osdmaptool", "19.2.1\n", false},
	} {
		if got := nativeDecoderVersionMatches(tc.decoder, []byte(tc.output), "19.2.1"); got != tc.want {
			t.Errorf("%s version %q matched = %t, want %t", tc.decoder, tc.output, got, tc.want)
		}
	}
}

func TestNativeOSDMapEpoch(t *testing.T) {
	const current = `{"epoch":9,"fsid":"cluster","pools":[{"pool_name":".mgr"},{"pool_name":"tc-native"}]}`
	if epoch, err := nativeOSDMapEpoch([]byte(current), "cluster", "tc-native"); err != nil || epoch != 9 {
		t.Fatalf("current map: epoch %d, %v", epoch, err)
	}
	for _, invalid := range []string{
		current[:len(current)-1],
		strings.Replace(current, "9", "0", 1),
		strings.Replace(current, "cluster", "other", 1),
		strings.Replace(current, "tc-native", "old", 1),
	} {
		if _, err := nativeOSDMapEpoch([]byte(invalid), "cluster", "tc-native"); err == nil {
			t.Errorf("accepted OSDMap %s", invalid)
		}
	}
}
