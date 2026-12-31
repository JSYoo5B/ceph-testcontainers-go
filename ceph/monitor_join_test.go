package ceph

import (
	"context"
	"errors"
	"io"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestMonitorJoinReadiness(t *testing.T) {
	for _, tc := range []struct {
		network string
		ports   []int
	}{
		{"bridge", nil},
		{"host", []int{41000, 41001}},
		{"v2 only", []int{41000}},
	} {
		t.Run(tc.network, func(t *testing.T) {
			c := monitorLifecycleFixture(&monitorLifecycleControl{})
			c.settings.hostNetwork = tc.ports != nil
			c.settings.publicAddress = "127.0.0.1"
			if len(tc.ports) == 1 {
				c.settings.messengerMode = MessengerV2Only
			}
			if tc.ports == nil {
				c.nets.public = &testcontainers.DockerNetwork{Name: "tc-public"}
			}
			var req testcontainers.GenericContainerRequest
			for _, opt := range c.monitorJoinOptions(monitorJoin{name: "b"}, tc.ports) {
				if err := opt.Customize(&req); err != nil {
					t.Fatal(err)
				}
			}
			var cmd []string
			target := &diagnosticsTestContainer{exec: func(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
				cmd = args
				return 0, strings.NewReader(""), nil
			}}
			if err := req.WaitingFor.WaitUntilReady(t.Context(), target); err != nil {
				t.Fatal(err)
			}
			if tc.ports == nil {
				if !slices.Equal(cmd, monitorSocketReady("b")) {
					t.Fatalf("bridge check %q", cmd)
				}
				return
			}
			if len(cmd) < 4 || !slices.Equal(cmd[:3], []string{"python3", "-I", "-c"}) {
				t.Fatalf("host ready check %q does not inspect listeners", cmd)
			}
			// Redirect only /proc. The extra listening socket belongs to
			// another process and must never satisfy a lost port reservation.
			for n := 0; n <= 3; n++ {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				script := monitorProcFixture + strings.ReplaceAll(cmd[3], `"/proc`, `"proc`)
				run := exec.CommandContext(ctx, cmd[0], append([]string{"-I", "-c", script}, cmd[4:]...)...)
				run.Dir = t.TempDir()
				run.Env = append(run.Environ(), "LISTENERS="+strconv.Itoa(n))
				out, err := run.CombinedOutput()
				cancel()
				var exit *exec.ExitError
				if (err == nil) != (n >= len(tc.ports)) || (err != nil && (!errors.As(err, &exit) || exit.ExitCode() != 1 || len(out) != 0)) {
					t.Fatalf("%d listeners for %d ports: %v %s", n, len(tc.ports), err, out)
				}
			}
		})
	}
}

const monitorProcFixture = `import os
os.makedirs("proc/1/fd")
os.makedirs("proc/net")
with open("proc/1/comm", "w") as f:
    f.write("ceph-mon")
for inode in range(1, 4):
    os.symlink("socket:[%d]" % inode, "proc/1/fd/%d" % inode)
with open("proc/net/tcp", "w") as f:
    f.write("header\n")
    for inode in range(4):
        state = "0A" if inode <= int(os.environ["LISTENERS"]) else "01"
        f.write("0: 0100007F:%04X 00000000:0000 %s 0 0 0 0 0 %d\n" % (5000+inode, state, inode))
`
