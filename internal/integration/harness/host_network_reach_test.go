package harness

import (
	"testing"

	"github.com/moby/moby/api/types/system"
)

func TestHostNetworkReachIsRequiredOnALocalLinuxEngine(t *testing.T) {
	linux := system.Info{Name: "runner", OperatingSystem: "Ubuntu 24.04.3 LTS", SecurityOptions: []string{"name=apparmor", "name=seccomp,profile=builtin"}}
	desktop := system.Info{OperatingSystem: "Docker Desktop"}
	elsewhere := system.Info{Name: "build-host", OperatingSystem: linux.OperatingSystem}
	rootless := system.Info{OperatingSystem: linux.OperatingSystem, SecurityOptions: []string{"name=rootless"}}
	const socket = "unix:///var/run/docker.sock"
	for _, tc := range []struct {
		name, goos, host, override string
		engine                     system.Info
		required                   bool
	}{
		{name: "local Linux engine", goos: "linux", host: socket, engine: linux, required: true},
		{name: "CI runner", goos: "linux", host: socket, override: "127.0.0.1", engine: linux, required: true},
		{name: "Docker Desktop on macOS", goos: "darwin", host: "unix:///home/user/.docker/run/docker.sock", engine: desktop},
		{name: "Docker Desktop on Linux", goos: "linux", host: socket, engine: desktop},
		{name: "other VM on macOS", goos: "darwin", host: socket, engine: linux},
		{name: "local TCP engine", goos: "linux", host: "tcp://127.0.0.1:2376", override: "127.0.0.1", engine: linux, required: true},
		{name: "local TCP engine over IPv6", goos: "linux", host: "tcp://[::1]:2376", engine: linux, required: true},
		{name: "local TCP engine by name", goos: "linux", host: "tcp://localhost:2375", engine: linux, required: true},
		{name: "tunnel to another engine", goos: "linux", host: "tcp://127.0.0.1:2376", engine: elsewhere},
		{name: "remote engine", goos: "linux", host: "tcp://192.0.2.10:2376", engine: linux},
		{name: "SSH engine", goos: "linux", host: "ssh://engine", engine: linux},
		{name: "forwarded socket", goos: "linux", host: socket, override: "192.0.2.10", engine: linux},
		{name: "rootless engine", goos: "linux", host: socket, engine: rootless},
	} {
		if hidden := hostNetworkHidden(tc.goos, "runner", tc.engine, tc.host, tc.override); (hidden == "") != tc.required {
			t.Errorf("%s: hidden reason %q, required %t", tc.name, hidden, tc.required)
		}
	}
}
