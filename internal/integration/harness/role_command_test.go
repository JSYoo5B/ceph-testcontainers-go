package harness

import (
	"testing"

	"github.com/moby/moby/api/types/container"
)

func TestCheckRoleCommand(t *testing.T) {
	manager := []string(nil)
	if ManagerDatabaseAborts {
		manager = []string{"--mgr-pool=false"}
	}
	for _, tc := range []struct {
		name, role          string
		entrypoint, command []string
		ok                  bool
	}{
		{"MON", "mon", []string{"/bin/sh", "/tc/mon.sh"}, nil, true},
		{"MGR", "mgr", []string{"/bin/sh", "/tc/mgr.sh"}, manager, true},
		{"client", "client", []string{"sleep"}, []string{"infinity"}, true},
		{"MGR with another argument", "mgr", []string{"/bin/sh", "/tc/mgr.sh"}, append([]string{"--debug-mgr=20"}, manager...), false},
		{"MGR with the opposite setting", "mgr", []string{"/bin/sh", "/tc/mgr.sh"}, []string{"--mgr-pool=true"}, false},
		{"MGR with another entrypoint", "mgr", []string{"/bin/sh", "/tc/mon.sh"}, manager, false},
		{"MON with the MGR argument", "mon", []string{"/bin/sh", "/tc/mon.sh"}, []string{"--mgr-pool=false"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckRoleCommand(tc.role, &container.Config{Entrypoint: tc.entrypoint, Cmd: tc.command})
			if (err == nil) != tc.ok {
				t.Fatalf("CheckRoleCommand = %v, want accepted=%t", err, tc.ok)
			}
		})
	}
}
