package harness

import (
	"fmt"
	"slices"

	"github.com/moby/moby/api/types/container"
)

// CheckRoleCommand reports an owned container whose entrypoint or command is
// not what the fixture gives its role: "client", or a daemon type such as
// "mon". A MGR without a mgr_pool setting of the caller gets one argument in
// the build that starts it without module database storage.
func CheckRoleCommand(role string, config *container.Config) error {
	entrypoint, command := []string{"/bin/sh", "/tc/" + role + ".sh"}, []string(nil)
	switch {
	case role == "client":
		entrypoint, command = []string{"sleep"}, []string{"infinity"}
	case role == "mgr" && ManagerDatabaseAborts:
		command = []string{"--mgr-pool=false"}
	}
	if !slices.Equal(config.Entrypoint, entrypoint) || !slices.Equal(config.Cmd, command) {
		return fmt.Errorf("%s container runs entrypoint %q with command %q, want %q with %q", role, config.Entrypoint, config.Cmd, entrypoint, command)
	}
	return nil
}
