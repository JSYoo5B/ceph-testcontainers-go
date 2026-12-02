// Package zoneimage holds image prerequisites shared by zone boundary
// operations and explicit image preflight. It reads no engine or host state.
package zoneimage

import (
	"errors"
	"fmt"
	"strings"
)

// Role selects the zone helper's operation requirements.
type Role string

const (
	Router Role = "router"
	Agent  Role = "agent"
)

// ErrCapability marks a conclusively missing zone helper image prerequisite.
var ErrCapability = errors.New("the zone helper image lacks an operation prerequisite")

func tools(role Role) []string {
	switch role {
	case Router:
		return []string{"sleep", "sh", "cat", "ip"}
	case Agent:
		return []string{"sleep", "sh", "wc", "ip"}
	}
	return nil
}

const script = `for tool do
if command -v "$tool" >/dev/null 2>&1; then
 printf '%s 1\n' "$tool"
else
 printf '%s 0\n' "$tool"
fi
done`

// Argv observes only the required executable lookups. Router and route-agent
// operations use these same arguments before attaching planes or changing routes.
// An unknown role returns nil.
func Argv(role Role) []string {
	required := tools(role)
	if required == nil {
		return nil
	}
	return append([]string{"sh", "-c", script, "sh"}, required...)
}

// Check accepts only a complete, unique report of this role's exact tools.
// An explicit missing executable or missing-interpreter exit is ErrCapability;
// abnormal execution and incomplete or malformed reports are inconclusive.
func Check(role Role, code int, output []byte) error {
	required := tools(role)
	if required == nil {
		return errors.New("unknown zone image role")
	}
	if code == 126 || code == 127 {
		return ErrCapability
	}
	if code != 0 {
		return fmt.Errorf("zone image lookup exited with status %d", code)
	}
	rows := strings.Split(strings.TrimSpace(string(output)), "\n")
	if len(rows) != len(required) {
		return errors.New("incomplete zone image lookup report")
	}
	allowed := make(map[string]bool, len(required))
	for _, tool := range required {
		allowed[tool] = true
	}
	seen := make(map[string]bool, len(required))
	missing := false
	for _, row := range rows {
		fields := strings.Fields(row)
		if len(fields) != 2 || !allowed[fields[0]] || seen[fields[0]] || (fields[1] != "0" && fields[1] != "1") {
			return errors.New("invalid zone image lookup report")
		}
		seen[fields[0]] = true
		missing = missing || fields[1] == "0"
	}
	if missing {
		return ErrCapability
	}
	return nil
}
