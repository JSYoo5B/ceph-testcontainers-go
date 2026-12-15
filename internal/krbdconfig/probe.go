package krbdconfig

import (
	"errors"
	"strings"
)

// Registered trusts /proc/filesystems only after a successful read.
func Registered(kind string, exit int, stdout []byte) (bool, error) {
	if exit != 0 {
		return false, errors.New("could not read /proc/filesystems")
	}
	for line := range strings.SplitSeq(string(stdout), "\n") {
		if fields := strings.Fields(line); len(fields) > 0 && fields[len(fields)-1] == kind {
			return true, nil
		}
	}
	return false, nil
}

// FormatterMissing distinguishes a negative lookup from a failed exec.
const FormatterMissing = 42

// FormatterProbe looks up the tool for a package-selected filesystem.
// It runs in a shell without access to the mapping.
func FormatterProbe(kind string) string {
	return "command -v mkfs." + kind + " || exit 42"
}
