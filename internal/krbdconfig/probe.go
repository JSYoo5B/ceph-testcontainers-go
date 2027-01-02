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

// FormatterTools describes the executables required for a fresh filesystem.
func FormatterTools(kind, mode string) string {
	if mode != "" {
		return "fs-format with the mode " + mode
	}
	if kind == "xfs" {
		return "mkfs.xfs and GNU dd"
	}
	return "mkfs." + kind
}

// FormatterProbe looks up the tool for a package-selected filesystem.
// It runs in a shell without access to the mapping.
// A fault mode needs fs-format, whose help lists the modes of its contract.
func FormatterProbe(kind, mode string) string {
	if mode != "" {
		return "command -v fs-format && fs-format --help | grep -qw -e '" + mode + "' || exit 42"
	}
	if kind == "xfs" {
		return "command -v mkfs.xfs && command -v dd && dd if=/dev/null of=/dev/null bs=1M conv=sparse || exit 42"
	}
	return "command -v mkfs." + kind + " || exit 42"
}

// RegistrationProbe also checks that the kernel advertises temporary
// FSIDs for duplicate single-device Btrfs clones. The feature file can
// contain zero. Only the per-mount member check proves actual isolation.
func RegistrationProbe(kind string, clone bool) []string {
	if kind == "btrfs" && clone {
		return []string{"sh", "-c", "if test -r /sys/fs/btrfs/features/temp_fsid; then cat /proc/filesystems; fi"}
	}
	return []string{"cat", "/proc/filesystems"}
}
