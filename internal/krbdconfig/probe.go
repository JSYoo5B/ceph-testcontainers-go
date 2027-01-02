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

// formatterTools lists the executables that format kind. In a fault mode,
// fs-format also stages an XFS volume and checks its target and sector size.
func formatterTools(kind, mode string) []string {
	switch {
	case kind == "xfs" && mode != "":
		return []string{"fs-format", "mkfs.xfs", "xfs_db", "blockdev", "stat", "cmp", "mktemp", "dd"}
	case kind == "xfs":
		return []string{"mkfs.xfs", "dd"}
	case mode != "":
		return []string{"fs-format", "mkfs." + kind}
	}
	return []string{"mkfs." + kind}
}

// FormatterTools describes what a fresh filesystem requires of its formatter.
func FormatterTools(kind, mode string) string {
	tools := strings.Replace(strings.Join(formatterTools(kind, mode), ", "), ", dd", " and GNU dd", 1)
	if mode != "" {
		tools += ", with the fs-format mode " + mode
	}
	return tools
}

// FormatterProbe looks up the tools for a package-selected filesystem, and
// the fault mode in the help of fs-format, which lists the modes of its
// contract. It runs in a shell without access to the mapping.
func FormatterProbe(kind, mode string) string {
	var checks []string
	for _, tool := range formatterTools(kind, mode) {
		checks = append(checks, "command -v "+tool)
	}
	if kind == "xfs" {
		// GNU dd alone knows sparse. fsync fails on /dev/null, so it stays out.
		checks = append(checks, "dd if=/dev/null of=/dev/null bs=1M conv=sparse")
	}
	if mode != "" {
		checks = append(checks, "fs-format --help | grep -qw -e '"+mode+"'")
	}
	return strings.Join(checks, " && ") + " || exit 42"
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
