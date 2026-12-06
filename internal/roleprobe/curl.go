// Package roleprobe holds image prerequisites shared by role operations and
// ceph/preflight. The checks inspect image tools, not engine capabilities.
package roleprobe

// CurlCheck is the metadata transport's executable lookup. With arguments it
// executes the request; without them it checks the image only.
const CurlCheck = `command -v curl >/dev/null 2>&1 || exit 127; exec "$@"`

// CurlArgv checks for curl, then executes argv as the metadata transport does.
func CurlArgv(argv ...string) []string {
	return append([]string{"sh", "-c", CurlCheck, "sh"}, argv...)
}

// MissingCurl classifies the exit reserved by CurlCheck for a missing tool.
func MissingCurl(exitCode int) bool { return exitCode == 127 }
