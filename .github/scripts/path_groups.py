"""What the directories and files of this repository are for.

tests.py reads it to choose the integration tests of a pull request, and
structural_review.py to tell library code from the rest. A directory here stands
for everything below it.
"""

# Programs that build, check or plan. No library package imports them, and no
# integration test runs them.
TOOL_DIRS = ("internal/tools", "internal/apiinventory", ".github")
TOOL_FILES = (".golangci.yml", "Makefile", ".gitignore")

# Go code of this repository alone: integration tests with their harness and
# fixtures, test helpers, and the consumer example that an integration test runs.
# No library package imports them; test_structural_review.py checks that against
# `go list -deps`.
TEST_ONLY_DIRS = ("internal/integration", "internal/clusteraccess", "internal/clustertest",
                  "internal/testhelper", "internal/consumerevidence",
                  "internal/capturearchive", "internal/testgate")

# Everything else that no automatic integration test reads: other modules, whose
# programs Code checks compiles, documentation with its data, and examples that
# unit tests read.
UNTESTED_DIRS = ("scripts", "walkthrough", "docs", "config/examples", "config/schemas", "internal/integration/goceph")

# Directories whose programs a test builds from their path. No import leads
# there, so a change runs the tests that use this declaration.
BUILT_BY = {
    "internal/integration/awssdk": "rgw.s3Probe",
    "internal/consumerevidence/ipcfixture": "integration.TestConsumerEvidenceIPCFixture",
}


def under(path, directories):
    """Whether the path is one of these directories or below one."""
    return any(path == directory or path.startswith(directory + "/") for directory in directories)


def needs_no_ceph(path):
    """Whether no automatic integration test can see a change of this file."""
    return path.startswith(".") or path in TOOL_FILES or under(path, TOOL_DIRS + UNTESTED_DIRS)
