package mirror

import (
	"slices"
	"testing"

	"github.com/testcontainers/testcontainers-go"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

// A daemon starts with the directory concurrency of the build: the release's
// own on the ordinary path, one under ceph_bug_68853. The caller's options come
// later and can replace the command. make test runs this test in both builds,
// and wantDaemonArgs states what each one must do.
func TestDaemonStartCarriesTheBuildDirectoryConcurrency(t *testing.T) {
	command := func(later ...testcontainers.ContainerCustomizer) []string {
		t.Helper()
		roster := cephFSDaemonRoster{sourceID: "mirror-source", keyring: []byte("key")}
		req := &testcontainers.GenericContainerRequest{}
		// The first option copies files of a running source.
		for _, option := range roster.customizers(&ceph.Container{}, "", later)[1:] {
			if err := option.Customize(req); err != nil {
				t.Fatal(err)
			}
		}
		return req.Cmd
	}
	ordinary := []string{"-c", "/var/run/ceph/ceph.conf", "--id", "mirror-source", "-f", "--cephfs-mirror-directory-scan-interval", "1"}
	if got, want := command(), append(ordinary, wantDaemonArgs...); !slices.Equal(got, want) {
		t.Fatalf("daemon command %q, want %q", got, want)
	}
	if got := command(testcontainers.WithCmd("--caller")); !slices.Equal(got, []string{"--caller"}) {
		t.Fatalf("the caller's command was replaced: %q", got)
	}
}
