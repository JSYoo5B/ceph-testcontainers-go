package multisite

import (
	"context"
	"io"
	"slices"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// rgwArgvCLI answers as rgwScriptCLI and records the complete radosgw-admin
// command line of every command, so a test sees the options in front of the
// scope that rgwScriptCLI strips from its operations.
type rgwArgvCLI struct {
	rgwScriptCLI
	argv [][]string
}

func (c *rgwArgvCLI) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if clustertest.Supervised(args) {
		return clustertest.Supervise(ctx, args, opts, c.Exec)
	}
	c.argv = append(c.argv, slices.Clone(args))
	return c.rgwScriptCLI.Exec(ctx, args, opts...)
}

// Every fixture command, a secondary's realm pull and the period commit it
// forwards to the metadata master included, carries the signing options of
// the build: none on the ordinary path, AWS signature version 2 under
// ceph_bug_79803. make test runs this test in both builds.
func TestRGWFixtureCommandsCarryTheBuildSigning(t *testing.T) {
	if remoteSigning != nil && !slices.Equal(remoteSigning, []string{"--rgw-s3-client-max-sig-ver", "2"}) {
		t.Fatalf("signing options %q", remoteSigning)
	}
	cli := &rgwArgvCLI{}
	cli.replies = map[string]string{"realm get": `{"id":"pulled-id"}`}
	f := newPhaseFixture(&cli.rgwScriptCLI, &cli.rgwScriptCLI)
	if err := f.realm.joinZone(t.Context(), zoneJoin{client: cli, zone: "b", masterURL: "http://a:7480", endpoint: "http://b:7480"}); err != nil {
		t.Fatal(err)
	}
	zone := &rgwZoneState{Zone: Zone{Name: "b", ID: "b-id", Zonegroup: "us"}, client: cli}
	if _, err := f.syncPolicyWrite(t.Context(), zone, "us", "realm", "pull", "--url", "http://a:7480"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.syncPolicyAdmin(t.Context(), zone, "us", "period", "get"); err != nil {
		t.Fatal(err)
	}
	if len(cli.argv) != 7 {
		t.Fatalf("commands %q, want seven", cli.argv)
	}
	for _, argv := range cli.argv {
		option := slices.Index(argv, "--rgw-s3-client-max-sig-ver")
		if argv[0] != "radosgw-admin" {
			t.Fatalf("command %q", argv)
		}
		if remoteSigning == nil {
			if option >= 0 {
				t.Fatalf("ordinary command %q", argv)
			}
			continue
		}
		if option < 0 || !slices.Equal(argv[option:option+2], remoteSigning) || slices.Contains(argv[option+1:], remoteSigning[0]) {
			t.Fatalf("compatibility command %q", argv)
		}
	}
	argv := []string{"radosgw-admin", "period", "get"}
	if got := adminArgv(argv); !slices.Equal(argv, []string{"radosgw-admin", "period", "get"}) || len(got) != len(argv)+len(remoteSigning) {
		t.Fatalf("adminArgv changed its input %q or returned %q", argv, got)
	}
}
