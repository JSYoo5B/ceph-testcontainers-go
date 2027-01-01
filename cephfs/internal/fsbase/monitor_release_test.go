package fsbase

import (
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
)

func TestOldestMonitorInQuorumDecides(t *testing.T) {
	const (
		old     = `"ceph_version":"ceph version 18.2.2 (531c0d11a1c5d39fbfe6aa8a521f023abf3bf3e2) reef (stable)"`
		patched = `"ceph_version":"ceph version 18.2.8 (efac5a54607c13fa50d4822e50242b86e6e446df) reef (stable)"`
		next    = `"ceph_version":"ceph version 20.2.6 (69f84cc2651aa259a15bc192ddaabd3baba07489) tentacle (stable)"`
	)
	for name, tc := range map[string]struct{ quorum, metadata, want string }{
		"one release":          {`"a","b"`, `{"name":"a",` + next + `},{"name":"b",` + next + `}`, "20.2.6"},
		"older patch":          {`"a","b"`, `{"name":"a",` + patched + `},{"name":"b",` + old + `}`, "18.2.2"},
		"older major":          {`"a","b","c"`, `{"name":"a",` + next + `},{"name":"b",` + patched + `},{"name":"c",` + next + `}`, "18.2.8"},
		"older out of quorum":  {`"a"`, `{"name":"a",` + next + `},{"name":"b",` + old + `}`, "20.2.6"},
		"unread out of quorum": {`"a"`, `{"name":"a",` + next + `},{"name":"b"}`, "20.2.6"},
		"unread in quorum":     {`"a","b"`, `{"name":"a",` + next + `},{"name":"b"}`, ""},
		"unlisted in quorum":   {`"a","b"`, `{"name":"a",` + next + `}`, ""},
		"no quorum":            {``, `{"name":"a",` + next + `}`, ""},
		"unrecognized version": {`"a"`, `{"name":"a","ceph_version":"ceph version Development"}`, ""},
		"version out of range": {`"a"`, `{"name":"a","ceph_version":"ceph version 99999999999999999999.2.6"}`, ""},
		"malformed metadata":   {`"a"`, `{`, ""},
	} {
		t.Run(name, func(t *testing.T) {
			ctr := &clustertest.CannedCommandContainer{Output: map[string]string{
				"quorum_status --format json": `{"quorum_names":[` + tc.quorum + `]}`,
				"mon metadata --format json":  `[` + tc.metadata + `]`,
			}}
			cluster := testhelper.TestCluster(ctr, testhelper.TestConfig{StartupTimeout: time.Second})
			testhelper.TestSetCephVersion(cluster, "19.2.8")
			release, err := ReadMonitorRelease(t.Context(), cluster)
			if (err == nil) != (tc.want != "") || err == nil && release.String() != tc.want {
				t.Fatalf("release = %v, %v, want %q", release, err, tc.want)
			}
		})
	}
}
