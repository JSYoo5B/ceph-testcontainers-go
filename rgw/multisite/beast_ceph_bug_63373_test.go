//go:build ceph_bug_63373

package multisite

var wantBeastArgs = []string{"--rgw-beast-enable-async=false"}
