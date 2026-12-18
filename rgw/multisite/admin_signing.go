//go:build !ceph_bug_79803

package multisite

// remoteSigning is what adminArgv adds to a fixture command. The ordinary
// path adds nothing: a command that reaches another zone's gateway (a realm
// pull, a secondary's period commit) is signed as the release's
// radosgw-admin signs it.
var remoteSigning []string
