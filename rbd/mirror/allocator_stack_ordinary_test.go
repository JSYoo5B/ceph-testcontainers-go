//go:build !ceph_bug_76967

package mirror

// wantDaemonEnv is what the ordinary build may add to a receiver: nothing.
var wantDaemonEnv = map[string]string{}
