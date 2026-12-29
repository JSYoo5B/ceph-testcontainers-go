//go:build ceph_bug_76967

package mirror

// wantDaemonEnv is what the compatibility build must add to a receiver.
var wantDaemonEnv = map[string]string{"TCMALLOC_STACKTRACE_METHOD": "generic_fp"}
