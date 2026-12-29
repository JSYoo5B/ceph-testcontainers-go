//go:build ceph_bug_76967

package mirror

// daemonEnv is what the fixture adds to the environment of an rbd-mirror
// container on the compatibility path of Ceph Tracker 76967.
//
// tcmalloc records the call stack each time it grows its heap. In rbd-mirror
// this happens inside get_global_options, before main. The arm64 unwind
// information of that function is wrong, and libunwind 1.6.2 follows it to an
// invalid address. The frame pointer method does not read that information.
// The variable changes only how tcmalloc records stacks. Commands that a
// caller runs in the container inherit it.
var daemonEnv = map[string]string{"TCMALLOC_STACKTRACE_METHOD": "generic_fp"}
