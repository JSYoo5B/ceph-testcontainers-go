//go:build !ceph_bug_76967

package mirror

// daemonEnv is what the fixture adds to the environment of an rbd-mirror
// container. The ordinary build adds nothing: a receiver that starts keeps the
// allocator settings of its image.
var daemonEnv map[string]string
