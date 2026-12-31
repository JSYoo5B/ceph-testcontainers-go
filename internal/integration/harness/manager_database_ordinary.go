//go:build !ceph_bug_55304

package harness

// ManagerDatabaseAborts reports whether this build targets an image whose MGR
// aborts when a module opens its database.
const ManagerDatabaseAborts = false
