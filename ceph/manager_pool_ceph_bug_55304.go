//go:build ceph_bug_55304

package ceph

// Some libcephsqlite builds abort the manager when opening a module DB.
// Only the explicitly selected compatibility build disables that storage.
const disableManagerPool = true
