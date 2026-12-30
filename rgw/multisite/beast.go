//go:build !ceph_bug_63373

package multisite

// Leave the Beast frontend's request processing policy to Ceph.
const synchronousBeast = false
