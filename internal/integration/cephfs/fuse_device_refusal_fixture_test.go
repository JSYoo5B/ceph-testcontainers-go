package cephfs_test

import (
	"context"
	"errors"
	"testing"
)

// Only an engine that cannot map /dev/fuse refuses the settings. A missing
// image or a timeout is a failure of the test.
func TestFuseDeviceMappingRefusal(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{errors.New(`start container: Error response from daemon: error gathering device information while adding custom device "/dev/fuse": no such file or directory`), true},
		{errors.New(`create container: Error response from daemon: No such image: example.invalid/ceph:missing`), false},
		{errors.New(`create container: Error response from daemon: No such image: example.invalid/dev/fuse:missing`), false},
		{errors.New(`start container: Error response from daemon: error gathering device information while adding custom device "/dev/fuse2": no such file or directory`), false},
		{context.DeadlineExceeded, false},
	} {
		if got := fuseDeviceMappingRefused(tc.err); got != tc.want {
			t.Errorf("%v: refused %t, want %t", tc.err, got, tc.want)
		}
	}
}
