package servicehook

import "testing"

func TestCephBeforeIsFalseWithoutACluster(t *testing.T) {
	if CephBefore(nil, 99) {
		t.Fatal("a nil cluster has an old release")
	}
}
