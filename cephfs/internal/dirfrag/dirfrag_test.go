package dirfrag

import "testing"

func TestPartition(t *testing.T) {
	for name, fragments := range map[string][]string{
		"whole":          {"0xa"},
		"unequal depths": {"a.001*", "a.01*", "0xa.11*", "a.10*", "a.000*"},
		"24 bits":        {"a.1*", "a.01*", "a.001*", "a.0001*", "a.00001*", "a.000001*", "a.0000001*", "a.00000001*", "a.000000001*", "a.0000000001*", "a.00000000001*", "a.000000000001*", "a.0000000000001*", "a.00000000000001*", "a.000000000000001*", "a.0000000000000001*", "a.00000000000000001*", "a.000000000000000001*", "a.0000000000000000001*", "a.00000000000000000001*", "a.000000000000000000001*", "a.0000000000000000000001*", "a.00000000000000000000001*", "a.000000000000000000000001*", "a.000000000000000000000000*"},
	} {
		if inode, err := Partition(fragments); err != nil || inode != 10 {
			t.Errorf("%s: inode %d, %v", name, inode, err)
		}
	}
	for name, fragments := range map[string][]string{
		"none":             nil,
		"no inode":         {""},
		"zero inode":       {"0x0"},
		"not hex":          {"zz"},
		"other inode":      {"a.0*", "b.1*"},
		"missing prefix":   {"a.001*", "a.11*", "a.10*", "a.000*"},
		"repeated":         {"a.0*", "a.0*"},
		"repeated whole":   {"a", "0xa"},
		"hole and overlap": {"a.0*", "a.00*", "a.10*"},
		"no star":          {"a.0", "a.1*"},
		"empty prefix":     {"a.*"},
		"not binary":       {"a.2*"},
		"25 bits":          {"a.0000000000000000000000000*"},
	} {
		if inode, err := Partition(fragments); err == nil {
			t.Errorf("%s: accepted as inode %d", name, inode)
		}
	}
}
