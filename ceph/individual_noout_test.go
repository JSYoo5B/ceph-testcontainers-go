package ceph

import (
	"strings"
	"testing"
)

func TestIndividualNoOutUsesExplicitOwnedState(t *testing.T) {
	const uuid = "eb5e121e-afe6-4b42-8baa-c55dfc083439"
	const fsid = "ff21315a-943a-4cca-a413-51a3cbcbb2c3"
	const sample = `{"epoch":1,"fsid":"` + fsid + `","flags":"noout","osds":[{"osd":3,"up":0,"in":1,"weight":1,"uuid":"` + uuid + `","state":["exists","noin","noout-other"]}]}`
	reg := &osdRegistration{nativeUUID: uuid}
	for _, want := range []bool{false, true} {
		data := sample
		if want {
			data = strings.Replace(data, "noout-other", "noout", 1)
		}
		got, set, err := decodeIndividualNoOut([]byte(data), fsid, 3, reg)
		if err != nil || got != uuid || set != want {
			t.Fatalf("got %q %t %v, want explicit %t", got, set, err, want)
		}
	}
	for _, bad := range []string{
		strings.Replace(sample, uuid, fsid, 1), strings.Replace(sample, fsid, uuid, 1),
		strings.Replace(sample, "state", "missing", 1), strings.Replace(sample, "exists", "unknown", 1),
		strings.Replace(sample, `"osd":3`, `"osd":4`, 1),
		strings.Replace(sample, `"state"`, `"state":[], "state"`, 1),
	} {
		if _, _, err := decodeIndividualNoOut([]byte(bad), fsid, 3, reg); err == nil {
			t.Fatal("accepted malformed or replaced OSD", bad)
		}
	}
}
