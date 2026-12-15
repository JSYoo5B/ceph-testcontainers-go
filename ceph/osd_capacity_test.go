package ceph

import (
	"errors"
	"strings"
	"testing"
)

func TestOSDCapacity(t *testing.T) {
	const uuid = "61098f7f-474e-4403-ad31-a976f7c4e731"
	const dump = `{"fsid":"` + poolPGFixtureFSID + `","flags":"","osds":[{"osd":1,"uuid":"` + uuid + `","up":1,"in":1,"weight":1}]}`
	const df = `{"nodes":[{"id":0,"name":"osd.0","kb":9},{"id":1,"name":"osd.1","kb":12,"kb_used":3,"kb_avail":9,"kb_used_data":2,"kb_used_omap":0,"utilization":25.1,"pgs":0}]}`
	for _, mode := range []string{"valid", "foreign", "replaced", "missing", "stale", "failure"} {
		t.Run(mode, func(t *testing.T) {
			c, ctr := newPoolPGFixture()
			ctr.outputs = []string{dump, df, dump}
			o := &OSDContainer{owner: c, ID: 1, Container: ctr, nativeUUID: uuid}
			c.fleet.osdHandles.register(1, o)
			switch mode {
			case "foreign":
				ctr.outputs[0] = strings.ReplaceAll(dump, poolPGFixtureFSID, uuid)
			case "replaced":
				ctr.outputs[2] = strings.ReplaceAll(dump, uuid, poolPGFixtureFSID)
			case "missing":
				ctr.outputs[2] = strings.ReplaceAll(dump, `"osd":1`, `"osd":2`)
			case "stale":
				c.fleet.osdHandles.register(1, &OSDContainer{ID: 1})
			case "failure":
				ctr.exits[2] = 1
			}
			got, err := o.Capacity(t.Context())
			if mode != "valid" {
				if err == nil || got != (OSDCapacity{}) {
					t.Fatalf("got %+v, %v", got, err)
				}
				if mode == "stale" && (!errors.Is(err, ErrInvalidRequest) || len(ctr.calls) > 0) {
					t.Fatalf("stale: %v %v", err, ctr.calls)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got.ID != 1 || got.UUID != uuid || got.FSID != poolPGFixtureFSID || *got.TotalBytes != 12288 || *got.UsedBytes != 3072 || *got.AvailableBytes != 9216 || *got.DataBytes != 2048 || *got.OMAPBytes != 0 || got.MetadataBytes != nil || *got.UtilizationPercent != 25.1 || *got.PGs != 0 {
				t.Fatalf("got %+v", got)
			}
		})
	}
}

func TestOSDCapacityInvalidReports(t *testing.T) {
	const row = `{"name":"osd.0","id":0,"kb":1}`
	for _, rows := range []string{"", row + "," + row, `{"id":1,"name":"osd.1","kb":2}`, `{"name":"osd.0","kb":2}`, `{"id":0,"name":"osd.0"}`, `{"id":0,"name":"osd.1","kb":1}`} {
		if _, err := decodeOSDCapacity([]byte(`{"nodes":[`+rows+`]}`), 0); err == nil {
			t.Errorf("accepted %s", rows)
		}
	}
	for _, field := range []string{`"kb":1`, `"kb_used":-1`, `"kb_avail":0.5`, `"kb_used_meta":18014398509481984`, `"kb_used_data":null`, `"pgs":"0"`, `"utilization":101`} {
		if _, err := decodeOSDCapacity([]byte(`{"nodes":[{"id":0,"name":"osd.0","kb":1,`+field+`}]}`), 0); err == nil {
			t.Errorf("accepted %s", field)
		}
	}
}
