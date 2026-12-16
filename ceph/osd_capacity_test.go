package ceph

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"
)

// Captured from Ceph 20.2.5 clusters with two OSDs. Addresses
// and UUIDs are replaced with documentation addresses and fixture IDs.
func observationReply(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile("testdata/observations/20.2.5/" + name + ".json")
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, data); err != nil {
		t.Fatal(err)
	}
	return buf.String()
}

func TestOSDCapacity(t *testing.T) {
	const uuid = "61098f7f-474e-4403-ad31-a976f7c4e731"
	dump := observationReply(t, "osd-dump")
	df := observationReply(t, "osd-df")
	for _, mode := range []string{"valid", "outBefore", "outAfter", "foreign", "replaced", "missing", "stale", "failure"} {
		t.Run(mode, func(t *testing.T) {
			c, ctr := newPoolPGFixture()
			ctr.outputs = []string{dump, df, dump}
			o := &OSDContainer{owner: c, ID: 1, Container: ctr, nativeUUID: uuid}
			c.fleet.osdHandles.register(1, o)
			switch mode {
			case "outBefore", "outAfter":
				i := 0
				if mode == "outAfter" {
					i = 2
				}
				ctr.outputs[i] = strings.ReplaceAll(dump, `"in":1,"weight":1`, `"in":0,"weight":0`)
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
			if got.ID != 1 || got.UUID != uuid || got.FSID != poolPGFixtureFSID ||
				*got.TotalBytes != 1048576*1024 || *got.UsedBytes != 27476*1024 || *got.AvailableBytes != 1021100*1024 ||
				*got.DataBytes != 620*1024 || *got.OMAPBytes != 11*1024 || *got.MetadataBytes != 26804*1024 ||
				*got.UtilizationPercent != 2.6203155517578125 || *got.PGs != 17 {
				t.Fatalf("got %+v", got)
			}
		})
	}
}

func TestOSDCapacityOptionalFields(t *testing.T) {
	df := observationReply(t, "osd-df")
	df = strings.ReplaceAll(df, `"kb_used_meta":26804,`, "")
	df = strings.ReplaceAll(df, `"kb_used_omap":11`, `"kb_used_omap":0`)
	df = strings.ReplaceAll(df, `"pgs":17`, `"pgs":0`)
	got, err := decodeOSDCapacity([]byte(df), 1)
	if err != nil || got.MetadataBytes != nil || got.OMAPBytes == nil || *got.OMAPBytes != 0 || got.PGs == nil || *got.PGs != 0 {
		t.Fatalf("optional fields: %+v, %v", got, err)
	}
}

func TestOSDCapacityUnavailable(t *testing.T) {
	df := observationReply(t, "osd-df-out")
	if got, err := decodeOSDCapacity([]byte(df), 1); err == nil || got != (OSDCapacity{}) {
		t.Fatalf("out OSD: %+v, %v", got, err)
	}
	full := strings.Replace(df, `"kb":0`, `"kb":1048576`, 1)
	got, err := decodeOSDCapacity([]byte(full), 1)
	if err != nil || got.AvailableBytes == nil || *got.AvailableBytes != 0 {
		t.Fatalf("measured zero: %+v, %v", got, err)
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
