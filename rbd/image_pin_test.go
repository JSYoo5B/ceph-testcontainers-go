package rbd

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

const (
	poolMap       = "ceph osd dump --format json"
	diskInfo      = "rbd info --image disk --pool images --format json"
	diskByID      = "rbd info --image-id abc --pool images --format json"
	activeList    = "rbd ls --pool images --format json"
	trashList     = "rbd trash ls --all --pool images --format json"
	activeKeys    = "rados --pool images listomapkeys rbd_directory"
	trashKeys     = "rados --pool images listomapkeys rbd_trash"
	headerKeys    = "rados --pool images listomapkeys rbd_header.abc"
	parentKey     = "rados --pool images getomapval rbd_header.abc parent /dev/stdout"
	parentInfo    = "rbd info --image seed --pool images --namespace blue --format json"
	parentSnaps   = "rbd snap ls --image seed --pool images --namespace blue --format json"
	namespaceList = "rbd namespace list --pool images --format json"
	flatDisk      = `{"format":2,"id":"abc","name":"disk","size":4096,"block_name_prefix":"rbd_data.abc"}`
	linkedDisk    = `{"format":2,"id":"abc","name":"disk","size":4096,"block_name_prefix":"rbd_data.abc","parent":{"pool":"images","pool_namespace":"blue","image":"seed","id":"def","snapshot":"base","trash":false,"overlap":4096}}`
	diskKeys      = "features\nobject_prefix\norder\nsize\n"
)

// A missing reply is a failed command. Consecutive values for one command
// model a change by another client between reads.
type pinReplies struct {
	testcontainers.Container
	data      map[string][]string
	truncated string
	absent    string // The command whose object does not exist.
}

func (f *pinReplies) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	cmd := strings.Join(args[6:], " ")
	if cmd == f.absent {
		return 0, bytes.NewReader(clustertest.QuorumEnvelope(nil, []byte("error getting omap key set images/x: (2) No such file or directory\n"), 1, false, false)), nil
	}
	replies := f.data[cmd]
	if len(replies) == 0 {
		return 0, bytes.NewReader(clustertest.QuorumEnvelope(nil, []byte("unavailable "+cmd), 1, false, false)), nil
	}
	if len(replies) > 1 {
		f.data[cmd] = replies[1:]
	}
	return 0, bytes.NewReader(clustertest.QuorumEnvelope([]byte(replies[0]), nil, 0, false, cmd == f.truncated)), nil
}

func pinDisk(t *testing.T) (*ImagePin, *pinReplies) {
	t.Helper()
	f := &pinReplies{data: map[string][]string{poolMap: {clientMap}, diskInfo: {flatDisk}, activeList: {"[]"}, activeKeys: {""}, trashList: {"[]"}, trashKeys: {""}, headerKeys: {diskKeys}}}
	cluster := testhelper.TestCluster(f, testhelper.TestConfig{StartupTimeout: time.Second})
	p, err := PinImage(t.Context(), cluster, "images", "", "disk")
	if err != nil {
		t.Fatal(err)
	}
	return p, f
}

func TestImageMembershipByID(t *testing.T) {
	p, f := pinDisk(t)
	check := func(want ImageMembership) {
		t.Helper()
		got, err := p.Membership(t.Context())
		if err != nil || got == nil || *got != want {
			t.Fatalf("got %+v, %v, want %+v", got, err, want)
		}
	}
	check(ImageMembership{})
	f.absent = trashKeys
	check(ImageMembership{})
	f.absent = ""
	f.data[activeList] = []string{`["disk"]`}
	f.data[activeKeys] = []string{"id_xyz\nname_disk\n"}
	f.data[diskInfo] = []string{`{"format":2,"id":"xyz","name":"disk"}`}
	f.data[trashList] = []string{`[{"id":"old","name":"disk"},{"id":"abc","name":"disk"}]`}
	f.data[trashKeys] = []string{"id_abc\nid_old\n"}
	check(ImageMembership{TrashName: "disk", OccupantID: "xyz"})
	f.data[trashList] = []string{`[{"id":"old","name":"disk"}]`}
	f.data[trashKeys] = []string{"id_old\n"}
	check(ImageMembership{OccupantID: "xyz"})
	f.data[activeList] = []string{`["disk","new"]`}
	f.data[activeKeys] = []string{"id_abc\nid_xyz\nname_disk\nname_new\nstate\n"}
	f.data[diskByID] = []string{`{"format":2,"id":"abc","name":"new"}`}
	f.data["rbd info --image new --pool images --format json"] = f.data[diskByID]
	check(ImageMembership{ActiveName: "new", OccupantID: "xyz"})
}

func TestImageMembershipDiscardsUncertainAbsence(t *testing.T) {
	for name, change := range map[string]func(*pinReplies){
		"restored between directories": func(f *pinReplies) {
			f.data[activeList] = []string{"[]", `["disk"]`}
			f.data[activeKeys] = []string{"", "id_abc\nname_disk\n"}
			f.data[diskByID] = []string{flatDisk}
		},
		"active and trash": func(f *pinReplies) {
			f.data[activeList] = []string{`["disk"]`}
			f.data[activeKeys] = []string{"id_abc\nname_disk\n"}
			f.data[diskByID] = []string{flatDisk}
			f.data[trashList] = []string{`[{"id":"abc","name":"disk"}]`}
			f.data[trashKeys] = []string{"id_abc\n"}
		},
		"recreated pool": func(f *pinReplies) {
			f.data[poolMap] = []string{clientMap, strings.Replace(clientMap, "17}", "18}", 1)}
		},
		"other cluster":     func(f *pinReplies) { f.data[poolMap] = []string{strings.Replace(clientMap, "1435", "2435", 1)} },
		"missing pool":      func(f *pinReplies) { f.data[poolMap] = []string{strings.Replace(clientMap, "images", "other", 1)} },
		"missing directory": func(f *pinReplies) { f.absent = activeKeys },
		"unreadable trash":  func(f *pinReplies) { delete(f.data, trashKeys) },
		"trash without keys": func(f *pinReplies) {
			f.data[trashList] = []string{`[{"id":"abc","name":"disk"}]`}
			f.absent = trashKeys
		},
		"failed list":       func(f *pinReplies) { delete(f.data, activeList) },
		"incomplete active": func(f *pinReplies) { f.data[activeKeys] = []string{"id_abc\nname_disk\n"} },
		"incomplete trash":  func(f *pinReplies) { f.data[trashKeys] = []string{"id_abc\n"} },
		"truncated trash":   func(f *pinReplies) { f.truncated = trashList },
		"truncated keys":    func(f *pinReplies) { f.truncated = activeKeys },
		"duplicate name":    func(f *pinReplies) { f.data[activeList] = []string{`["a","a"]`} },
		"duplicate field":   func(f *pinReplies) { f.data[trashList] = []string{`[{"name":"a","id":"abc","id":"xyz"}]`} },
		"partial":           func(f *pinReplies) { f.data[trashList] = []string{`[{"id":"abc"}`} },
		"null":              func(f *pinReplies) { f.data[activeList] = []string{"null"} },
		"wrong reverse": func(f *pinReplies) {
			f.data[activeList] = []string{`["disk"]`}
			f.data[activeKeys] = []string{"id_abc\nname_disk\n"}
			f.data[diskByID] = []string{strings.Replace(flatDisk, "disk", "other", 1)}
		},
	} {
		t.Run(name, func(t *testing.T) {
			p, f := pinDisk(t)
			change(f)
			if got, err := p.Membership(t.Context()); err == nil || got != nil {
				t.Fatalf("published %+v, %v", got, err)
			}
		})
	}
}

func TestImagePinAdmission(t *testing.T) {
	p, f := pinDisk(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := p.Membership(ctx); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled: %+v %v", got, err)
	}
	for _, data := range []string{`{"format":1,"name":"disk"}`, `{"format":2,"name":"disk"}`, `{"format":2,"name":"disk","id":"--x"}`, `{"format":2,"name":"disk","id":"xyz"}`} {
		f.data[diskInfo] = []string{flatDisk, data}
		if pin, err := PinImage(t.Context(), p.cluster, "images", "", "disk"); err == nil || pin != nil {
			t.Fatalf("accepted %s", data)
		}
	}
}

func attachedDisk(t *testing.T) (*ImagePin, *pinReplies) {
	t.Helper()
	p, f := pinDisk(t)
	f.data[diskInfo] = []string{linkedDisk}
	f.data[headerKeys] = []string{diskKeys + "parent\n"}
	// Version 2, pool 17, blue/def, snapshot 9, overlap 4096.
	record, err := hex.DecodeString("020228000000110000000000000004000000626c7565030000006465660900000000000000010010000000000000")
	if err != nil {
		t.Fatal(err)
	}
	f.data[parentKey] = []string{string(record)}
	f.data[namespaceList] = []string{`[{"name":"blue"}]`}
	f.data[parentInfo] = []string{`{"name":"seed","format":2,"id":"def"}`}
	f.data[parentSnaps] = []string{`[{"name":"base","id":9}]`}
	return p, f
}

func TestPinnedImageHead(t *testing.T) {
	p, f := attachedDisk(t)
	source, err := PinImage(t.Context(), p.cluster, "images", "blue", "seed")
	if err != nil {
		t.Fatal(err)
	}
	snap, err := source.Snapshot(t.Context(), "base")
	if err != nil {
		t.Fatal(err)
	}
	head, err := p.Head(t.Context())
	if err != nil || head.Parent == nil || *head.Parent != *snap || head.Image != p.Identity() {
		t.Fatalf("attached: %+v %v", head, err)
	}
	f.data[diskInfo] = []string{flatDisk}
	f.data[headerKeys] = []string{diskKeys}
	delete(f.data, parentInfo)
	head, err = p.Head(t.Context())
	if err != nil || head.Parent != nil || head.Image != p.Identity() {
		t.Fatalf("flat: %+v %v", head, err)
	}
	f.data[diskInfo] = []string{strings.Replace(flatDisk, "abc", "new", 1)}
	if head, err = p.Head(t.Context()); head != nil || !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("substitution: %+v %v", head, err)
	}
}

func TestHeadRefusesUncertainParent(t *testing.T) {
	for name, change := range map[string]func(*pinReplies){
		"omitted parent": func(f *pinReplies) { f.data[diskInfo] = []string{flatDisk} },
		"trash":          func(f *pinReplies) { f.data[diskInfo] = []string{strings.Replace(linkedDisk, "false", "true", 1)} },
		"missing namespace": func(f *pinReplies) {
			f.data[diskInfo] = []string{strings.Replace(linkedDisk, `"pool_namespace":"blue",`, "", 1)}
		},
		"missing scope": func(f *pinReplies) { f.data[namespaceList] = []string{"[]"} },
		"lost parent":   func(f *pinReplies) { delete(f.data, parentInfo) },
		"name reuse":    func(f *pinReplies) { f.data[parentSnaps] = []string{`[{"name":"base","id":10}]`} },
		"ambiguous snapshot": func(f *pinReplies) {
			f.data[parentSnaps] = []string{`[{"name":"base","id":9},{"name":"base","id":10}]`}
		},
		"source replaced": func(f *pinReplies) {
			f.data[parentInfo] = append(f.data[parentInfo], `{"name":"seed","format":2,"id":"new"}`)
		},
		"child renamed": func(f *pinReplies) {
			f.data[diskInfo] = []string{linkedDisk, strings.Replace(linkedDisk, "disk", "new", 1)}
		},
		"absent key":       func(f *pinReplies) { f.data[headerKeys] = []string{diskKeys} },
		"malformed header": func(f *pinReplies) { f.data[parentKey] = []string{"bad"} },
		"null": func(f *pinReplies) {
			f.data[diskInfo] = []string{strings.TrimSuffix(flatDisk, "}") + `,"parent":null}`}
			f.data[headerKeys] = []string{diskKeys}
		},
	} {
		t.Run(name, func(t *testing.T) {
			p, f := attachedDisk(t)
			change(f)
			if head, err := p.Head(t.Context()); err == nil || head != nil {
				t.Fatalf("published %+v, %v", head, err)
			}
		})
	}
}

func TestHeaderLinkVersions(t *testing.T) {
	_, f := attachedDisk(t)
	data := []byte(f.data[parentKey][0])
	for n := range data {
		if _, err := decodeHeaderLink(data[:n]); err == nil {
			t.Fatalf("accepted %d bytes", n)
		}
	}
	data = data[:len(data)-8]
	data[2], data[len(data)-1] = 32, 0
	if link, err := decodeHeaderLink(data); err != nil || link != nil {
		t.Fatalf("snapshot-only link: %+v %v", link, err)
	}
	legacy, err := hex.DecodeString("01011f00000011000000000000000300000064656609000000000000000010000000000000")
	if err != nil {
		t.Fatal(err)
	}
	link, err := decodeHeaderLink(legacy)
	if err != nil || link == nil || *link != (headerLink{17, "", "def", 9, 4096}) {
		t.Fatalf("legacy: %+v %v", link, err)
	}
}
