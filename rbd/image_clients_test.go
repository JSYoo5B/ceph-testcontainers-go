package rbd

import (
	"fmt"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"slices"
	"strings"
	"testing"
)

func TestParseRBDImageClients(t *testing.T) {
	const watcher = `{"watchers":[{"address":"10.0.0.1:0/2","client":4204,"cookie":92}]}`
	const record = `{"name":"rbd_lock","type":%q,"tag":%q,"lockers":[{"cookie":%q,"name":"client.4204","addr":"10.0.0.1:0/2"}]}`
	for _, tc := range []struct {
		mode, tag, cookie string
		managed           bool
	}{
		{"exclusive", "internal", "auto 92", true},
		{"exclusive", "", "auto backup", false},
		{"exclusive", "", "auto 92", false},
		{"shared", "internal", "auto 92", false},
		{"exclusive", "internal", "auto backup", false},
		{"exclusive", "internal", "auto 0", false},
	} {
		status, err := parseImageClients([]byte(watcher), []byte(fmt.Sprintf(record, tc.mode, tc.tag, tc.cookie)))
		if err != nil {
			t.Fatal(err)
		}
		if want := []ImageWatcher{{Address: "10.0.0.1:0/2", ClientID: 4204, Cookie: 92}}; !slices.Equal(status.Watchers, want) {
			t.Fatalf("watchers = %+v", status.Watchers)
		}
		want := ImageLock{ID: tc.cookie, Locker: "client.4204", Address: "10.0.0.1:0/2", Managed: tc.managed}
		if !slices.Equal(status.Locks, []ImageLock{want}) || (status.ExclusiveOwner() != nil) != tc.managed {
			t.Fatalf("%+v: locks = %+v, owner = %+v", tc, status.Locks, status.ExclusiveOwner())
		}
	}
	const emptyLock = `{"name":"rbd_lock","type":"none","tag":"","lockers":[]}`
	empty, err := parseImageClients([]byte(`{"watchers":[]}`), []byte(emptyLock))
	if err != nil || empty.Watchers == nil || empty.Locks == nil || empty.ExclusiveOwner() != nil {
		t.Fatalf("empty = %+v, %v", empty, err)
	}
	for _, bad := range [][2]string{
		{`{}`, emptyLock},
		{watcher, `null`},
		{`{"watchers":[{"address":"","client":1}]}`, emptyLock},
		{watcher, `{"name":"rbd_lock","type":"exclusive","lockers":[]}`},
		{watcher, `{"name":"rbd_lock","type":"shared","tag":"","lockers":[{"name":"client.1"}]}`},
		{watcher, `{"name":"rbd_lock","type":"unexpected","tag":"","lockers":[]}`},
	} {
		if _, err := parseImageClients([]byte(bad[0]), []byte(bad[1])); err == nil {
			t.Fatalf("%q was accepted", bad)
		}
	}
}

func TestImageLockHeader(t *testing.T) {
	for info, want := range map[string]string{
		`{"format":1}`:            "disk.rbd",
		`{"format":2,"id":"abc"}`: "rbd_header.abc",
		`{"format":2}`:            "",
		`{}`:                      "",
	} {
		got, err := imageLockHeader([]byte(info), "disk")
		if got != want || (err != nil) != (want == "") {
			t.Fatalf("%s: got %q, %v", info, got, err)
		}
	}
}

func TestParseRBDImageClientsRefusesIncompleteOrAmbiguousIdentity(t *testing.T) {
	const emptyLock = `{"name":"rbd_lock","type":"none","tag":"","lockers":[]}`
	const ownedLock = `{"name":"rbd_lock","type":"exclusive","tag":"internal","lockers":[{"cookie":"auto 92","name":"client.4204","addr":"10.0.0.1:0/2"}]}`
	for name, docs := range map[string][2]string{
		"missing cookie":          {`{"watchers":[{"address":"10.0.0.1:0/2","client":1}]}`, emptyLock},
		"null cookie":             {`{"watchers":[{"address":"10.0.0.1:0/2","client":1,"cookie":null}]}`, emptyLock},
		"missing client":          {`{"watchers":[{"address":"10.0.0.1:0/2","cookie":7}]}`, emptyLock},
		"duplicate client":        {`{"watchers":[{"address":"10.0.0.1:0/2","client":1,"client":2,"cookie":7}]}`, emptyLock},
		"noncanonical watchers":   {`{"WATCHERS":[{"address":"10.0.0.1:0/2","client":1,"cookie":7}]}`, emptyLock},
		"duplicate lock cookie":   {`{"watchers":[]}`, `{"name":"rbd_lock","type":"exclusive","tag":"internal","lockers":[{"cookie":"auto 1","cookie":"auto 92","name":"client.4204","addr":"10.0.0.1:0/2"}]}`},
		"noncanonical lock owner": {`{"watchers":[]}`, `{"name":"rbd_lock","type":"exclusive","tag":"internal","lockers":[{"cookie":"auto 92","NAME":"client.4204","addr":"10.0.0.1:0/2"}]}`},
		"null lock tag":           {`{"watchers":[]}`, `{"name":"rbd_lock","type":"none","tag":null,"lockers":[]}`},
	} {
		if status, err := parseImageClients([]byte(docs[0]), []byte(docs[1])); err == nil {
			t.Errorf("%s: accepted as %+v", name, status)
		}
	}
	for name, docs := range map[string][2]string{
		"present zero cookie": {`{"watchers":[{"address":"10.0.0.1:0/2","client":1,"cookie":0}]}`, emptyLock},
		"future fields":       {`{"watchers":[{"address":"10.0.0.1:0/2","client":1,"cookie":0,"future":null}],"future":{"x":1}}`, `{"name":"rbd_lock","type":"none","tag":"","lockers":[],"future":null}`},
	} {
		status, err := parseImageClients([]byte(docs[0]), []byte(docs[1]))
		if err != nil || !slices.Equal(status.Watchers, []ImageWatcher{{Address: "10.0.0.1:0/2", ClientID: 1, Cookie: 0}}) || len(status.Locks) != 0 {
			t.Fatalf("%s: status = %+v, err = %v", name, status, err)
		}
	}
	status, err := parseImageClients([]byte(`{"watchers":[]}`), []byte(`{"name":"rbd_lock","type":"exclusive","tag":"internal","lockers":[{"cookie":"auto 92","name":"client.4204","addr":"10.0.0.1:0/2","expiration":"0.000000"}]}`))
	if err != nil || status.ExclusiveOwner() == nil || status.ExclusiveOwner().ID != "auto 92" {
		t.Fatalf("lock with a future locker field: %+v, %v", status, err)
	}
	if _, err := parseImageClients([]byte(`{"watchers":[]}`), []byte(ownedLock)); err != nil {
		t.Fatal(err)
	}
}

func TestImageLockHeaderRefusesAmbiguousIdentity(t *testing.T) {
	for _, info := range []string{
		`{"format":2,"id":"old","id":"new"}`,
		`{"FORMAT":2,"ID":"new"}`,
		`{"format":2,"id":null}`,
		`{"format":2,"format":1,"id":"abc"}`,
	} {
		if got, err := imageLockHeader([]byte(info), "disk"); err == nil {
			t.Errorf("%s: accepted as %q", info, got)
		}
	}
	for info, want := range map[string]string{
		`{"name":"disk","format":1,"block_name_prefix":"rb.0.1"}`:                "disk.rbd",
		`{"name":"disk","format":2,"id":"abc","features":["layering"],"x":null}`: "rbd_header.abc",
	} {
		if got, err := imageLockHeader([]byte(info), "disk"); err != nil || got != want {
			t.Fatalf("%s: got %q, %v", info, got, err)
		}
	}
}

func TestRBDImageClientsRefusesInvalidNamesBeforeCommands(t *testing.T) {
	// An empty Container has no control CLI, so any command attempt would fail
	// with a different error than the name validation checked here.
	cluster := testhelper.TestCluster(nil, testhelper.TestConfig{})
	for _, args := range [][3]string{{"", "", "disk"}, {"data", "bad ns", "disk"}, {"data", "", "a/b"}} {
		if _, err := ImageClients(t.Context(), cluster, args[0], args[1], args[2]); err == nil || !strings.Contains(err.Error(), "name must use") {
			t.Fatalf("%q: error=%v", args, err)
		}
	}
	if _, err := ImageClients(t.Context(), nil, "data", "", "disk"); err == nil {
		t.Fatal("nil cluster was accepted")
	}
}

// parseImageClients parses the two documents of a status as imageClients
// does.
func parseImageClients(watcherData, lockData []byte) (*ImageClientStatus, error) {
	watchers, err := parseImageWatchers(watcherData)
	if err != nil {
		return nil, err
	}
	locks, err := parseImageLocks(lockData)
	if err != nil {
		return nil, err
	}
	return &ImageClientStatus{Watchers: watchers, Locks: locks}, nil
}

func imageLockHeader(data []byte, image string) (string, error) {
	_, header, err := imageHeader(data, image)
	return header, err
}

// TestRBDImageClientsBindsTheImageID reads the image ID around the watchers,
// refuses a name that changed images meanwhile, and keeps the ID and the
// watchers when the later lock read fails.
func TestRBDImageClientsBindsTheImageID(t *testing.T) {
	control := newRBDTestControl()
	control.watchers = `{"watchers":[{"address":"10.0.0.1:0/2","client":4204,"cookie":92}]}`
	status, err := imageClients(t.Context(), rbdTestCluster(control), "images", "", "disk")
	if err != nil || status.ImageID != "abc" || len(status.Watchers) != 1 || status.Locks == nil {
		t.Fatalf("status = %+v, %v", status, err)
	}
	control.fail = "rados --pool images --format json lock info rbd_header.abc rbd_lock"
	status, err = imageClients(t.Context(), rbdTestCluster(control), "images", "", "disk")
	if err == nil || status == nil || status.ImageID != "abc" || len(status.Watchers) != 1 || status.Locks != nil {
		t.Fatalf("a failed lock read: %+v, %v", status, err)
	}
	control.fail = ""
	control.imageIDs = []string{"abc", "def"}
	status, err = imageClients(t.Context(), rbdTestCluster(control), "images", "", "disk")
	if err == nil || status != nil || !strings.Contains(err.Error(), "changed from header rbd_header.abc to rbd_header.def") {
		t.Fatalf("a replaced image: %+v, %v", status, err)
	}
	control.imageIDs = nil
	control.fail = "rbd status --pool images --image disk --format json"
	if status, err = imageClients(t.Context(), rbdTestCluster(control), "images", "", "disk"); err == nil || status != nil {
		t.Fatalf("a failed watcher read: %+v, %v", status, err)
	}
}
