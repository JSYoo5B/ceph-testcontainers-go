package override

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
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
	individualFSID        = "ff21315a-943a-4cca-a413-51a3cbcbb2c3"
	individualUUID        = "eb5e121e-afe6-4b42-8baa-c55dfc083439"
	individualReplacement = "0c0b0c9e-6a3f-4f6b-9d5e-0f6a0c8a7b11"
)

// individualFixture is a control container that answers for the explicit noout
// bit of osd.0.
type individualFixture struct {
	testcontainers.Container
	uuid      string
	noout     bool
	mutations []string
	failDump  bool
	// fail is the command that exits 1, "add-noout" or "rm-noout"; failApplied
	// says whether the monitors kept its change. ignore drops the change of a
	// command that succeeds.
	fail                string
	failApplied, ignore bool
}

func newIndividualFixture(t *testing.T) (*ceph.Container, *individualFixture) {
	t.Helper()
	f := &individualFixture{uuid: individualUUID}
	c := testhelper.TestCluster(f, testhelper.TestConfig{StartupTimeout: time.Second, OSDs: 1})
	testhelper.TestSetConfig(c, []byte("[global]\nfsid = "+individualFSID+"\nmon_host = mon\n"))
	testhelper.TestSetKeyring(c, []byte("confirmed"))
	testhelper.TestIdentifyOSD(c, 0, individualUUID)
	return c, f
}

func (f *individualFixture) Exec(_ context.Context, argv []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	args := argv[3:]
	switch {
	case slices.Equal(args, []string{"osd", "dump", "--format", "json"}):
		if f.failDump {
			return clustertest.Reply(argv, 2, []byte("injected read failure"))
		}
		state := []string{"exists", "up"}
		if f.noout {
			state = append(state, "noout")
		}
		dump, _ := json.Marshal(map[string]any{"epoch": 1, "fsid": individualFSID, "flags": "",
			"osds": []any{map[string]any{"osd": 0, "up": 1, "in": 1, "weight": 1, "uuid": f.uuid, "state": state}}})
		return clustertest.Reply(argv, 0, dump)
	case len(args) == 3 && args[0] == "osd" && (args[1] == "add-noout" || args[1] == "rm-noout") && args[2] == "osd.0":
		f.mutations = append(f.mutations, args[1])
		failed := f.fail == args[1]
		if !f.ignore && (!failed || f.failApplied) {
			f.noout = args[1] == "add-noout"
		}
		if failed {
			return clustertest.Reply(argv, 1, []byte("Error EINVAL: injected native failure"))
		}
		return clustertest.Reply(argv, 0, nil)
	}
	return 0, nil, fmt.Errorf("unexpected command %v", args)
}

func TestIndividualNoOutReadFailureBeforeTheWriteChangesNothing(t *testing.T) {
	for name, edit := range map[string]func(*individualFixture){
		"failed read":  func(f *individualFixture) { f.failDump = true },
		"replaced OSD": func(f *individualFixture) { f.uuid = individualReplacement },
	} {
		t.Run(name, func(t *testing.T) {
			c, f := newIndividualFixture(t)
			edit(f)
			change, err := SetIndividualOSDNoOut(t.Context(), c, 0)
			if err == nil || len(f.mutations) != 0 || len(heldOSDFlags(c)) != 0 {
				t.Fatalf("ran %v and holds %v: %v", f.mutations, heldOSDFlags(c), err)
			}
			if err := change.Restore(t.Context()); err != nil {
				t.Fatalf("the not-applied handle owns something: %v", err)
			}
		})
	}
}

func TestIndividualNoOutFailedWriteStaysRestorable(t *testing.T) {
	for name, applied := range map[string]bool{"refused": false, "applied with a failure reply": true} {
		t.Run(name, func(t *testing.T) {
			c, f := newIndividualFixture(t)
			f.fail, f.failApplied = "add-noout", applied
			change, err := SetIndividualOSDNoOut(t.Context(), c, 0)
			if !errors.Is(err, ceph.ErrNativeFailure) || f.noout != applied || len(heldOSDFlags(c)) != 1 {
				t.Fatalf("noout %t, held %v: %v", f.noout, heldOSDFlags(c), err)
			}
			want := []string{"add-noout"}
			if applied {
				want = append(want, "rm-noout")
			}
			if err := change.Restore(t.Context()); err != nil || f.noout || !slices.Equal(f.mutations, want) || len(heldOSDFlags(c)) != 0 {
				t.Fatalf("Restore ran %v, want %v: %v", f.mutations, want, err)
			}
		})
	}
}

func TestIndividualNoOutReportsAWriteWithoutEffect(t *testing.T) {
	c, f := newIndividualFixture(t)
	f.ignore = true
	change, err := SetIndividualOSDNoOut(t.Context(), c, 0)
	if err == nil || !strings.Contains(err.Error(), "readback differs") {
		t.Fatalf("a write without effect: %v", err)
	}
	if err := change.Restore(t.Context()); err != nil || len(f.mutations) != 1 {
		t.Fatalf("Restore ran %v: %v", f.mutations, err)
	}
}

func TestIndividualNoOutRestoreFailuresKeepTheBit(t *testing.T) {
	for _, tc := range []struct {
		name      string
		set, mend func(*ceph.Container, *individualFixture)
		want      string
	}{
		{"failed read", func(_ *ceph.Container, f *individualFixture) { f.failDump = true },
			func(_ *ceph.Container, f *individualFixture) { f.failDump = false }, "osd dump"},
		{"refused write", func(_ *ceph.Container, f *individualFixture) { f.fail = "rm-noout" },
			func(_ *ceph.Container, f *individualFixture) { f.fail = "" }, "native"},
		// The cluster owns a new OSD with the same ID, so that only the handle
		// can tell that it is not the one it changed.
		{"replaced OSD", func(c *ceph.Container, f *individualFixture) {
			f.uuid = individualReplacement
			testhelper.TestIdentifyOSD(c, 0, individualReplacement)
		}, func(c *ceph.Container, f *individualFixture) {
			f.uuid = individualUUID
			testhelper.TestIdentifyOSD(c, 0, individualUUID)
		}, "individual noout target changed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, f := newIndividualFixture(t)
			change, err := SetIndividualOSDNoOut(t.Context(), c, 0)
			if err != nil {
				t.Fatal(err)
			}
			tc.set(c, f)
			if err := change.Restore(t.Context()); err == nil || !strings.Contains(err.Error(), tc.want) || !f.noout || len(heldOSDFlags(c)) != 1 {
				t.Fatalf("noout %t, held %v: %v, want %q", f.noout, heldOSDFlags(c), err, tc.want)
			}
			tc.mend(c, f)
			if err := change.Restore(t.Context()); err != nil || f.noout || len(heldOSDFlags(c)) != 0 {
				t.Fatalf("retry left noout %t: %v", f.noout, err)
			}
		})
	}
}
