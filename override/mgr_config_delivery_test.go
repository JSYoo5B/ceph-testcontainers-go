package override

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// runningManager is the container of a live MGR.
type runningManager struct{ testcontainers.Container }

func (runningManager) GetContainerID() string { return "manager" }

func (runningManager) State(context.Context) (*container.State, error) {
	return &container.State{Running: true}, nil
}

// deliveryFixture is the configuration database of configFixture with MGRs
// that hold each stored value at once. It can fail the steps of one marker.
type deliveryFixture struct {
	configFixture
	// fail is the marker command that exits 1, such as "set mgr.a"; failApplied
	// says whether the monitors kept its change.
	fail        string
	failApplied bool
	// normalizedMarker replaces the marker of mgr.a that the monitors store.
	normalizedMarker string
	// loseProbe drops the connection of an admin socket read, and refuseCancel
	// leaves it unknown whether that read ended.
	loseProbe, refuseCancel bool
	probes                  []string
	// published are the markers in the order of their writes.
	published []string
}

func (f *deliveryFixture) Exec(ctx context.Context, argv []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if argv[0] == "python3" && argv[2] == supervised.CancelScript {
		if f.refuseCancel {
			return 0, nil, errors.New("canceler unavailable")
		}
		return 0, strings.NewReader(""), nil
	}
	if at := slices.Index(argv, "--admin-daemon"); at >= 0 {
		if f.loseProbe {
			return 0, nil, errors.New("connection lost")
		}
		daemon := strings.TrimSuffix(argv[at+1][strings.LastIndex(argv[at+1], "ceph-")+len("ceph-"):], ".asok")
		f.probes = append(f.probes, daemon)
		report, _ := json.Marshal(map[string]any{"diff": map[string]any{mgrConfigDeliveryOption: map[string]any{"mon": json.Number(f.markers()[daemon])}}})
		return 0, strings.NewReader(string(clustertest.QuorumEnvelope(report, nil, 0, false, false))), nil
	}
	if args := argv[3:]; len(args) >= 4 && args[3] == mgrConfigDeliveryOption {
		if args[1] == "set" {
			f.published = append(f.published, args[2]+"="+args[4])
			if args[2] == "mgr.a" && f.normalizedMarker != "" {
				argv = slices.Clone(argv)
				argv[7] = f.normalizedMarker
			}
		}
		if f.fail == args[1]+" "+args[2] {
			if f.failApplied {
				if _, _, err := f.configFixture.Exec(ctx, argv, opts...); err != nil {
					return 0, nil, err
				}
			}
			return clustertest.Reply(argv, 1, []byte("Error EINVAL: injected native failure"))
		}
	}
	return f.configFixture.Exec(ctx, argv, opts...)
}

// State answers the check whether the control container of a lost command still runs.
func (f *deliveryFixture) State(context.Context) (*container.State, error) {
	return &container.State{Running: true}, nil
}

// markers are the stored markers by section.
func (f *deliveryFixture) markers() map[string]string {
	result := map[string]string{}
	for _, entry := range f.entries {
		if entry.Name == mgrConfigDeliveryOption {
			result[entry.Section] = entry.Value
		}
	}
	return result
}

var deliveryOption = ceph.ConfigSetting{Section: "mgr", Name: "mgr/balancer/mode", Value: "none"}

// deliveryOverride applies an MGR module option on a cluster with the MGRs a
// and b. Its Restore then publishes one marker for each.
func deliveryOverride(t *testing.T, entries ...ceph.ConfigEntry) (*deliveryFixture, *ceph.Container, *ConfigHandle) {
	t.Helper()
	f := &deliveryFixture{configFixture: configFixture{entries: entries}}
	c := testhelper.TestCluster(f, testhelper.TestConfig{StartupTimeout: 5 * time.Second,
		Managers: map[string]testcontainers.Container{"a": runningManager{}, "b": runningManager{}}})
	change, err := SetConfig(t.Context(), c, deliveryOption)
	if err != nil {
		t.Fatal(err)
	}
	if len(f.published) != 0 {
		t.Fatalf("the override published %v", f.published)
	}
	return f, c, change
}

// requireDelivered checks that nothing of the override or its markers is left.
func requireDelivered(t *testing.T, f *deliveryFixture, c *ceph.Container, change *ConfigHandle, want map[string]string) {
	t.Helper()
	if stored := findConfigEntry(f.entries, deliveryOption); stored != nil || !maps.Equal(f.markers(), want) || len(heldConfig(c)) != 0 {
		t.Fatalf("after Restore: option %+v, markers %v, held %v; want markers %v", stored, f.markers(), heldConfig(c), want)
	}
	calls := len(f.calls)
	if err := change.Restore(t.Context()); err != nil || len(f.calls) != calls {
		t.Fatalf("a completed Restore ran %d commands: %v", len(f.calls)-calls, err)
	}
}

func TestMGRDeliveryReachesEachManagerAndRestoresItsSetting(t *testing.T) {
	own := ceph.ConfigEntry{Section: "mgr.a", Name: mgrConfigDeliveryOption, Value: "4.25"}
	f, c, change := deliveryOverride(t, own)
	if err := change.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(f.probes, []string{"mgr.a", "mgr.b"}) || len(f.published) != 3 || f.published[1] != "mgr.a=4.25" {
		t.Fatalf("published %v and read %v; want each manager once and the setting of mgr.a again", f.published, f.probes)
	}
	requireDelivered(t, f, c, change, map[string]string{"mgr.a": "4.25"})
}

// A first Restore fails at one marker and keeps it, with the emptied option. The
// second Restore removes that marker and completes the delivery.
func TestMGRDeliveryFailureKeepsItsMarkerForTheNextRestore(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(*deliveryFixture)
		want string   // in the error
		kept []string // sections whose marker stays
	}{
		{"marker write refused", func(f *deliveryFixture) { f.fail = "set mgr.a" }, "native", nil},
		{"marker written with a failure reply", func(f *deliveryFixture) { f.fail, f.failApplied = "set mgr.a", true }, "native", []string{"mgr.a"}},
		{"marker changed during publication", func(f *deliveryFixture) { f.normalizedMarker = "9.5" }, "mgr.a configuration delivery marker changed during publication", []string{"mgr.a"}},
		{"marker of the second manager not removed", func(f *deliveryFixture) { f.fail = "rm mgr.b" }, "native", []string{"mgr.b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, c, change := deliveryOverride(t)
			tc.set(f)
			if err := change.Restore(t.Context()); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Restore: %v, want %q", err, tc.want)
			}
			if kept := slices.Sorted(maps.Keys(f.markers())); !slices.Equal(kept, tc.kept) {
				t.Fatalf("kept the markers of %v, want %v", kept, tc.kept)
			}
			if stored := findConfigEntry(f.entries, deliveryOption); stored == nil || stored.Value != "" || change.state.mgrDelivery == nil {
				t.Fatalf("the option is %+v and the handle holds the marker %v; want an empty option and a held marker", stored, change.state.mgrDelivery)
			}
			f.fail, f.normalizedMarker = "", ""
			if err := change.Restore(t.Context()); err != nil {
				t.Fatalf("second Restore: %v", err)
			}
			requireDelivered(t, f, c, change, nil)
		})
	}
}

func TestMGRDeliveryNamesAConflictingOverride(t *testing.T) {
	f, c, change := deliveryOverride(t)
	conflict, err := SetConfig(t.Context(), c, ceph.ConfigSetting{Section: "mgr.b", Name: mgrConfigDeliveryOption, Value: "3.5"})
	if err != nil {
		t.Fatal(err)
	}
	err = change.Restore(t.Context())
	if want := "set " + mgrConfigDeliveryOption + " in section mgr.b to confirm delivery: restore the existing configuration override first"; err == nil || err.Error() != want {
		t.Fatalf("Restore: %v, want %q", err, want)
	}
	if got := f.markers()["mgr.b"]; got != conflict.state.applied {
		t.Fatalf("the caller's override is now %q, want %q", got, conflict.state.applied)
	}
	if err := conflict.Restore(t.Context()); err != nil {
		t.Fatalf("Restore of the conflicting override: %v", err)
	}
	if err := change.Restore(t.Context()); err != nil {
		t.Fatalf("second Restore: %v", err)
	}
	requireDelivered(t, f, c, change, nil)
}

func TestMGRDeliveryKeepsAProbeThatCouldNotBeStopped(t *testing.T) {
	f, c, change := deliveryOverride(t)
	f.loseProbe, f.refuseCancel = true, true
	var unstopped *ceph.NativeCommandUnstoppedError
	for attempt := range 2 {
		if err := change.Restore(t.Context()); !errors.As(err, &unstopped) {
			t.Fatalf("attempt %d: %v, want the unstopped probe", attempt+1, err)
		}
		if change.state.mgrProbe == nil || len(f.published) != 1 || len(f.markers()) != 1 || f.markers()["mgr.a"] == "" {
			t.Fatalf("attempt %d: published %v and kept %v; want the first marker of mgr.a alone", attempt+1, f.published, f.markers())
		}
	}
	if testhelper.TestNativeCount(c) != 1 {
		t.Fatalf("%d commands are registered for cleanup, want the probe", testhelper.TestNativeCount(c))
	}
	f.loseProbe, f.refuseCancel = false, false
	if err := change.Restore(t.Context()); err != nil {
		t.Fatalf("Restore after the probe can be stopped: %v", err)
	}
	if testhelper.TestNativeCount(c) != 0 {
		t.Fatal("the stopped probe is still registered for cleanup")
	}
	requireDelivered(t, f, c, change, nil)
}

func TestMGRDeliverySkipsMarkerValuesInUse(t *testing.T) {
	next := mgrDeliverySequence.Load()
	used := map[string]string{}
	var entries []ceph.ConfigEntry
	for i := range uint64(3) {
		value := fmt.Sprintf("%.6f", float64(10_000_000+(mgrDeliveryStart+next+1+i)%80_000_000)/1_000_000)
		section := fmt.Sprintf("osd.%d", i)
		used[section] = value
		entries = append(entries, ceph.ConfigEntry{Section: section, Name: mgrConfigDeliveryOption, Value: value})
	}
	f, c, change := deliveryOverride(t, entries...)
	if err := change.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(f.published) != 2 || mgrDeliverySequence.Load() != next+5 {
		t.Fatalf("published %v after %d values; want two markers after the three in use", f.published, mgrDeliverySequence.Load()-next)
	}
	for _, marker := range f.published {
		if _, value, _ := strings.Cut(marker, "="); slices.Contains(slices.Collect(maps.Values(used)), value) {
			t.Fatalf("published %s, which another section uses", marker)
		}
	}
	requireDelivered(t, f, c, change, used)
}

func TestMGRDeliveryMarkersAreNeverReused(t *testing.T) {
	sequence := mgrDeliverySequence.Load()
	t.Cleanup(func() { mgrDeliverySequence.Store(sequence) })
	mgrDeliverySequence.Store(80_000_000 - 1)
	if value, err := nextMGRDeliveryValue(nil); err != nil || value < 10 || value >= 90 {
		t.Fatalf("last marker %f: %v", value, err)
	}
	if _, err := nextMGRDeliveryValue(nil); err == nil || !strings.Contains(err.Error(), "exhausted") {
		t.Fatalf("a marker after the last one: %v", err)
	}
}
