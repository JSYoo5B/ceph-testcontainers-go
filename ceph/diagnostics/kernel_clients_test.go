package diagnostics

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/kernelmount"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/session"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/hookreg"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelowner"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
	"github.com/testcontainers/testcontainers-go"
)

// This file checks CollectKernelClients against a small model of the engine:
// owner records with their kernel state, helper containers, image clients and
// MDS sessions. The replies follow owner.py's observe command and the public
// observation types; nothing here shows native kernel, Docker or Ceph
// behaviour.

const (
	mapRecord   = "11111111-1111-4111-8111-111111111111"
	mountRecord = "22222222-2222-4222-8222-222222222222"
	otherRecord = "33333333-3333-4333-8333-333333333333"
	fsid        = "44444444-4444-4444-8444-444444444444"
)

// kernelHelperFake is a helper container handle; only its ID is used.
type kernelHelperFake struct {
	testcontainers.Container
	id string
}

func (h kernelHelperFake) GetContainerID() string { return h.id }

// kernelEngineFake models the engine: the Docker state of each helper, the
// observe reply of each record, the inventory, the image clients and the
// sessions. A source fails when its error is set. calls records every read.
type kernelEngineFake struct {
	helpers      map[string]helperState
	replies      map[string]string
	observeErr   map[string]error
	inventory    *kernelclient.Inventory
	inspectErr   error
	clients      *rbd.ImageClientStatus
	clientsErr   error
	sessionList  []session.Session
	sessionsErr  error
	secretValues []string
	fsidValue    string
	engineInfo   KernelEngine
	block        bool
	calls        []string
}

func (f *kernelEngineFake) wait(ctx context.Context) error {
	if f.block {
		<-ctx.Done()
		return ctx.Err()
	}
	return nil
}

func (f *kernelEngineFake) secrets(context.Context) ([]string, error) {
	f.calls = append(f.calls, "secrets")
	return f.secretValues, nil
}

func (f *kernelEngineFake) engine(context.Context) (KernelEngine, error) {
	f.calls = append(f.calls, "engine")
	return f.engineInfo, nil
}

func (f *kernelEngineFake) clusterFSID(context.Context) (string, error) {
	f.calls = append(f.calls, "fsid")
	if f.fsidValue == "" {
		return "", errors.New("ceph fsid failed")
	}
	return f.fsidValue, nil
}

func (f *kernelEngineFake) inspect(ctx context.Context, image string) (*kernelclient.Inventory, error) {
	f.calls = append(f.calls, "inspect "+image)
	if err := f.wait(ctx); err != nil {
		return nil, err
	}
	return f.inventory, f.inspectErr
}

func (f *kernelEngineFake) helper(_ context.Context, id string) (helperState, error) {
	f.calls = append(f.calls, "helper "+id)
	return f.helpers[id], nil
}

func (f *kernelEngineFake) observe(ctx context.Context, _ testcontainers.Container, record string, _ time.Duration) (kernelowner.Reply, error) {
	f.calls = append(f.calls, "observe "+record)
	if err := f.wait(ctx); err != nil {
		return kernelowner.Reply{}, err
	}
	if err := f.observeErr[record]; err != nil {
		return kernelowner.Reply{}, err
	}
	raw := f.replies[record]
	var reply kernelowner.Reply
	if err := json.Unmarshal([]byte(raw), &reply); err != nil {
		return kernelowner.Reply{}, err
	}
	reply.Raw = json.RawMessage(raw)
	return reply, nil
}

func (f *kernelEngineFake) imageClients(_ context.Context, pool, namespace, image string) (*rbd.ImageClientStatus, error) {
	f.calls = append(f.calls, "clients "+pool+"/"+namespace+"/"+image)
	return f.clients, f.clientsErr
}

func (f *kernelEngineFake) sessions(_ context.Context, name string) ([]session.Session, error) {
	f.calls = append(f.calls, "sessions "+name)
	return f.sessionList, f.sessionsErr
}

var (
	recordedDevice = kernelclient.RBDMapping{Device: "0", Path: "/dev/rbd0", ClusterFSID: fsid, Pool: "krbd", Image: "volume", ImageID: "abc1",
		Snapshot: "-", SnapshotID: "18446744073709551614", ClientID: "client4235", Major: 251, Minor: 0, SizeBytes: 64 << 20}
	recordedMount = kernelclient.CephFSMount{MountPoint: "/run/ctg-kernel-clients/mounts/" + mountRecord, MountID: "812", SuperblockDevice: "0:91",
		Type: "ceph", Source: "10.0.0.2:3300:/volumes/_nogroup/v", Options: "rw,name=writer,secret=AQBsynthetickey==,fsid=" + fsid + ",mds_namespace=cephfs",
		Hostname: "ctg-kmount-22222222", SessionID: 4301}
)

func mappingRecordJSON(phase string) string {
	native, _ := json.Marshal(kernelowner.Mapping(recordedDevice))
	if phase != "confirmed" {
		native = []byte("{}")
	}
	return fmt.Sprintf(`{"id":%q,"kind":"krbd","phase":%q,"boot":"boot-1","spec":{"fsid":%q,"user":"kernel-rbd","pool":"krbd","image":"volume","image_id":"abc1"},"native":%s}`,
		mapRecord, phase, fsid, native)
}

func mountRecordJSON() string {
	native, _ := json.Marshal(kernelowner.CephFSMount(recordedMount))
	return fmt.Sprintf(`{"id":%q,"kind":"cephfs","phase":"confirmed","boot":"boot-1","spec":{"fsid":%q,"user":"writer","filesystem":"cephfs","root":"/volumes/_nogroup/v","hostname":"ctg-kmount-22222222"},"native":%s}`,
		mountRecord, fsid, native)
}

func presentEngine() *kernelEngineFake {
	device, _ := json.Marshal(kernelowner.Mapping(recordedDevice))
	// A read-only mount of a writable superblock.
	mount, _ := json.Marshal(map[string]any{"mount_id": "812", "dev": "0:91", "root": "/volumes/_nogroup/v", "point": recordedMount.MountPoint,
		"fstype": "ceph", "source": recordedMount.Source, "options": "rw,name=writer,fsid=" + fsid, "read_only": true})
	return &kernelEngineFake{
		helpers: map[string]helperState{
			"helper-map":   {exists: true, running: true, status: "running", label: mapRecord},
			"helper-mount": {exists: true, running: true, status: "running", label: mountRecord},
		},
		replies: map[string]string{
			mapRecord: fmt.Sprintf(`{"status":"ok","state":"present","current":%s,"record":%s}`, device, mappingRecordJSON("confirmed")),
			mountRecord: fmt.Sprintf(`{"status":"ok","state":"present","current":%s,"holders":[{"namespace":"mnt:[4026532901]","pid":4711,"command":"sh","container":"consumer-1","points":["/data","/home/someone/private"]}],"record":%s}`,
				mount, mountRecordJSON()),
		},
		observeErr: map[string]error{},
		clients: &rbd.ImageClientStatus{
			ImageID:  "abc1",
			Watchers: []rbd.ImageWatcher{{Address: "10.0.0.9:0/1", ClientID: 4235, Cookie: 18446462598732840961}, {Address: "10.0.0.7:0/2", ClientID: 5000, Cookie: 7}},
			Locks:    []rbd.ImageLock{{ID: "auto 18446462598732840961", Locker: "client.4235", Address: "10.0.0.9:0/1", Managed: true}},
		},
		sessionList: []session.Session{{Rank: 0, ID: 4301, Address: "10.0.0.9:0/3", State: "open", EntityID: "writer", Hostname: "ctg-kmount-22222222", Root: "/volumes/_nogroup/v"},
			{Rank: 0, ID: 4400, State: "open", EntityID: "admin", Hostname: "unrelated"}},
		fsidValue:  fsid,
		engineInfo: KernelEngine{KernelVersion: "6.8.0-test", Architecture: "x86_64", ServerVersion: "29.0.0"},
	}
}

func liveTargets() []KernelClientTarget {
	return []KernelClientTarget{
		{Name: "volume", RBDMapping: &krbd.Container{Container: kernelHelperFake{id: "helper-map"}, RecordID: mapRecord, Device: recordedDevice}},
		{Name: "tree", CephFSMount: &kernelmount.Container{Container: kernelHelperFake{id: "helper-mount"}, RecordID: mountRecord, Mount: recordedMount}},
	}
}

func collectWith(t *testing.T, fake *kernelEngineFake, targets []KernelClientTarget, config KernelClientConfig) (*KernelClientReport, error) {
	t.Helper()
	config, err := normalizeKernelClientConfig(config, len(targets))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), config.Timeout)
	defer cancel()
	return collectKernelClients(ctx, config, targets, fake)
}

func observation(t *testing.T, e KernelClientEvidence, source string) KernelObservation {
	t.Helper()
	for _, o := range e.Observations {
		if o.Source == source {
			return o
		}
	}
	t.Fatalf("target %s has no %s observation: %+v", e.Name, source, e.Observations)
	return KernelObservation{}
}

func TestCollectKernelClientsCorrelatesOwnedResources(t *testing.T) {
	fake := presentEngine()
	report, err := collectWith(t, fake, liveTargets(), KernelClientConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if !report.Complete || report.ClusterFSID != fsid || report.Engine.KernelVersion != "6.8.0-test" {
		t.Fatalf("report = %+v", report)
	}
	mapping, mount := report.Targets[0], report.Targets[1]
	if mapping.State != KernelClientPresent || mapping.Kind != kernelclient.KindRBDMapping || mapping.CurrentRBDMapping == nil ||
		mapping.CurrentRBDMapping.ClientID != "client4235" || mapping.Request == nil || mapping.Request.ImageID != "abc1" || mapping.Phase != "confirmed" {
		t.Fatalf("mapping = %+v", mapping)
	}
	if len(mapping.Watchers) != 1 || mapping.Watchers[0].ClientID != 4235 || mapping.OtherWatchers != 1 || len(mapping.Locks) != 1 || !mapping.Locks[0].Managed {
		t.Fatalf("mapping clients = %+v %+v other %d", mapping.Watchers, mapping.Locks, mapping.OtherWatchers)
	}
	if mount.State != KernelClientPresent || mount.CurrentCephFSMount == nil || mount.CurrentCephFSMount.SuperblockDevice != "0:91" || mount.RecordedCephFSMount.SessionID != 4301 ||
		mount.Request.Root != "/volumes/_nogroup/v" || !mount.CurrentCephFSMount.ReadOnly || mount.RecordedCephFSMount.ReadOnly {
		t.Fatalf("mount = %+v", mount)
	}
	if len(mount.Sessions) != 1 || mount.Sessions[0].ID != 4301 || mount.OtherSessions != 1 {
		t.Fatalf("mount sessions = %+v other %d", mount.Sessions, mount.OtherSessions)
	}
	if len(mount.Holders) != 1 || mount.Holders[0].ContainerID != "consumer-1" || mount.Holders[0].MountPointCount != 2 {
		t.Fatalf("holders = %+v", mount.Holders)
	}
	// Only reads, in the documented order.
	want := []string{"secrets", "engine", "fsid", "helper helper-map", "observe " + mapRecord, "clients krbd//volume",
		"helper helper-mount", "observe " + mountRecord, "sessions cephfs"}
	if strings.Join(fake.calls, ",") != strings.Join(want, ",") {
		t.Fatalf("calls = %v, want %v", fake.calls, want)
	}
}

func TestCollectKernelClientsKeepsGapsOfUnavailableTargets(t *testing.T) {
	fake := presentEngine()
	fake.helpers["helper-map"] = helperState{}
	fake.helpers["helper-mount"] = helperState{exists: true, status: "exited", label: mountRecord}
	report, err := collectWith(t, fake, liveTargets(), KernelClientConfig{})
	if err == nil || report.Complete {
		t.Fatalf("an unavailable helper is a gap: complete %v, err %v", report.Complete, err)
	}
	for _, target := range report.Targets {
		if target.State != KernelClientUnknown || target.Complete {
			t.Fatalf("a target whose helper is gone is unknown, never absent or released: %+v", target)
		}
		if o := observation(t, target, kernelSourceHelper); o.Status != KernelUnavailable {
			t.Fatalf("helper observation = %+v", o)
		}
		if o := observation(t, target, kernelSourceRecord); o.Status != KernelUnavailable {
			t.Fatalf("record observation = %+v", o)
		}
	}
	// The mapping's clients are still read from the identity the fixture
	// confirmed, which names its cluster and image ID. The mount's handle
	// names neither its cluster nor its filesystem, so its sessions are not
	// read.
	if len(report.Targets[0].Watchers) != 1 || len(report.Targets[1].Sessions) != 0 ||
		observation(t, report.Targets[1], kernelSourceMDSSessions).Status != KernelUnavailable {
		t.Fatalf("server observations of unavailable helpers: %+v", report.Targets)
	}
	if strings.Contains(strings.Join(fake.calls, ","), "observe") {
		t.Fatalf("nothing is run in a helper that is gone or stopped: %v", fake.calls)
	}
	if !strings.Contains(err.Error(), "helper container was removed") || !strings.Contains(err.Error(), "exited, not running") {
		t.Fatalf("err = %v", err)
	}
}

func TestCollectKernelClientsReportsTheInspectionVerdict(t *testing.T) {
	fake := presentEngine()
	fake.helpers["helper-map"] = helperState{}
	fake.inventory = &kernelclient.Inventory{Boot: "boot-1", Resources: []kernelclient.Resource{
		{ID: mapRecord, Kind: kernelclient.KindRBDMapping, Phase: "confirmed", Outcome: kernelclient.OutcomeOrphaned, Detail: "the owner is gone and the mapping is present",
			Request: kernelclient.Request{ClusterFSID: fsid, Pool: "krbd", Image: "volume"}, RBDMapping: &recordedDevice},
		{ID: otherRecord, Kind: kernelclient.KindRBDMapping, Outcome: kernelclient.OutcomeOrphaned, Request: kernelclient.Request{Image: "unrelated"}},
	}}
	targets := append(liveTargets()[:1], KernelClientTarget{Name: "retired", RecordID: "55555555-5555-4555-8555-555555555555"})
	report, _ := collectWith(t, fake, targets, KernelClientConfig{InspectionImage: "example.invalid/client"})
	mapping, retired := report.Targets[0], report.Targets[1]
	if mapping.State != KernelClientUnknown || mapping.Verdict == nil || mapping.Verdict.Outcome != kernelclient.OutcomeOrphaned {
		t.Fatalf("a helper that is gone leaves the state unknown and the inspection's verdict: %+v", mapping)
	}
	if retired.State != KernelClientUnrecorded || retired.Verdict != nil || report.Engine.Boot != "boot-1" {
		t.Fatalf("a record the inspection did not find is unrecorded: %+v", retired)
	}
	data, _ := json.Marshal(report)
	if strings.Contains(string(data), otherRecord) || strings.Contains(string(data), "unrelated") {
		t.Fatalf("an unselected record is reported: %s", data)
	}
	// Without an inspection image, a record without a handle is a gap.
	report, err := collectWith(t, presentEngine(), targets[1:], KernelClientConfig{})
	if o := observation(t, report.Targets[0], kernelSourceInspection); o.Status != KernelUnavailable || err == nil || report.Targets[0].State != KernelClientUnknown {
		t.Fatalf("record without inspection: %+v %v", report.Targets[0], err)
	}
}

func TestCollectKernelClientsDistinguishesKernelStates(t *testing.T) {
	other := recordedDevice
	other.Image, other.ImageID, other.ClientID = "intruder", "ffff", "client9999"
	device, _ := json.Marshal(kernelowner.Mapping(other))
	for name, c := range map[string]struct {
		record, reply string
		state         KernelClientState
		status        KernelObservationStatus
		// recordError is part of the error of the owner record observation.
		recordError string
		// currentImage is the mapped image, when it is not the recorded one.
		currentImage string
	}{
		"replaced device": {record: mapRecord, reply: fmt.Sprintf(`{"status":"ok","state":"replaced","current":%s,"record":%s}`, device, mappingRecordJSON("confirmed")),
			state: KernelClientReplaced, status: KernelObserved, currentImage: "intruder"},
		"absent device":   {record: mapRecord, reply: fmt.Sprintf(`{"status":"ok","state":"absent","current":null,"record":%s}`, mappingRecordJSON("confirmed")), state: KernelClientAbsent, status: KernelObserved},
		"unconfirmed map": {record: mapRecord, reply: fmt.Sprintf(`{"status":"ok","state":"absent","current":null,"record":%s}`, mappingRecordJSON("intent")), state: KernelClientUnconfirmed, status: KernelObserved},
		"retired record":  {record: mapRecord, reply: `{"status":"ok","state":"absent"}`, state: KernelClientUnrecorded, status: KernelObserved},
		"undecodable identity": {record: mapRecord, reply: fmt.Sprintf(`{"status":"ok","state":"present","current":null,"record":%s}`,
			strings.Replace(mappingRecordJSON("confirmed"), `"major":251`, `"major":"251"`, 1)), state: KernelClientUnknown, status: KernelFailed},
		"undecodable current": {record: mountRecord, reply: fmt.Sprintf(`{"status":"ok","state":"present","current":{"mount_id":812},"record":%s}`, mountRecordJSON()),
			state: KernelClientPresent, status: KernelFailed},
		"unreadable": {record: mapRecord, reply: `{"status":"refused","kind":"environment","message":"the owner record cannot be read"}`, state: KernelClientUnknown, status: KernelFailed,
			recordError: "the owner record cannot be read"},
		"engine lock held": {record: mapRecord, reply: `{"status":"refused","kind":"pending","message":"another kernel client command holds the engine lock"}`, state: KernelClientPending, status: KernelFailed},
		"kernel unreadable": {record: mapRecord, reply: `{"status":"refused","kind":"environment","message":"kernel client state cannot be read"}`,
			state: KernelClientUnknown, status: KernelFailed},
		"covered mount": {record: mountRecord, reply: fmt.Sprintf(`{"status":"ok","state":"covered","current":{"mount_id":"812","dev":"0:91","point":"/run/ctg-kernel-clients/mounts/x","fstype":"ceph"},"record":%s}`,
			mountRecordJSON()), state: KernelClientCovered, status: KernelObserved},
		"displaced mount": {record: mountRecord, reply: fmt.Sprintf(`{"status":"ok","state":"displaced","current":{"mount_id":"812","dev":"0:91","point":"/elsewhere","fstype":"ceph"},"record":%s}`,
			mountRecordJSON()), state: KernelClientDisplaced, status: KernelObserved},
		"held mount": {record: mountRecord, reply: fmt.Sprintf(`{"status":"ok","state":"held","current":null,"holders":[{"namespace":"mnt:[1]","pid":1,"command":"sh","points":["/data"]}],"record":%s}`,
			mountRecordJSON()), state: KernelClientHeld, status: KernelObserved},
	} {
		t.Run(name, func(t *testing.T) {
			fake := presentEngine()
			fake.replies[c.record] = c.reply
			report, _ := collectWith(t, fake, liveTargets(), KernelClientConfig{})
			target := report.Targets[0]
			if c.record == mountRecord {
				target = report.Targets[1]
			}
			if target.State != c.state || observation(t, target, kernelSourceRecord).Status != c.status {
				t.Fatalf("state %s / %+v, want %s / %s", target.State, target.Observations, c.state, c.status)
			}
			if !strings.Contains(observation(t, target, kernelSourceRecord).Error, c.recordError) {
				t.Fatalf("an unreadable owner record is not reported as such: %+v", target.Observations)
			}
			if c.currentImage != "" && (target.CurrentRBDMapping == nil || target.CurrentRBDMapping.Image != c.currentImage || target.RecordedRBDMapping.Image != "volume") {
				t.Fatalf("a replaced device reports the current mapping apart from the recorded one: %+v", target)
			}
		})
	}
}

func TestCollectKernelClientsKeepsPartialServerObservations(t *testing.T) {
	fake := presentEngine()
	fake.clientsErr = errors.New("rbd status: connection refused")
	fake.sessionsErr = errors.New("rank 1: tell timed out")
	report, err := collectWith(t, fake, liveTargets(), KernelClientConfig{})
	if err == nil || report.Complete {
		t.Fatalf("partial server observation: complete %v err %v", report.Complete, err)
	}
	mapping, mount := report.Targets[0], report.Targets[1]
	if mapping.State != KernelClientPresent || observation(t, mapping, kernelSourceRBDClients).Status != KernelFailed || len(mapping.Watchers) != 1 {
		t.Fatalf("the watchers read before the failure are kept: %+v", mapping)
	}
	// Without the cluster's FSID, neither side is tied to the cluster.
	fake = presentEngine()
	fake.fsidValue = ""
	report, _ = collectWith(t, fake, liveTargets(), KernelClientConfig{})
	for i, source := range []string{kernelSourceRBDClients, kernelSourceMDSSessions} {
		if o := observation(t, report.Targets[i], source); o.Status != KernelUnavailable || len(report.Targets[i].Watchers)+len(report.Targets[i].Sessions) != 0 {
			t.Fatalf("without the FSID: %+v", report.Targets[i])
		}
	}
	if calls := strings.Join(fake.calls, ","); strings.Contains(calls, "clients") || strings.Contains(calls, "sessions") {
		t.Fatalf("server read without the FSID: %s", calls)
	}
	// A record without its filesystem does not read every session.
	fake = presentEngine()
	fake.replies[mountRecord] = strings.Replace(fake.replies[mountRecord], `"filesystem":"cephfs",`, "", 1)
	report, _ = collectWith(t, fake, liveTargets(), KernelClientConfig{})
	if o := observation(t, report.Targets[1], kernelSourceMDSSessions); o.Status != KernelUnavailable || strings.Contains(strings.Join(fake.calls, ","), "sessions") {
		t.Fatalf("without the filesystem: %+v %v", report.Targets[1], fake.calls)
	}
	// An image name that now names another image, or a mapping without its
	// image ID, does not report that image's clients.
	fake = presentEngine()
	fake.clients.ImageID = "fff9"
	report, _ = collectWith(t, fake, liveTargets(), KernelClientConfig{})
	if o := observation(t, report.Targets[0], kernelSourceRBDClients); o.Status != KernelUnavailable || len(report.Targets[0].Watchers) != 0 ||
		report.Targets[0].OtherWatchers != 0 || !strings.Contains(o.Error, "fff9") {
		t.Fatalf("a replaced image name: %+v", report.Targets[0])
	}
	fake = presentEngine()
	targets := liveTargets()
	targets[0].RBDMapping.Device.ImageID = ""
	fake.replies[mapRecord] = `{"status":"ok","state":"absent"}`
	report, _ = collectWith(t, fake, targets, KernelClientConfig{})
	if o := observation(t, report.Targets[0], kernelSourceRBDClients); o.Status != KernelUnavailable || strings.Contains(strings.Join(fake.calls, ","), "clients") {
		t.Fatalf("without the image ID: %+v %v", report.Targets[0], fake.calls)
	}
	if mount.State != KernelClientPresent || len(mount.Sessions) != 1 || observation(t, mount, kernelSourceMDSSessions).Status != KernelFailed {
		t.Fatalf("the sessions read before the failure are kept: %+v", mount)
	}
	// Another cluster's mapping is not tied to this cluster's clients.
	fake = presentEngine()
	fake.fsidValue = "66666666-6666-4666-8666-666666666666"
	report, _ = collectWith(t, fake, liveTargets(), KernelClientConfig{})
	if o := observation(t, report.Targets[0], kernelSourceRBDClients); o.Status != KernelUnavailable || len(report.Targets[0].Watchers) != 0 {
		t.Fatalf("foreign mapping = %+v", report.Targets[0])
	}
	if o := observation(t, report.Targets[1], kernelSourceMDSSessions); o.Status != KernelUnavailable {
		t.Fatalf("foreign mount = %+v", report.Targets[1])
	}
}

func TestCollectKernelClientsBoundsTimeAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fake := presentEngine()
		fake.block = true
		report, err := collectWith(t, fake, liveTargets(), KernelClientConfig{OperationTimeout: time.Second, InspectionImage: "example.invalid/client"})
		if err == nil || report == nil || report.Complete {
			t.Fatalf("a blocked observation: %v", err)
		}
		for _, target := range report.Targets {
			if o := observation(t, target, kernelSourceRecord); o.Status != KernelFailed || !strings.Contains(o.Error, "deadline") {
				t.Fatalf("record observation = %+v", o)
			}
			if target.State != KernelClientUnknown {
				t.Fatalf("a timed-out read concludes nothing: %+v", target)
			}
		}
		// A cancelled caller still gets the report with every gap.
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		config, _ := normalizeKernelClientConfig(KernelClientConfig{}, 2)
		report, err = collectKernelClients(ctx, config, liveTargets(), presentEngine())
		if !errors.Is(err, context.Canceled) || len(report.Targets) != 2 || report.Targets[0].Observations[0].Status != KernelFailed {
			t.Fatalf("cancelled: %v %+v", err, report)
		}
		// A command that could not be stopped may still run.
		fake = presentEngine()
		fake.observeErr[mapRecord] = &supervised.NotStoppedError{Marker: "m", Err: context.DeadlineExceeded}
		report, _ = collectWith(t, fake, liveTargets(), KernelClientConfig{})
		if o := observation(t, report.Targets[0], kernelSourceRecord); o.Status != KernelUnsettled {
			t.Fatalf("unsettled = %+v", o)
		}
	})
}

func TestCollectKernelClientsTruncates(t *testing.T) {
	fake := presentEngine()
	var holders []string
	for i := range 5 {
		holders = append(holders, fmt.Sprintf(`{"namespace":"mnt:[%d]","pid":%d,"command":"sh","points":["/data"]}`, i, i+10))
	}
	fake.replies[mountRecord] = fmt.Sprintf(`{"status":"ok","state":"present","current":null,"holders":[%s],"record":%s}`, strings.Join(holders, ","), mountRecordJSON())
	fake.clientsErr = errors.New(strings.Repeat("long native failure ", 20))
	report, _ := collectWith(t, fake, liveTargets(), KernelClientConfig{MaxItems: 2, MaxOutputBytes: 64})
	mount := report.Targets[1]
	if len(mount.Holders) != 2 || !observation(t, mount, kernelSourceRecord).Truncated || mount.Complete {
		t.Fatalf("holders = %d %+v", len(mount.Holders), mount.Observations)
	}
	if o := observation(t, report.Targets[0], kernelSourceRBDClients); len(o.Error) > 64 || !o.Truncated {
		t.Fatalf("error = %q", o.Error)
	}
	// Free text is cut at the limit; a structural value is never cut, only
	// omitted, and the gap names it on its target or on the report.
	fake = presentEngine()
	fake.engineInfo.KernelVersion = strings.Repeat("k", 100)
	fake.replies[mountRecord] = strings.Replace(fake.replies[mountRecord], `"command":"sh"`, `"command":"`+strings.Repeat("c", 100)+`"`, 1)
	report, _ = collectWith(t, fake, liveTargets(), KernelClientConfig{MaxOutputBytes: 64})
	mount = report.Targets[1]
	gap, ok := find(report.Observations, kernelSourceReport)
	if report.Engine.KernelVersion != "" || !ok || !gap.Truncated || !strings.Contains(gap.Error, "Engine.KernelVersion") || report.Complete ||
		len(mount.Holders[0].Command) != 64 || !observation(t, mount, kernelSourceTarget).Truncated || mount.Complete {
		t.Fatalf("texts beyond the limit: %+v", report)
	}
	if _, ok := find(report.Targets[0].Observations, kernelSourceTarget); ok {
		t.Fatalf("a target without a cut text is marked: %+v", report.Targets[0].Observations)
	}
	// At the smallest limit, enums stay whole and every structural value is
	// whole or omitted, never a fragment.
	report, _ = collectWith(t, presentEngine(), liveTargets(), KernelClientConfig{MaxOutputBytes: 1})
	for i, target := range report.Targets {
		if target.State != KernelClientPresent || target.Kind == "" || target.RecordID != "" || target.Request.ClusterFSID != "" ||
			observation(t, target, kernelSourceRecord).Status != KernelObserved || !observation(t, target, kernelSourceTarget).Truncated {
			t.Fatalf("target %d at a 1 byte limit: %+v", i, target)
		}
	}
	if report.ClusterFSID != "" || len(report.Targets[0].Watchers) != 1 || report.Targets[0].Watchers[0].Address != "" || report.Targets[0].Watchers[0].ClientID != 4235 {
		t.Fatalf("report at a 1 byte limit: %+v", report)
	}
}

func find(observations []KernelObservation, source string) (KernelObservation, bool) {
	for _, o := range observations {
		if o.Source == source {
			return o, true
		}
	}
	return KernelObservation{}, false
}

func TestCollectKernelClientsRedactsAndExcludesPrivateData(t *testing.T) {
	const secret, clusterKey = "synthetic-application-secret", "AQBclusterkeysynthetic=="
	fake := presentEngine()
	fake.secretValues = []string{clusterKey}
	fake.clientsErr = fmt.Errorf("rbd failed with %s and key=%s", secret, clusterKey)
	targets := liveTargets()
	targets[0].Name = "volume-" + secret
	report, err := collectWith(t, fake, targets, KernelClientConfig{RedactValues: []string{secret}})
	data, _ := json.Marshal(report)
	for _, private := range []string{secret, clusterKey, "AQBsynthetickey", "secret=", "/home/someone/private", "10.0.0.2:3300", "mds_namespace"} {
		if strings.Contains(string(data), private) || strings.Contains(err.Error(), private) {
			t.Fatalf("%q is in the report or error:\n%s\n%v", private, data, err)
		}
	}
	if !strings.Contains(string(data), "[REDACTED]") || report.Targets[1].RecordedCephFSMount.Hostname != "ctg-kmount-22222222" {
		t.Fatalf("redaction or correlation lost: %s", data)
	}
	// A structural value that holds a redacted value is omitted, not altered.
	report, _ = collectWith(t, presentEngine(), liveTargets(), KernelClientConfig{RedactValues: []string{"ctg-kmount-22222222"}})
	mount := report.Targets[1]
	if gap := observation(t, mount, kernelSourceTarget); mount.RecordedCephFSMount.Hostname != "" || mount.Sessions[0].Hostname != "" ||
		gap.Truncated || !strings.Contains(gap.Error, "RecordedCephFSMount.Hostname") || mount.Sessions[0].ID != 4301 {
		t.Fatalf("a redacted structural value: %+v", mount)
	}
}

func TestCollectKernelClientsRefusesInvalidTargetsOneByOne(t *testing.T) {
	live := liveTargets()
	targets := []KernelClientTarget{
		{Name: "none"},
		{Name: "both", RBDMapping: live[0].RBDMapping, CephFSMount: live[1].CephFSMount},
		{Name: "bad id", RecordID: "not-a-uuid"},
		{Name: "line\nbreak", RecordID: otherRecord},
		live[0],
		{Name: "again", RecordID: mapRecord},
	}
	report, err := collectWith(t, presentEngine(), targets, KernelClientConfig{})
	if err == nil || len(report.Targets) != 6 {
		t.Fatalf("report = %+v", report)
	}
	for i, target := range report.Targets {
		if i == 4 {
			if target.State != KernelClientPresent {
				t.Fatalf("a valid target among invalid ones: %+v", target)
			}
			continue
		}
		if o := observation(t, target, kernelSourceTarget); o.Status != KernelFailed {
			t.Fatalf("target %d = %+v", i, target)
		}
	}
	if strings.ContainsAny(report.Targets[3].Name, "\n") {
		t.Fatalf("an invalid name is reported: %q", report.Targets[3].Name)
	}
	// A refused target reports no record ID nor the identity of its handle.
	for i, target := range report.Targets {
		if i != 4 && (target.RecordID != "" || target.Kind != "" || target.RecordedRBDMapping != nil || target.RecordedCephFSMount != nil) {
			t.Fatalf("refused target %d reports %+v", i, target)
		}
	}
	report, _ = collectWith(t, presentEngine(), []KernelClientTarget{{RecordID: "private-label-" + strings.Repeat("x", 200)}}, KernelClientConfig{})
	if data, _ := json.Marshal(report); strings.Contains(string(data), "private-label") {
		t.Fatalf("a refused record ID is reported: %s", data)
	}
}

func TestCollectKernelClientsRefusesInvalidLimits(t *testing.T) {
	for name, config := range map[string]KernelClientConfig{
		"timeout":   {Timeout: 10 * time.Minute},
		"operation": {OperationTimeout: time.Millisecond},
		"items":     {MaxItems: 1000},
		"bytes":     {MaxOutputBytes: -1},
		"image":     {InspectionImage: "a\nb"},
		"values":    {RedactValues: []string{strings.Repeat("x", 5000)}},
	} {
		// CollectKernelClients refuses a nil cluster with the same error
		// class, so each limit is checked on its normalization alone.
		if _, err := normalizeKernelClientConfig(config, 0); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
	if _, err := CollectKernelClients(context.Background(), nil, nil, KernelClientConfig{}); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Errorf("nil cluster: err = %v", err)
	}
	if _, err := CollectKernelClients(context.Background(), &ceph.Container{}, make([]KernelClientTarget, 65), KernelClientConfig{}); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Errorf("65 targets: err = %v", err)
	}
}

func TestKernelRBDMountEvidence(t *testing.T) {
	mount := kernelclient.RBDMount{MountID: "881", MountPoint: kernelowner.MountDir + "/" + mapRecord, Device: "251:0", Type: "ext4", Source: recordedDevice.Path, UUID: otherRecord, Options: "private-options"}
	for _, tc := range []struct {
		name   string
		state  KernelClientState
		change func(*kernelowner.FSObservation)
		fail   bool
	}{
		{"present", KernelClientPresent, nil, false},
		{"covered", KernelClientCovered, nil, false},
		{"displaced", KernelClientDisplaced, func(o *kernelowner.FSObservation) { o.Current.MountPoint = "/private-path" }, false},
		{"held", KernelClientHeld, func(o *kernelowner.FSObservation) { o.Current = nil }, false},
		{"absent", KernelClientAbsent, func(o *kernelowner.FSObservation) { o.Current = nil; o.Holders = nil }, false},
		{"replaced", KernelClientReplaced, func(o *kernelowner.FSObservation) { o.Current = nil; o.Holders = nil }, false},
		{"missing current", KernelClientPresent, func(o *kernelowner.FSObservation) { o.Current = nil }, true},
		{"another device with same UUID", KernelClientPresent, func(o *kernelowner.FSObservation) { o.Current.Device = "251:1" }, true},
		{"changed type", KernelClientPresent, func(o *kernelowner.FSObservation) { o.Current.Type = "xfs" }, true},
		{"changed UUID", KernelClientPresent, func(o *kernelowner.FSObservation) { o.Current.UUID = mountRecord }, true},
		{"wrong mount ID", KernelClientPresent, func(o *kernelowner.FSObservation) { o.Current.MountID = "882" }, true},
		{"unknown", KernelClientUnknown, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := presentEngine()
			current := mount
			wire := kernelowner.RBDMount(current)
			o := kernelowner.FSObservation{State: string(tc.state), Current: &wire, Holders: []kernelowner.Holder{{ContainerID: "reader", MountPoints: []string{"/private-path"}}, {ContainerID: "extra"}}}
			if tc.change != nil {
				tc.change(&o)
			}
			observed, _ := json.Marshal(o)
			record, _ := json.Marshal(kernelowner.FSRecord{Phase: "confirmed", Native: kernelowner.RBDMount(mount)})
			f.replies[mapRecord] = strings.Replace(f.replies[mapRecord], `"record":{`, fmt.Sprintf(`"fs":%s,"record":{"fs":%s,`, observed, record), 1)
			targets := liveTargets()[:1]
			targets[0].RBDMapping.Mount = mount
			report, err := collectWith(t, f, targets, KernelClientConfig{MaxItems: 1, RedactValues: []string{otherRecord}})
			e := report.Targets[0]
			if (err != nil) != tc.fail || e.State != KernelClientPresent || e.RecordedRBDMount == nil || e.RecordedRBDMount.UUID != "" || e.RecordedCephFSMount != nil {
				t.Fatalf("mapping: %+v %v", e, err)
			}
			if tc.fail {
				if e.RBDMountState != KernelClientUnknown || e.CurrentRBDMount != nil || len(e.Holders) != 0 || e.Complete {
					t.Fatalf("unverified state: %+v", e)
				}
				return
			}
			if e.RBDMountState != tc.state || (e.CurrentRBDMount == nil) != (o.Current == nil) || e.CurrentRBDMount != nil && e.CurrentRBDMount.UUID != "" {
				t.Fatalf("mount state: %+v", e)
			}
			if len(o.Holders) > 0 && (len(e.Holders) != 1 || e.Holders[0].MountPointCount != 1 || !observation(t, e, kernelSourceRecord).Truncated || e.Complete) {
				t.Fatalf("holders: %+v", e)
			}
			data, _ := json.Marshal(report)
			for _, s := range []string{otherRecord, "private-path", "private-options", mount.MountPoint, "extra"} {
				if strings.Contains(string(data), s) {
					t.Fatalf("unexpected %q in %s", s, data)
				}
			}
		})
	}
}

func TestKernelRBDMountWithoutCurrentRead(t *testing.T) {
	mount := kernelclient.RBDMount{MountID: "881", MountPoint: kernelowner.MountDir + "/" + mapRecord, Device: "251:0", Type: "ext4", Source: recordedDevice.Path, UUID: otherRecord}
	f := presentEngine()
	f.observeErr[mapRecord] = context.DeadlineExceeded
	targets := liveTargets()[:1]
	targets[0].RBDMapping.Mount = mount
	report, err := collectWith(t, f, targets, KernelClientConfig{})
	if e := report.Targets[0]; err == nil || e.RBDMountState != KernelClientUnknown || e.RecordedRBDMount == nil || e.RecordedRBDMount.UUID != otherRecord || e.CurrentRBDMount != nil {
		t.Fatalf("failed read: %+v %v", e, err)
	}
	for _, phase := range []string{"confirmed", "intent"} {
		f.inventory = &kernelclient.Inventory{Resources: []kernelclient.Resource{{ID: mapRecord, Kind: kernelclient.KindRBDMapping, Phase: "confirmed", RBDMountPhase: phase, RBDMapping: &recordedDevice, RBDMount: &mount, Outcome: kernelclient.OutcomeOrphaned}}}
		report, err = collectWith(t, f, []KernelClientTarget{{RecordID: mapRecord}}, KernelClientConfig{InspectionImage: "client"})
		e := report.Targets[0]
		if err != nil || e.CurrentRBDMount != nil || phase == "confirmed" && (e.RecordedRBDMount == nil || e.RBDMountState != KernelClientUnknown) || phase == "intent" && (e.RecordedRBDMount != nil || e.RBDMountState != KernelClientUnconfirmed) {
			t.Fatalf("%s: %+v %v", phase, e, err)
		}
	}
}

func TestBtrfsMountEvidence(t *testing.T) {
	mount := kernelclient.RBDMount{MountID: "881", MountPoint: kernelowner.MountDir + "/" + mapRecord, Device: "0:73", Type: "btrfs", Source: recordedDevice.Path, UUID: otherRecord, MemberDevice: "251:0", RuntimeFSID: mountRecord}
	if !validRBDMount(mount, &recordedDevice, mapRecord) {
		t.Fatal("rejected temporary FSID")
	}
	for _, change := range []func(*kernelclient.RBDMount){
		func(m *kernelclient.RBDMount) { m.MemberDevice = "251:1" },
		func(m *kernelclient.RBDMount) { m.RuntimeFSID = "" },
		func(m *kernelclient.RBDMount) { m.UUID = "" },
	} {
		changed := mount
		change(&changed)
		if validRBDMount(changed, &recordedDevice, mapRecord) {
			t.Fatalf("accepted %+v", changed)
		}
	}
}

func TestBusyMappingKeepsIndependentObservations(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		old := hookreg.KRBD
		defer func() { hookreg.KRBD = old }()
		hookreg.KRBD = func(_ *krbd.Container, ctx context.Context) (kernelclient.RBDMapping, kernelclient.RBDMount, error) {
			<-ctx.Done()
			return kernelclient.RBDMapping{}, kernelclient.RBDMount{}, ctx.Err()
		}
		fake := presentEngine()
		fake.replies[mapRecord] = `{"status":"refused","kind":"pending","message":"engine lock held"}`
		fake.inventory = &kernelclient.Inventory{Resources: []kernelclient.Resource{{
			ID: mapRecord, Kind: kernelclient.KindRBDMapping, RBDMapping: &recordedDevice,
			Request: kernelclient.Request{ClusterFSID: fsid, Pool: "krbd", Image: "volume"},
		}}}
		report, err := collectWith(t, fake, liveTargets()[:1], KernelClientConfig{InspectionImage: "example.invalid/client", OperationTimeout: time.Second})
		e := report.Targets[0]
		if err == nil || e.Complete || e.State != KernelClientPending || e.HelperID != "helper-map" || e.Verdict == nil ||
			observation(t, e, kernelSourceTarget).Status != KernelFailed || observation(t, e, kernelSourceRecord).Status != KernelFailed ||
			observation(t, e, kernelSourceRBDClients).Status != KernelObserved || len(e.Watchers) == 0 {
			t.Fatalf("busy mapping lost evidence: %+v", e)
		}
	})
}
