//go:build integration && ci_optional && ci_batch_kernel_client_diagnostics

//ci: timeout=40m job-timeout=50 image-roles=essential,client,cephfs

package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"

	ceph "github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/diagnostics"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/finalize"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs/kernelmount"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/kernelowner"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd/krbd"
)

const (
	kernelDiagPool     = "kdiag"
	kernelDiagFS       = "kdiag"
	kernelDiagConsumer = "busybox:1.37.0"
	kernelDiagTimeout  = time.Minute
	// The synthetic controls: an application secret that the collection
	// is told to redact, and a private value in the helpers' environment,
	// which the collection never reads.
	kernelDiagSecret  = "synthetic-kdiag-application-secret"
	kernelDiagPrivate = "synthetic-kdiag-private-environment"
)

// TestKernelClientDiagnostics collects the evidence of a kernel RBD mapping
// and a CephFS kernel mount that a consumer holds, beside a removed target, a
// stopped helper, a replaced device, a record without a handle and an
// unselected mapping, and then keeps the evidence of the mapping and the
// mount in a failure archive before their cleanup.
func TestKernelClientDiagnostics(t *testing.T) { testKernelClientDiagnostics(t) }

func TestHostNetworkKernelClientDiagnostics(t *testing.T) {
	testKernelClientDiagnostics(t, ceph.WithHostNetwork())
}

func testKernelClientDiagnostics(t *testing.T, opts ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Minute)
	defer cancel()
	image, base := harness.IntegrationImages(t)
	cluster, admin := harness.NewServiceClusterRun(t, harness.CEPHFSRun, image, slices.Concat(base, []testcontainers.ContainerCustomizer{
		ceph.WithAuth(ceph.AuthConfig{KeyType: ceph.CipherAES}), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1)),
		cephfs.WithFilesystems(cephfs.Config{Name: kernelDiagFS})}, opts)...)
	fs := cephfs.Filesystems(cluster)[0]
	if err := fs.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: kernelDiagPool, Application: "rbd", Replicas: 1, MinSize: 1, PGNum: 8}); err != nil {
		t.Fatal(err)
	}
	if err := rbd.InitPool(ctx, cluster, kernelDiagPool); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"volume", "bystander", "retired", "stopped", "displaced", "intruder"} {
		harness.ExecOutput(t, ctx, admin, "rbd", "create", kernelDiagPool+"/"+name, "--size", "64")
	}
	identity, err := cluster.CreateClient(ctx, "kernel-diag", ceph.ClientCaps{Mon: "profile rbd, allow r", MDS: "allow rw", OSD: "allow rwx"})
	if err != nil {
		t.Fatal(err)
	}
	connection, err := identity.ConnectionConfig()
	if err != nil {
		t.Fatal(err)
	}
	key := regexp.MustCompile(`key\s*=\s*(\S+)`).FindSubmatch(connection.Keyring)
	if key == nil {
		t.Fatal("the identity's keyring has no key")
	}
	clientImage := harness.StaticFacts(cluster).Images.Client
	fsid := kernelDiagFSID(t, ctx, cluster)

	volume := kernelDiagMap(t, ctx, cluster, identity, "volume")
	bystander := kernelDiagMap(t, ctx, cluster, identity, "bystander")
	mounted := kernelDiagMount(t, ctx, cluster, fs, identity)
	consumer := kernelDiagStart(t, ctx, "exec 3</dev/xvdb; sleep infinity", volume.WithDevice("/dev/xvdb"), mounted.WithMount("/data"))
	reader := kernelDiagStart(t, ctx, "sleep infinity", mounted.WithMount("/data"))
	// The payload is the test's own: written and read back through the
	// consumer, never by the collection.
	payload := kernelDiagExec(t, ctx, consumer, `set -e; yes kdiag | head -c 1048576 > /tmp/p
dd if=/tmp/p of=/dev/xvdb bs=1048576 conv=fsync 2>/dev/null; dd if=/tmp/p of=/data/payload bs=1048576 conv=fsync 2>/dev/null; sha256sum /tmp/p | cut -d' ' -f1`)
	deviceNumbers := kernelDiagExec(t, ctx, consumer, "stat -c '%t %T' /dev/xvdb")

	// A target whose fixture was terminated: its helper and record are gone.
	retired := kernelDiagMap(t, ctx, cluster, identity, "retired")
	if err := retired.Terminate(ctx); err != nil {
		t.Fatal(err)
	}
	// A recorded device number that now maps another image: the test unmaps
	// it behind its fixture's back and maps the next image, which takes the
	// lowest free device ID.
	displaced := kernelDiagMap(t, ctx, cluster, identity, "displaced")
	kernelDiagExec(t, ctx, displaced, fmt.Sprintf("echo %s > /sys/bus/rbd/remove_single_major", displaced.Device.Device))
	intruder := kernelDiagMap(t, ctx, cluster, identity, "intruder")
	if intruder.Device.Device != displaced.Device.Device {
		t.Fatalf("the intruder got device %s, not the freed %s", intruder.Device.Device, displaced.Device.Device)
	}
	// A fixture whose helper is stopped: its owner is gone while its
	// mapping stays. The test starts it again before its cleanup.
	stopped := kernelDiagMap(t, ctx, cluster, identity, "stopped")
	stopTimeout := 10 * time.Second
	if err := stopped.Container.Stop(ctx, &stopTimeout); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { kernelDiagRestart(t, stopped) })

	before := kernelDiagObservations(t, ctx, cluster, volume, bystander, mounted)
	targets := []diagnostics.KernelClientTarget{
		{Name: "volume-" + kernelDiagSecret, Mapping: volume},
		{Name: "tree", Mount: mounted},
		{Name: "retired", Mapping: retired},
		{Name: "stopped", Mapping: stopped},
		{Name: "displaced", Mapping: displaced},
	}
	report, err := diagnostics.CollectKernelClients(ctx, cluster, targets, diagnostics.KernelClientConfig{RedactValues: []string{kernelDiagSecret}})
	kernelDiagLog(t, "standalone", report, err)
	if err == nil || report == nil || report.Complete {
		t.Fatalf("the unavailable targets are gaps: complete %v, err %v", report != nil && report.Complete, err)
	}
	if report.ClusterFSID != fsid || report.Engine.KernelVersion == "" || len(report.Targets) != len(targets) {
		t.Fatalf("report scope = %+v %q", report.Engine, report.ClusterFSID)
	}
	kernelDiagCheckMapping(t, report.Targets[0], volume, deviceNumbers)
	kernelDiagCheckMount(t, report.Targets[1], mounted, consumer, reader)
	for _, gone := range report.Targets[2:4] {
		if gone.State != diagnostics.KernelClientUnknown || gone.Complete || kernelDiagStatus(t, gone, "helper") != diagnostics.KernelUnavailable ||
			kernelDiagStatus(t, gone, "owner-record") != diagnostics.KernelUnavailable {
			t.Fatalf("a target whose helper is gone or stopped: %+v", gone)
		}
	}
	if d := report.Targets[4]; d.State != diagnostics.KernelClientReplaced || d.CurrentMapping == nil || d.CurrentMapping.Image != "intruder" ||
		d.RecordedMapping == nil || d.RecordedMapping.Image != "displaced" || len(d.Watchers) != 0 {
		t.Fatalf("the replaced device: %+v", d)
	}
	kernelDiagPrivacy(t, report, err, key[1], bystander)
	if after := kernelDiagObservations(t, ctx, cluster, volume, bystander, mounted); !reflect.DeepEqual(before, after) {
		t.Fatalf("the collection changed the resources:\nbefore %+v\nafter  %+v", before, after)
	}
	if got := kernelDiagExec(t, ctx, consumer, `set -e; a=$(head -c 1048576 /dev/xvdb | sha256sum | cut -d' ' -f1); b=$(sha256sum < /data/payload | cut -d' ' -f1); echo "$a $b"`); got != payload+" "+payload {
		t.Fatalf("payload read back %q, wrote %s", got, payload)
	}

	// Without a handle: the inspection reports the stopped fixture's mapping
	// as orphaned and present, and the retired record as gone, without
	// changing them.
	inspected, err := diagnostics.CollectKernelClients(ctx, cluster, []diagnostics.KernelClientTarget{
		{Name: "stopped-record", RecordID: stopped.RecordID},
		{Name: "retired-record", RecordID: retired.RecordID},
		{Name: "volume", Mapping: volume},
	}, diagnostics.KernelClientConfig{InspectionImage: clientImage})
	kernelDiagLog(t, "inspection", inspected, err)
	if err != nil || !inspected.Complete || inspected.Engine.Boot == "" {
		t.Fatalf("inspection: %v", err)
	}
	if s := inspected.Targets[0]; s.State != diagnostics.KernelClientUnknown || s.Verdict == nil || s.Verdict.Outcome != kernelclient.OutcomeOrphaned ||
		s.RecordedMapping == nil || s.RecordedMapping.Image != "stopped" || len(s.Watchers) != 1 {
		t.Fatalf("the stopped fixture's record: %+v", s)
	}
	if r := inspected.Targets[1]; r.State != diagnostics.KernelClientUnrecorded || r.Verdict != nil {
		t.Fatalf("the retired record: %+v", r)
	}
	if v := inspected.Targets[2]; v.State != diagnostics.KernelClientPresent || v.Verdict == nil || v.Verdict.Outcome != kernelclient.OutcomeOwned {
		t.Fatalf("the live mapping: %+v", v)
	}

	// Cancellation and truncation keep every target and its gaps.
	cancelled, stop := context.WithCancel(ctx)
	stop()
	report, err = diagnostics.CollectKernelClients(cancelled, cluster, targets[:2], diagnostics.KernelClientConfig{})
	if !errors.Is(err, context.Canceled) || report == nil || len(report.Targets) != 2 || report.Targets[0].State != diagnostics.KernelClientUnknown {
		t.Fatalf("cancelled collection: %v %+v", err, report)
	}
	report, _ = diagnostics.CollectKernelClients(ctx, cluster, []diagnostics.KernelClientTarget{{Name: "tree", Mount: mounted}, {Name: "retired", Mapping: retired}},
		diagnostics.KernelClientConfig{MaxItems: 1, MaxOutputBytes: 24})
	if len(report.Targets[0].Holders) != 1 || !report.Targets[0].Observations[1].Truncated || report.Targets[0].State != diagnostics.KernelClientPresent ||
		!report.Targets[1].Observations[0].Truncated {
		t.Fatalf("truncation: %+v", report.Targets)
	}
	// A record ID longer than the limit is omitted whole, never cut.
	if report.Targets[0].RecordID != "" || report.Targets[0].Kind != kernelclient.KindCephFSMount {
		t.Fatalf("a structural value at the limit: %+v", report.Targets[0])
	}

	// An unresolved cleanup: the consumer still holds the device, so the
	// mapping is retained, and the collection reports it present.
	err = volume.Terminate(ctx)
	if !errors.Is(err, kernelclient.ErrUnresolved) {
		t.Fatalf("terminate a held device: %v", err)
	}
	report, _ = diagnostics.CollectKernelClients(ctx, cluster, targets[:1], diagnostics.KernelClientConfig{})
	if report.Targets[0].State != diagnostics.KernelClientPresent || !report.Targets[0].Complete {
		t.Fatalf("a retained mapping: %+v", report.Targets[0])
	}

	// Release what the failure archive does not cover while the cluster
	// runs.
	kernelDiagRestart(t, stopped)
	for _, m := range []*krbd.Container{stopped, displaced, intruder, bystander} {
		if err := m.Terminate(ctx); err != nil {
			t.Fatalf("terminate %s: %v", m.Device.Image, err)
		}
	}
	files := kernelDiagFiles(t, ctx, cluster, identity)
	kernelDiagArchive(t, cluster, admin, volume, mounted, retired, files, []testcontainers.Container{consumer, reader})
}

// kernelDiagArchive finalizes the cluster as a failed test would: the archive
// keeps the mapping and the mount before the cleanups remove the consumers,
// then the mount and the mapping, then the admin client that shares the
// cluster's network, and the cluster is terminated. The test itself must not
// fail: a collection gap is only logged.
func kernelDiagArchive(t *testing.T, cluster *ceph.Container, admin testcontainers.Container, volume *krbd.Container, mounted *kernelmount.Container, retired *krbd.Container, files kernelDiagFilesystems,
	consumers []testcontainers.Container) {
	failed := &kernelDiagFailedTB{T: t}
	root := t.TempDir()
	finalization, err := finalize.TerminateOnCleanup(failed, cluster, finalize.Config{Archive: true, ArchiveDirectory: root,
		Scenario: "kernel-client-diagnostics", KernelClients: diagnostics.KernelClientConfig{InspectionImage: harness.StaticFacts(cluster).Images.Client, RedactValues: []string{kernelDiagSecret}}})
	if err != nil {
		t.Fatal(err)
	}
	finalization.Cleanup("terminate the admin client", func(ctx context.Context) error { return admin.Terminate(ctx) })
	finalization.CollectKernelClient(diagnostics.KernelClientTarget{Name: "volume", Mapping: volume})
	finalization.Cleanup("terminate the mapping", func(ctx context.Context) error { return volume.Terminate(ctx) })
	finalization.CollectKernelClient(diagnostics.KernelClientTarget{Name: "tree", Mount: mounted})
	finalization.Cleanup("terminate the mount", func(ctx context.Context) error { return harness.TerminateCephFS(t, ctx, mounted) })
	finalization.CollectKernelClient(diagnostics.KernelClientTarget{Name: "retired", Mapping: retired})
	finalization.CollectKernelClient(diagnostics.KernelClientTarget{Name: "held-files", Mapping: files.held})
	finalization.CollectKernelClient(diagnostics.KernelClientTarget{Name: "missing-files", Mapping: files.missing})
	finalization.CollectKernelClient(diagnostics.KernelClientTarget{Name: "lost-owner", RecordID: files.lost.RecordID})
	finalization.Cleanup("release RBD filesystems", func(ctx context.Context) error {
		kernelDiagRestart(t, files.lost)
		return errors.Join(harness.TerminateKRBD(t, ctx, files.lost), harness.TerminateKRBD(t, ctx, files.missing), harness.TerminateKRBD(t, ctx, files.held))
	})
	finalization.Cleanup("terminate the consumers", func(ctx context.Context) error {
		errs := []error{files.reader.Terminate(ctx)}
		for _, c := range consumers {
			errs = append(errs, c.Terminate(ctx))
		}
		return errors.Join(errs...)
	})
	failed.finalize()
	archives, _ := filepath.Glob(filepath.Join(root, "*", "ceph-*"))
	if len(archives) != 1 {
		t.Fatalf("archives = %v", archives)
	}
	data, err := os.ReadFile(filepath.Join(archives[0], "kernel-clients.json"))
	if err != nil {
		t.Fatal(err)
	}
	var report diagnostics.KernelClientReport
	if err := json.Unmarshal(data, &report); err != nil {
		t.Fatal(err)
	}
	t.Logf("KERNEL_CLIENT_ARCHIVE %s", data)
	// A host process that inherited the mount may also hold it. The report
	// keeps no mount points of a holder to tell it from another mount of
	// the superblock (harness.WithoutInheritedCopies), so the consumers are
	// compared by container ID.
	var held []string
	for _, h := range report.Targets[1].Holders {
		if h.ContainerID != "" {
			held = append(held, h.ContainerID)
		}
	}
	slices.Sort(held)
	if report.Targets[0].State != diagnostics.KernelClientPresent || len(report.Targets[0].Watchers) != 1 ||
		report.Targets[1].State != diagnostics.KernelClientPresent || !slices.Equal(held, harness.ContainerIDs(consumers...)) || len(report.Targets[1].Sessions) == 0 ||
		report.Targets[2].State != diagnostics.KernelClientUnrecorded || report.Complete {
		t.Fatalf("archived kernel clients = %s", data)
	}
	files.check(t, report)
	for _, private := range []string{kernelDiagSecret, kernelDiagPrivate, "secret=", "/private-files", files.held.Mount.MountPoint, "\"options\""} {
		if strings.Contains(string(data), private) {
			t.Fatalf("the archive holds %q", private)
		}
	}
	manifest, err := os.ReadFile(filepath.Join(archives[0], "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m struct {
		Final      bool `json:"final"`
		Collectors []struct {
			Name     string `json:"name"`
			Reported bool   `json:"reported"`
			Error    string `json:"error"`
		} `json:"collectors"`
		Cleanups []struct {
			Name  string `json:"name"`
			Error string `json:"error"`
		} `json:"cleanups"`
		Termination *struct {
			Error string `json:"error"`
		} `json:"termination"`
	}
	if err := json.Unmarshal(manifest, &m); err != nil {
		t.Fatal(err)
	}
	if !m.Final || len(m.Collectors) != 3 || m.Collectors[2].Name != "kernel-clients" || !m.Collectors[2].Reported || m.Collectors[2].Error == "" ||
		len(m.Cleanups) != 5 || m.Termination == nil || m.Termination.Error != "" {
		t.Fatalf("manifest = %s", manifest)
	}
	for _, c := range m.Cleanups {
		if c.Error != "" {
			t.Fatalf("cleanup %s: %s", c.Name, c.Error)
		}
	}
	// The cleanups released the mapping and the mount after the archive.
	inventory, err := kernelclient.Inspect(context.Background(), harness.StaticFacts(cluster).Images.Client)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range inventory.Resources {
		if r.ID == volume.RecordID || r.ID == mounted.RecordID || r.ID == files.held.RecordID || r.ID == files.lost.RecordID || r.ID == files.missing.RecordID {
			t.Fatalf("record %s %s stayed after its cleanup", r.ID, r.Outcome)
		}
	}
}

// kernelDiagFailedTB is the test seen by the finalization as failed, so that
// it writes its archive, while the test's own verdict stays the test's. Its
// cleanup is run by finalize, not at the end of the test.
type kernelDiagFailedTB struct {
	*testing.T
	mu       sync.Mutex
	cleanups []func()
}

func (tb *kernelDiagFailedTB) Failed() bool { return true }

func (tb *kernelDiagFailedTB) Cleanup(f func()) {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	tb.cleanups = append(tb.cleanups, f)
}

func (tb *kernelDiagFailedTB) finalize() {
	tb.mu.Lock()
	cleanups := slices.Clone(tb.cleanups)
	tb.mu.Unlock()
	for i := len(cleanups) - 1; i >= 0; i-- {
		cleanups[i]()
	}
}

func kernelDiagCheckMapping(t *testing.T, e diagnostics.KernelClientEvidence, volume *krbd.Container, deviceNumbers string) {
	t.Helper()
	current := e.CurrentMapping
	if e.State != diagnostics.KernelClientPresent || !e.Complete || current == nil || e.RecordID != volume.RecordID || e.Request == nil ||
		e.Request.Image != "volume" || current.ImageID != volume.Device.ImageID || current.ClientID != volume.Device.ClientID ||
		current.SizeBytes != 64<<20 || current.Snapshot != "-" {
		t.Fatalf("the mapping: %+v", e)
	}
	if want := fmt.Sprintf("%x %x", current.Major, current.Minor); deviceNumbers != want {
		t.Fatalf("the consumer's /dev/xvdb is %s, the report's mapping %s", deviceNumbers, want)
	}
	client, err := strconv.ParseUint(strings.TrimPrefix(current.ClientID, "client"), 10, 64)
	if err != nil || len(e.Watchers) != 1 || e.Watchers[0].ClientID != client {
		t.Fatalf("the image's watcher of the kernel client %s: %+v", current.ClientID, e.Watchers)
	}
}

func kernelDiagCheckMount(t *testing.T, e diagnostics.KernelClientEvidence, mounted *kernelmount.Container, consumers ...testcontainers.Container) {
	t.Helper()
	current := e.CurrentMount
	if e.State != diagnostics.KernelClientPresent || !e.Complete || current == nil || current.SuperblockDevice != mounted.Mount.SuperblockDevice ||
		current.Type != "ceph" || current.ReadOnly || e.Request == nil || e.Request.Filesystem != kernelDiagFS || e.Request.Root != "/" {
		t.Fatalf("the mount: %+v", e)
	}
	if len(e.Sessions) == 0 || e.Sessions[0].ID != mounted.Mount.SessionID || e.Sessions[0].Hostname != mounted.Mount.Hostname {
		t.Fatalf("the mount's MDS session %d %s: %+v", mounted.Mount.SessionID, mounted.Mount.Hostname, e.Sessions)
	}
	var held []string
	for _, h := range e.Holders {
		held = append(held, h.ContainerID)
	}
	for _, c := range consumers {
		if !slices.Contains(held, c.GetContainerID()) {
			t.Fatalf("consumer %s is not a holder: %+v", c.GetContainerID(), e.Holders)
		}
	}
}

func kernelDiagPrivacy(t *testing.T, report *diagnostics.KernelClientReport, err error, key []byte, bystander *krbd.Container) {
	t.Helper()
	data, _ := json.Marshal(report)
	for _, private := range []string{kernelDiagSecret, kernelDiagPrivate, string(key), "secret=", bystander.RecordID, "bystander", kernelowner.EngineDir + "/state"} {
		if strings.Contains(string(data), private) || strings.Contains(err.Error(), private) {
			t.Fatalf("the report or its error holds %q", private)
		}
	}
	if !strings.Contains(report.Targets[0].Name, "[REDACTED]") {
		t.Fatalf("the redacted name: %q", report.Targets[0].Name)
	}
}

// kernelDiagObservations reads the selected resources and an unselected one
// through their fixtures, the mount's holders and the image clients,
// independently of the collection. A host process that inherits the mount
// meanwhile is no change the collection made.
func kernelDiagObservations(t *testing.T, ctx context.Context, cluster *ceph.Container, volume, bystander *krbd.Container, mounted *kernelmount.Container) []any {
	t.Helper()
	v, err := volume.Observe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := bystander.Observe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	m, holders, err := mounted.Observe(ctx)
	if err != nil {
		t.Fatal(err)
	}
	clients, err := rbd.ImageClients(ctx, cluster, kernelDiagPool, "", "volume")
	if err != nil {
		t.Fatal(err)
	}
	return []any{*v, *b, *m, harness.WithoutInheritedCopies(holders, mounted.Mount.MountPoint), clients.Watchers, clients.Locks}
}

func kernelDiagStatus(t *testing.T, e diagnostics.KernelClientEvidence, source string) diagnostics.KernelObservationStatus {
	t.Helper()
	for _, o := range e.Observations {
		if o.Source == source {
			return o.Status
		}
	}
	t.Fatalf("%s has no %s observation", e.Name, source)
	return ""
}

func kernelDiagLog(t *testing.T, label string, report *diagnostics.KernelClientReport, err error) {
	t.Helper()
	data, _ := json.Marshal(report)
	t.Logf("KERNEL_CLIENT_REPORT %s %s (err: %v)", label, data, err)
}

func kernelDiagFSID(t *testing.T, ctx context.Context, cluster *ceph.Container) string {
	t.Helper()
	out, err := cluster.Ceph(ctx, "fsid", "--format", "json")
	if err != nil {
		t.Fatal(err)
	}
	var fsid struct {
		FSID string `json:"fsid"`
	}
	if err := json.Unmarshal(out, &fsid); err != nil {
		t.Fatal(err)
	}
	return fsid.FSID
}

func kernelDiagMap(t *testing.T, ctx context.Context, cluster *ceph.Container, identity *ceph.ClientConfig, image string) *krbd.Container {
	t.Helper()
	return kernelDiagVolume(t, ctx, cluster, identity, image, nil)
}
func kernelDiagVolume(t *testing.T, ctx context.Context, cluster *ceph.Container, identity *ceph.ClientConfig, image string, filesystem krbd.Filesystem) *krbd.Container {
	t.Helper()
	m, err := krbd.Run(ctx, harness.StaticFacts(cluster).Images.Client, krbd.WithConfig(krbd.Config{Cluster: cluster, Client: identity,
		Pool: kernelDiagPool, Image: image, Filesystem: filesystem, Timeout: kernelDiagTimeout}), testcontainers.WithEnv(map[string]string{"CTG_PRIVATE_CONTROL": kernelDiagPrivate}))
	if m != nil {
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			if err := harness.TerminateKRBD(t, cleanup, m); err != nil {
				t.Errorf("terminate the mapping of %s: %v", image, err)
			}
		})
	}
	if err != nil {
		if errors.Is(err, ceph.ErrEnvironmentUnavailable) && strings.Contains(err.Error(), "rbd.bus is unavailable") {
			t.Skip("the engine kernel has no RBD driver registered:", err)
		}
		t.Fatal(err)
	}
	return m
}

func kernelDiagMount(t *testing.T, ctx context.Context, cluster *ceph.Container, fs *cephfs.Filesystem, identity *ceph.ClientConfig) *kernelmount.Container {
	t.Helper()
	m, err := kernelmount.Run(ctx, harness.StaticFacts(cluster).Images.Client, kernelmount.WithConfig(kernelmount.Config{Filesystem: fs, Client: identity,
		Timeout: kernelDiagTimeout}), testcontainers.WithEnv(map[string]string{"CTG_PRIVATE_CONTROL": kernelDiagPrivate}))
	if m != nil {
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			defer cancel()
			if err := harness.TerminateCephFS(t, cleanup, m); err != nil {
				t.Errorf("terminate the mount: %v", err)
			}
		})
	}
	if err != nil {
		if errors.Is(err, ceph.ErrEnvironmentUnavailable) && strings.Contains(err.Error(), "cephfs.filesystem is unavailable") {
			t.Skip("the engine kernel has no ceph filesystem type registered:", err)
		}
		t.Fatal(err)
	}
	return m
}

// kernelDiagStart starts a consumer that runs script and registers its
// removal, which must come before its fixtures' Terminate.
func kernelDiagStart(t *testing.T, ctx context.Context, script string, opts ...testcontainers.ContainerCustomizer) testcontainers.Container {
	t.Helper()
	c, err := testcontainers.Run(ctx, kernelDiagConsumer, append([]testcontainers.ContainerCustomizer{testcontainers.WithEntrypoint("sh", "-c", script)}, opts...)...)
	testcontainers.CleanupContainer(t, c)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func kernelDiagExec(t *testing.T, ctx context.Context, ctr testcontainers.Container, script string) string {
	t.Helper()
	code, r, err := ctr.Exec(ctx, []string{"sh", "-c", script}, tcexec.Multiplexed())
	if err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	if code != 0 {
		t.Fatalf("exit %d: %s", code, out)
	}
	return strings.TrimSpace(string(out))
}

// kernelDiagRestart starts a stopped helper again and waits until it holds
// its lease, so that its fixture can release the mapping.
func kernelDiagRestart(t *testing.T, m *krbd.Container) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if state, err := m.Container.State(ctx); err != nil || state.Running {
		return
	}
	if err := m.Container.Start(ctx); err != nil {
		t.Errorf("start the stopped helper again: %v", err)
		return
	}
	if err := kernelowner.Leased(ctx, m.Container, m.RecordID); err != nil {
		t.Errorf("the restarted helper holds no lease: %v", err)
	}
}

type kernelDiagFilesystems struct {
	held, missing, lost *krbd.Container
	reader              testcontainers.Container
}

func kernelDiagFiles(t *testing.T, ctx context.Context, cluster *ceph.Container, identity *ceph.ClientConfig) kernelDiagFilesystems {
	t.Helper()
	fresh := func(name string) *krbd.Container {
		return kernelDiagVolume(t, ctx, cluster, identity, name, krbd.Ext4{SizeMiB: 64, FormatImage: "debian:bookworm-slim", Mode: 0o750})
	}
	f := kernelDiagFilesystems{held: fresh("held-files"), missing: fresh("missing-files"), lost: fresh("lost-files")}
	f.reader = kernelDiagStart(t, ctx, "sleep infinity", f.held.WithMount("/private-files"))
	// The consumer sees its own bind ID. Its block device and type must
	// match the engine mount, whose ID we check in dockerd's namespace.
	got := kernelDiagExec(t, ctx, f.reader, `set -e; echo payload >/private-files/check; awk '$5=="/private-files"{print $3, $(NF-2)}' /proc/self/mountinfo`)
	if got != f.held.Mount.Device+" ext4" {
		t.Fatalf("consumer mount = %q", got)
	}
	for _, v := range []*krbd.Container{f.held, f.missing, f.lost} {
		// Simulate an external unmount only for the selected missing case.
		// Keep the record intact so the collector must read the kernel.
		kernelDiagExec(t, ctx, v, fmt.Sprintf(`python3 -I - <<'PY'
import ctypes, os, pathlib
point, mid, dev, source = %q, %q, %q, %q
if point != %q: raise ValueError("unexpected fixture mount point")
engines = []
for comm in pathlib.Path("/proc").glob("[0-9]*/comm"):
    try:
        if comm.read_text().strip() == "dockerd":
            engines.append(comm.parent)
    except (FileNotFoundError, ProcessLookupError):
        continue
engine, = engines
def entries():
    return [s.split() for s in (engine / "mountinfo").read_text().splitlines() if s.split()[4] == point]
row, = entries()
if (row[0], row[2], row[-3], row[-2]) != (mid, dev, "ext4", source):
    raise ValueError("mount identity mismatch")
if "%t" == "true":
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.setns(os.open(engine / "ns/mnt", os.O_RDONLY), 0x20000) != 0:
        raise OSError(ctypes.get_errno(), "enter engine namespace")
    if libc.umount2(point.encode(), 0) != 0:
        raise OSError(ctypes.get_errno(), "unmount selected filesystem")
    if entries():
        raise ValueError("mount still present")
PY`, v.Mount.MountPoint, v.Mount.MountID, v.Mount.Device, v.Device.Path, kernelowner.MountDir+"/"+v.RecordID, v == f.missing))
	}
	stop := 10 * time.Second
	if err := f.lost.Container.Stop(ctx, &stop); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { kernelDiagRestart(t, f.lost) })
	return f
}

func (f kernelDiagFilesystems) check(t *testing.T, r diagnostics.KernelClientReport) {
	t.Helper()
	if len(r.Targets) != 6 || r.Targets[0].RBDMountState != diagnostics.KernelClientRaw || r.Targets[1].RBDMountState != "" {
		t.Fatalf("unexpected targets: %+v", r.Targets)
	}
	held, missing, lost := r.Targets[3], r.Targets[4], r.Targets[5]
	for i, v := range []*krbd.Container{f.held, f.missing, f.lost} {
		e := r.Targets[i+3]
		m := e.RecordedRBDMount
		if e.RecordID != v.RecordID || m == nil || m.Type != "ext4" || m.UUID == "" || m.UUID != v.Mount.UUID || m.MountID != v.Mount.MountID || m.Device != v.Mount.Device || e.RecordedMount != nil {
			t.Fatalf("recorded filesystem: %+v", e)
		}
	}
	if held.State != diagnostics.KernelClientPresent || held.RBDMountState != diagnostics.KernelClientPresent || held.CurrentRBDMount == nil ||
		held.CurrentRBDMount.MountID != f.held.Mount.MountID || held.CurrentRBDMount.Device != f.held.Mount.Device ||
		!slices.ContainsFunc(held.Holders, func(h diagnostics.KernelHolder) bool {
			return h.ContainerID == f.reader.GetContainerID() && h.MountPoints == 1
		}) {
		t.Fatalf("held filesystem: %+v", held)
	}
	if missing.State != diagnostics.KernelClientPresent || missing.RBDMountState != diagnostics.KernelClientAbsent || missing.CurrentRBDMount != nil {
		t.Fatalf("missing filesystem: %+v", missing)
	}
	if lost.Verdict == nil || lost.Verdict.Outcome != kernelclient.OutcomeOrphaned || lost.RBDMountState != diagnostics.KernelClientUnknown || lost.CurrentRBDMount != nil {
		t.Fatalf("lost owner: %+v", lost)
	}
}
