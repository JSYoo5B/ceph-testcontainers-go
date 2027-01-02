package mirror

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestRunRBDMirrorRejectsMissingClusters(t *testing.T) {
	mirror, err := Run(context.Background(), "example/ceph:version", WithConfig(Config{Pool: "rbd"}))
	if err == nil || mirror != nil {
		t.Fatalf("missing cluster pair must fail before resource allocation: mirror=%v error=%v", mirror, err)
	}
}

func TestRBDMirrorConfigDefaultsAndRejectsAmbiguousPool(t *testing.T) {
	config, err := normalizeRBDMirrorConfig(Config{Pool: " rbd "})
	if err != nil || config.Pool != "rbd" || config.SourceSite != "source" || config.DestinationSite != "destination" || config.Mode != ModeSnapshot || config.DaemonCount != 1 {
		t.Fatalf("unexpected normalized configuration: %+v error=%v", config, err)
	}
	for _, pool := range []string{"", " ", "-rbd", "rbd/namespace", "rbd images"} {
		t.Run(pool, func(t *testing.T) {
			if _, err := normalizeRBDMirrorConfig(Config{Pool: pool}); err == nil {
				t.Fatalf("ambiguous pool %q accepted", pool)
			}
		})
	}
	if _, err := normalizeRBDMirrorConfig(Config{Pool: "rbd", SourceSite: "same", DestinationSite: "same"}); err == nil {
		t.Fatal("identical source and destination site names accepted")
	}
}

func TestRBDMirrorDaemonConfigurationRejectsInvalidTopologyBeforeAllocation(t *testing.T) {
	if _, err := normalizeRBDMirrorConfig(Config{Pool: "rbd", DaemonCount: -1}); err == nil {
		t.Fatal("negative daemon count accepted")
	}
	config, err := normalizeRBDMirrorConfig(Config{Pool: "rbd", DaemonCount: 3})
	if err != nil || config.DaemonCount != 3 {
		t.Fatalf("explicit daemon count was not preserved: %+v error=%v", config, err)
	}
	for _, name := range []string{"", "--flag", "has space", "path/name", "name\x00", strings.Repeat("a", 64)} {
		if _, err := (&Container{}).AddDaemon(t.Context(), name); err == nil || strings.Contains(err.Error(), "unavailable") {
			t.Fatalf("invalid daemon name %q was not rejected before allocation: %v", name, err)
		}
	}
	for _, name := range []string{"a", "standby-1", "receiver_B", "node-27"} {
		if err := validateRBDMirrorDaemonName(name); err != nil {
			t.Fatalf("valid daemon name %q rejected: %v", name, err)
		}
	}
}

func TestRBDMirrorDaemonRemovalOwnsMembershipAndRetriesFailedCleanup(t *testing.T) {
	initialContainer := &clustertest.TerminateRecorder{}
	initial := &Daemon{Container: initialContainer, DaemonName: "a"}
	failedContainer := &clustertest.TerminateRecorder{Err: errors.New("temporary cleanup failure")}
	standby := &Daemon{Container: failedContainer, DaemonName: "b"}
	link := &Container{Container: initial, roster: rbdDaemonRoster{daemons: []*Daemon{standby, initial}, initialName: "a"}}
	initial.owner, standby.owner = link, link
	link.owned.AddContainer(initial)
	link.owned.AddContainer(standby)
	members := link.Daemons()
	if len(members) != 2 || members[0] != initial || members[1] != standby {
		t.Fatalf("daemon membership is not sorted: %+v", members)
	}
	members[0] = nil
	if link.Daemons()[0] != initial {
		t.Fatal("membership snapshot changed fixture membership")
	}
	if err := (&Daemon{Container: initialContainer, DaemonName: "a", owner: link}).Remove(t.Context()); err == nil || initialContainer.Calls != 0 || failedContainer.Calls != 0 {
		t.Fatal("foreign daemon removal mutated owned multicluster.Resources")
	}
	if err := standby.Remove(t.Context()); err == nil || len(link.Daemons()) != 2 {
		t.Fatal("failed removal lost tracked daemon")
	}
	failedContainer.Err = nil
	if err := standby.Remove(t.Context()); err != nil || len(link.Daemons()) != 1 || link.Container != initial {
		t.Fatalf("retry did not remove only standby: %v", err)
	}
	if err := initial.Remove(t.Context()); err != nil || link.Container != nil || len(link.Daemons()) != 0 {
		t.Fatalf("last daemon removal did not pause topology and clear initial handle: %v", err)
	}
	if err := link.Terminate(t.Context()); err != nil || initialContainer.Calls != 1 || failedContainer.Calls != 2 {
		t.Fatalf("fixture cleanup repeated completed removal: initial=%d standby=%d error=%v", initialContainer.Calls, failedContainer.Calls, err)
	}
	if _, err := link.AddDaemon(t.Context(), "replacement"); err == nil {
		t.Fatal("terminated fixture accepted daemon allocation")
	}
}

func TestRBDMirrorTerminateClosesAdditionsButAllowsCleanupRetry(t *testing.T) {
	ctr := &clustertest.TerminateRecorder{Err: errors.New("temporary cleanup failure")}
	daemon := &Daemon{Container: ctr, DaemonName: "a"}
	link := &Container{Container: daemon, roster: rbdDaemonRoster{initialName: "a", daemons: []*Daemon{daemon}}}
	link.owned.AddContainer(daemon)
	if err := link.Terminate(t.Context()); err == nil || len(link.Daemons()) != 1 {
		t.Fatal("failed fixture cleanup lost retained membership")
	}
	if _, err := link.AddDaemon(t.Context(), "new"); err == nil {
		t.Fatal("fixture cleanup failure allowed new allocation")
	}
	ctr.Err = nil
	if err := link.Terminate(t.Context()); err != nil || ctr.Calls != 2 || link.Container != nil || len(link.Daemons()) != 0 {
		t.Fatalf("fixture cleanup retry failed: calls=%d error=%v", ctr.Calls, err)
	}
}

func TestRBDMirrorModeRejectsAmbiguousValues(t *testing.T) {
	config, err := normalizeRBDMirrorConfig(Config{Pool: "rbd", Mode: ModeJournal})
	if err != nil || config.Mode != ModeJournal {
		t.Fatalf("journal mode was not retained: %+v %v", config, err)
	}
	for _, mode := range []Mode{"pool", "image", "snapshot ", " journal", "--force", "unknown"} {
		if _, err := normalizeRBDMirrorConfig(Config{Pool: "rbd", Mode: mode}); err == nil {
			t.Errorf("unsupported per-image mode %q accepted", mode)
		}
	}
}

// rbdEnableFixture answers and records the image and daemon commands; the
// embedded fixture answers the identity reads, which calls leaves out.
type rbdEnableFixture struct {
	*rbdNamespacePolicyFixture
	info        string
	afterEnable string
	status      string
	calls       [][]string
}

func (c *rbdEnableFixture) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if clustertest.Supervised(args) {
		return clustertest.Supervise(ctx, args, opts, c.Exec)
	}
	data := ""
	switch {
	case len(args) > 1 && args[1] == "info":
		data = c.info
	case len(args) > 3 && slices.Equal(args[:4], []string{"rbd", "mirror", "image", "enable"}):
		if c.afterEnable != "" {
			c.info = c.afterEnable
		}
	case len(args) > 1 && args[1] == "--admin-daemon":
		data = c.status
	default:
		return c.rbdNamespacePolicyFixture.Exec(ctx, args, opts...)
	}
	c.calls = append(c.calls, slices.Clone(args))
	return 0, rbdImageStatusStream(data), nil
}

func TestRBDMirrorDaemonStatusUsesNativeElectionFields(t *testing.T) {
	ctr := &rbdEnableFixture{status: `{"pool_replayers":[{"pool":"rbd","peer":"native-peer","state":"running","instance_id":"123","leader_instance_id":"123","leader":true,"instances":["123","456"]}]}`}
	daemon := &Daemon{Container: ctr, DaemonName: "a"}
	status, err := daemon.Status(t.Context())
	if err != nil || len(status.PoolReplayers) != 1 {
		t.Fatalf("native daemon status unavailable: %+v %v", status, err)
	}
	pool := status.PoolReplayers[0]
	if pool.Pool != "rbd" || pool.Peer != "native-peer" || pool.State != "running" || pool.InstanceID != "123" || pool.LeaderInstanceID != "123" || !pool.Leader || !slices.Equal(pool.Instances, []string{"123", "456"}) {
		t.Fatalf("native election state was not retained: %+v", pool)
	}
	if !slices.Equal(ctr.calls[0], []string{"ceph", "--admin-daemon", "/tmp/rbd-mirror.asok", "rbd", "mirror", "status"}) {
		t.Fatalf("status did not query owned daemon admin socket: %v", ctr.calls)
	}
	for _, data := range []string{`{`, `{}`, `{"pool_replayers":null}`} {
		ctr.status = data
		if _, err := daemon.Status(t.Context()); err == nil {
			t.Fatalf("malformed native status %s accepted", data)
		}
	}
	ctr.status = `{"pool_replayers":[]}`
	if status, err := daemon.Status(t.Context()); err != nil || len(status.PoolReplayers) != 0 {
		t.Fatalf("native discovery transition rejected: %+v error=%v", status, err)
	}
}

func TestEnableRBDJournalImageRequiresExplicitExclusiveLock(t *testing.T) {
	client := &rbdEnableFixture{info: `{"name":"volume","id":"source","features":["layering"]}`, afterEnable: rbdImageStatusInfo("source", "journal", "global", true)}
	link := newEnableLink(t, client, Config{Pool: "images", Mode: ModeJournal})
	if err := link.EnableImage(t.Context(), "volume"); err == nil || !strings.Contains(err.Error(), "exclusive-lock") || len(client.calls) != 1 {
		t.Fatalf("journal setup changed an image without exclusive-lock: calls=%v error=%v", client.calls, err)
	}
	for _, features := range []string{
		`"features":"exclusive-lock"`,
		// A later spelling of the key must not hide the malformed list.
		`"features":"bad","FEATURES":["exclusive-lock"]`,
	} {
		client.info = `{"name":"volume","id":"source",` + features + `}`
		client.calls = nil
		if err := link.EnableImage(t.Context(), "volume"); !IsObservationGuard(err) || !strings.Contains(err.Error(), "image features") || len(client.calls) != 1 {
			t.Fatalf("malformed features %s were accepted: calls=%v error=%v", features, client.calls, err)
		}
	}
	client.info = `{"name":"volume","id":"source","features":["layering","exclusive-lock"]}`
	client.calls = nil
	if err := link.EnableImage(t.Context(), "volume"); err != nil {
		t.Fatal(err)
	}
	if len(client.calls) != 3 || !slices.Equal(client.calls[1], []string{"rbd", "mirror", "image", "enable", "images/volume", "journal"}) || !slices.Equal(client.calls[0], client.calls[2]) {
		t.Fatalf("journal mode was not applied to only the selected image: %v", client.calls)
	}
}

func TestEnableRBDImagePreservesExistingModeAndRejectsAmbiguousSpec(t *testing.T) {
	client := &rbdEnableFixture{info: rbdImageStatusInfo("source", "journal", "global", true)}
	link := newEnableLink(t, client, Config{Pool: "images", Mode: ModeJournal})
	if err := link.EnableImage(t.Context(), "volume"); err != nil || len(client.calls) != 1 {
		t.Fatalf("already enabled image should remain unchanged: calls=%v error=%v", client.calls, err)
	}
	link.pair.config.Mode = ModeSnapshot
	client.calls = nil
	if err := link.EnableImage(t.Context(), "volume"); err == nil || !strings.Contains(err.Error(), "already uses journal") || len(client.calls) != 1 {
		t.Fatalf("existing journal mode was implicitly changed: calls=%v error=%v", client.calls, err)
	}
	for _, name := range []string{"", " volume", "--force", "other/volume", "volume@snapshot", "volume\x00"} {
		client.calls = nil
		if err := link.EnableImage(t.Context(), name); err == nil || len(client.calls) != 0 {
			t.Errorf("ambiguous image %q reached the CLI: calls=%v error=%v", name, client.calls, err)
		}
	}
	link.pair.config.Mode = ModeJournal
	client.info = strings.Replace(rbdImageStatusInfo("source", "journal", "global", true), "enabled", "disabling", 1)
	client.calls = nil
	if err := link.EnableImage(t.Context(), "volume"); err == nil || !strings.Contains(err.Error(), "disabling") || len(client.calls) != 1 {
		t.Fatal("transitional mirroring state must not be mutated")
	}
}

func TestEnableRBDImageRequiresSourceAndReadbackEvidence(t *testing.T) {
	const disabled = `{"name":"volume","id":"original"}`
	enabled := rbdImageStatusInfo("original", "snapshot", "global", true)
	for _, tc := range []struct {
		name, before, after string
		calls               int
	}{
		{"empty preflight", `{}`, "", 1},
		{"foreign name", strings.Replace(enabled, "volume", "foreign", 1), "", 1},
		{"unchanged disabled", disabled, "", 3},
		{"same-name replacement", disabled, rbdImageStatusInfo("new", "snapshot", "global", true), 3},
		{"wrong readback mode", disabled, rbdImageStatusInfo("original", "journal", "global", true), 3},
		{"transition is not confirmed", disabled, strings.Replace(enabled, "enabled", "creating", 1), 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &rbdEnableFixture{info: tc.before, afterEnable: tc.after}
			link := newEnableLink(t, client, Config{Pool: "images", Mode: ModeSnapshot})
			if err := link.EnableImage(t.Context(), "volume"); err == nil || len(client.calls) != tc.calls {
				t.Fatalf("EnableImage accepted insufficient evidence or sent unexpected commands: %v, %v", err, client.calls)
			}
		})
	}
}

func TestMatchingRBDMirrorPeerRestrictsDirectionChangesToSourceIdentity(t *testing.T) {
	for _, site := range []string{"source", "source-fsid"} {
		info := []byte(`[{"uuid":"unrelated","direction":"tx-only","site_name":"other","mirror_uuid":"other-mirror"},{"uuid":"matching","direction":"tx-only","site_name":"` + site + `","mirror_uuid":"source-mirror"}]`)
		peer, err := matchingRBDMirrorPeer(info, "source", "source-fsid", "source-mirror")
		if err != nil || peer.UUID != "matching" || peer.Direction != "tx-only" {
			t.Fatalf("site=%q: peer=%+v error=%v", site, peer, err)
		}
	}
	// A newly imported receiving peer has not necessarily learned the remote
	// mirror UUID yet. Its site identity was verified by bootstrap import.
	peer, err := matchingRBDMirrorPeer([]byte(`[{"uuid":"new-peer","direction":"rx-only","site_name":"source"}]`), "source", "source-fsid", "source-mirror")
	if err != nil || peer.UUID != "new-peer" || peer.Direction != "rx-only" {
		t.Fatalf("new peer=%+v error=%v", peer, err)
	}
}

func TestMatchingRBDMirrorPeerRejectsAmbiguousOrConflictingIdentity(t *testing.T) {
	for name, info := range map[string]string{
		"invalid JSON":      `{`,
		"no peers":          ``,
		"missing peer":      `[]`,
		"unrelated site":    `[{"uuid":"peer","direction":"tx-only","site_name":"other"}]`,
		"missing UUID":      `[{"direction":"tx-only","site_name":"source"}]`,
		"conflicting UUID":  `[{"uuid":"peer","direction":"tx-only","site_name":"source","mirror_uuid":"different"}]`,
		"multiple matches":  `[{"uuid":"peer-a","direction":"tx-only","site_name":"source"},{"uuid":"peer-b","direction":"tx-only","site_name":"source-fsid"}]`,
		"unknown direction": `[{"uuid":"peer","direction":"unknown","site_name":"source"}]`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := matchingRBDMirrorPeer([]byte(info), "source", "source-fsid", "source-mirror"); err == nil {
				t.Fatal("ambiguous or conflicting peer identity accepted")
			}
		})
	}
}

func TestDecodeRBDBootstrapIdentityPreservesPeerClientWithoutSecretFields(t *testing.T) {
	const fsid = "58a9bc9a-dca0-4737-9844-a3289edfca81"
	token := base64.StdEncoding.EncodeToString([]byte(`{"fsid":"` + fsid + `","client_id":"custom-rbd-peer","key":"fixture-secret","mon_host":"v2:127.0.0.1:3300"}`))
	identity, err := decodeRBDBootstrapIdentity([]byte("\n" + token + "\n"))
	if err != nil || identity.FSID != fsid || identity.ClientName != "client.custom-rbd-peer" {
		t.Fatalf("unexpected bootstrap identity: %+v error=%v", identity, err)
	}
}

func TestDecodeRBDBootstrapIdentityRejectsInvalidIdentityWithoutExposingToken(t *testing.T) {
	for name, data := range map[string]string{
		"invalid JSON":   `{"key":"fixture-secret",`,
		"invalid FSID":   `{"fsid":"fixture-secret","client_id":"peer"}`,
		"missing client": `{"fsid":"58a9bc9a-dca0-4737-9844-a3289edfca81","key":"fixture-secret"}`,
		"invalid client": `{"fsid":"58a9bc9a-dca0-4737-9844-a3289edfca81","client_id":"-option","key":"fixture-secret"}`,
	} {
		t.Run(name, func(t *testing.T) {
			token := base64.StdEncoding.EncodeToString([]byte(data))
			if _, err := decodeRBDBootstrapIdentity([]byte(token)); err == nil || strings.Contains(err.Error(), "fixture-secret") || strings.Contains(err.Error(), token) {
				t.Fatalf("invalid identity was accepted or exposed: error=%v", err)
			}
		})
	}
	if _, err := decodeRBDBootstrapIdentity([]byte("not base64")); err == nil {
		t.Fatal("invalid token encoding accepted")
	}
}

// TestAddDaemonRefusesDotsAndALeadingHyphen runs dotted, leading-hyphen and
// plain names through AddDaemon: valid names reach the fixture check, which
// an empty fixture refuses, while dotted and leading-hyphen names are
// refused by the name admission.
func TestAddDaemonRefusesDotsAndALeadingHyphen(t *testing.T) {
	for name, admitted := range map[string]bool{"standby": true, "node-27": true, "a.b": false, ".a": false, "-a": false, "": false} {
		t.Run(name, func(t *testing.T) {
			_, err := (&Container{}).AddDaemon(t.Context(), name)
			refused := err != nil && strings.Contains(err.Error(), "daemon name")
			if err == nil || refused == admitted || !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("AddDaemon(%q): %v", name, err)
			}
		})
	}
}

// TestSetupPoolInfoReadsAreStrict runs the two setup reads of rbd mirror pool
// info, the source mirror UUID and the destination peers, on documents that
// the policy reader refuses: setup must refuse them too.
func TestSetupPoolInfoReadsAreStrict(t *testing.T) {
	const fsid = "58a9bc9a-dca0-4737-9844-a3289edfca81"
	uuid := testMirrorUUID("native-images")
	peers := `"peers":[{"uuid":"` + testMirrorUUID("peer") + `","direction":"rx-only","site_name":"source"}]`
	valid := `{"mode":"image","mirror_uuid":"` + uuid + `","remote_namespace":"","site_name":"source",` + peers + `}`
	// The override stands for later output: provisioning reads valid policies.
	newPair := func(client *rbdNamespacePolicyFixture) *rbdMirrorPair {
		info := client.infoOverride
		client.infoOverride = ""
		link := newTestLink(t, client, newRBDNamespacePolicyFixture(), Config{Pool: "images"})
		if err := link.pair.provisionPolicies(t.Context()); err != nil {
			t.Fatal(err)
		}
		// One client then answers for both sites.
		link.pair.destinationClient, link.pair.policyIdentities.destination = client, link.pair.policyIdentities.source
		client.infoOverride, client.mutations = info, nil
		return &link.pair
	}
	for name, info := range map[string]string{
		"duplicate key":           `{"mode":"image","mode":"image","mirror_uuid":"` + uuid + `","remote_namespace":"","site_name":"source",` + peers + `}`,
		"non-canonical UUID":      strings.Replace(valid, uuid, strings.ToUpper(uuid), 1),
		"nil UUID":                strings.Replace(valid, uuid, "00000000-0000-0000-0000-000000000000", 1),
		"duplicate key in a peer": strings.Replace(valid, `"direction":"rx-only"`, `"direction":"rx-only","direction":"rx-only"`, 1),
		"trailing data":           valid + `{}`,
	} {
		t.Run(name, func(t *testing.T) {
			client := newRBDNamespacePolicyFixture()
			client.fsid, client.infoOverride = fsid, info
			pair := newPair(client)
			if _, _, err := pair.sourceIdentity(t.Context(), rbdBootstrapIdentity{FSID: fsid}); err == nil || !strings.Contains(err.Error(), "read source RBD mirror identity") {
				t.Errorf("source identity accepted the document or failed elsewhere: %v", err)
			}
			if err := pair.reconcileImportedPeer(t.Context(), rbdBootstrapIdentity{FSID: fsid, ClientName: "client.peer"}, fsid, uuid); err == nil || !strings.Contains(err.Error(), "read destination RBD mirror peer") {
				t.Errorf("imported peer accepted the document or failed elsewhere: %v", err)
			}
			if len(client.mutations) != 0 {
				t.Errorf("setup wrote after a refused read: %v", client.mutations)
			}
		})
	}
	// The same document, well formed, passes both reads.
	client := newRBDNamespacePolicyFixture()
	client.fsid, client.infoOverride = fsid, valid
	pair := newPair(client)
	if _, got, err := pair.sourceIdentity(t.Context(), rbdBootstrapIdentity{FSID: fsid}); err != nil || got != uuid {
		t.Fatalf("source identity: %q, %v", got, err)
	}
	if err := pair.reconcileImportedPeer(t.Context(), rbdBootstrapIdentity{FSID: fsid, ClientName: "client.peer"}, fsid, uuid); err == nil || !strings.Contains(err.Error(), "configure imported RBD mirror peer client") {
		t.Fatalf("a valid document did not reach the peer update: %v", err)
	}
	peer, err := matchingRBDMirrorPeer(json.RawMessage(`[{"uuid":"`+testMirrorUUID("peer")+`","direction":"rx-only","site_name":"source"}]`), "source", fsid, uuid)
	if err != nil || peer.UUID != testMirrorUUID("peer") {
		t.Fatalf("peer: %+v, %v", peer, err)
	}
}

func TestClosedMirrorRefusesPeerChanges(t *testing.T) {
	m := &Container{closed: true, pair: rbdMirrorPair{config: Config{Source: &ceph.Container{}}, sourceClient: &rbdEnableFixture{}, destinationClient: &rbdEnableFixture{}}}
	if err := m.Rebootstrap(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "fixture is unavailable or terminated") {
		t.Fatal(err)
	}
	if _, err := (&Daemon{owner: m}).InterruptPeerLink(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "live bridge") {
		t.Fatal(err)
	}
}
