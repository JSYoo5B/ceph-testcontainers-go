package integration_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/expect"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// The fixture profiles of a Messenger client test suite: three MONs, two MGRs
// or none, v2-only listeners, per-role connection modes, Cephx key types and
// ticket lifetimes, and the daemon controls that such a suite uses.
// docs/guides/messenger-client-fixtures.md maps each profile to its options.

// profileAuth returns want when the image can make the keys it names.
// Otherwise it checks that Run refuses want before any daemon starts, and
// returns the all-AES configuration with the same lifetimes.
func profileAuth(t *testing.T, ctx context.Context, image string, base []testcontainers.ContainerCustomizer, want ceph.AuthConfig) ceph.AuthConfig {
	t.Helper()
	aes256k := slices.Contains([]ceph.CephxCipher{want.KeyType, want.ServiceCipher, want.PreferredCipher}, ceph.CipherAES256K) ||
		slices.Contains(want.AllowedCiphers, ceph.CipherAES256K)
	if !aes256k {
		return want
	}
	supported := imageHasKeyTypes(t, ctx, image)
	// Report only after the profile has exercised the selected keys. Preserve
	// the subtest name so one address family cannot stand in for the other.
	t.Cleanup(func() {
		if !t.Failed() && !t.Skipped() {
			parent, subtest, _ := strings.Cut(t.Name(), "/")
			t.Logf(`{"parent":%q,"subtest":%q,"capability":"ceph-authtool --key-type","supported":%t}`, parent, subtest, supported)
		}
	})
	if supported {
		return want
	}
	started := time.Now()
	refused, err := ceph.Run(ctx, image, append(slices.Clone(base), ceph.WithAuthConfig(want))...)
	testcontainers.CleanupContainer(t, refused)
	if !errors.Is(err, ceph.ErrUnsupported) || !strings.Contains(err.Error(), "ceph-authtool --key-type") || time.Since(started) > 2*time.Minute {
		t.Fatalf("an image without --key-type: Run with %+v returned %v after %s", want, err, time.Since(started))
	}
	t.Logf("the image cannot make AES256K keys: Run refused %+v before any daemon started (%v); the profile runs with AES", want, err)
	return ceph.AuthConfig{KeyType: ceph.CipherAES, MonTicketTTL: want.MonTicketTTL, ServiceTicketTTL: want.ServiceTicketTTL}
}

// profileConfigFile writes a WithConfigFile fragment into the test's
// temporary directory.
func profileConfigFile(t *testing.T, text string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "profile.conf")
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// waitProfileTopology waits until every MON of the map is in the quorum and
// the MGRs report an active one with the given number of standbys, the
// readiness gate of a suite that starts its daemons itself.
func waitProfileTopology(t *testing.T, ctx context.Context, cluster *ceph.Container, monitors, standbys int) {
	t.Helper()
	wantQuorum := expect.Monitors{MemberCount: monitors, QuorumSize: monitors}
	wantManagers := expect.Managers{Available: true, StandbyCount: standbys}
	if standbys == 0 {
		wantManagers = expect.Managers{Available: true, Standbys: []string{}}
	}
	var quorum expect.MonitorEvaluation
	var managers expect.ManagerEvaluation
	var err error
	for deadline := time.Now().Add(3 * time.Minute); ; {
		var status ceph.QuorumStatus
		if status, err = harness.ObserveCluster(cluster).QuorumStatus(ctx); err == nil {
			quorum, err = wantQuorum.Evaluate(status)
		}
		if err == nil && quorum.Matched {
			if standbys < 0 {
				return
			}
			var status ceph.ManagerStatus
			if status, err = harness.ObserveCluster(cluster).ManagerStatus(ctx); err == nil {
				managers, err = wantManagers.Evaluate(status)
			}
			if err == nil && managers.Matched {
				return
			}
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			t.Fatalf("want %d MONs in quorum and %d standby MGRs: %v; %v; %v", monitors, standbys, quorum, managers, err)
		}
		time.Sleep(time.Second)
	}
}

// checkProfileCiphers checks the MonMap ciphers and the key types of the keys
// that the fixture and the MONs generated: KeyType for mon. and client.admin,
// PreferredCipher for the MGRs.
func checkProfileCiphers(t *testing.T, ctx context.Context, cluster *ceph.Container, auth ceph.AuthConfig) {
	t.Helper()
	service, preferred := auth.ServiceCipher, auth.PreferredCipher
	if service == "" {
		service = auth.KeyType
	}
	if preferred == "" {
		preferred = auth.KeyType
	}
	if keyTypeOption(t, ctx, cluster) {
		allowed := auth.AllowedCiphers
		if allowed == nil {
			for _, cipher := range []ceph.CephxCipher{auth.KeyType, service, preferred} {
				if !slices.Contains(allowed, cipher) {
					allowed = append(allowed, cipher)
				}
			}
		}
		gotService, gotAllowed, gotPreferred := readMonMapCiphers(t, ctx, cluster)
		var want []string
		for _, cipher := range allowed {
			want = append(want, string(cipher))
		}
		slices.Sort(want)
		slices.Sort(gotAllowed)
		if gotService != string(service) || gotPreferred != string(preferred) || !slices.Equal(gotAllowed, want) {
			t.Fatalf("MonMap ciphers service=%s allowed=%v preferred=%s, want %s %v %s", gotService, gotAllowed, gotPreferred, service, want, preferred)
		}
	}
	cc, err := cluster.ConnectionConfig(ctx)
	keyring := cc.Keyring
	if err != nil || cephxKeyType(t, keyring, "client.admin") != auth.KeyType {
		t.Fatalf("client.admin key type: %v", err)
	}
	if got := authEntityKeyType(t, ctx, cluster, "mon."); got != auth.KeyType {
		t.Fatalf("mon. has a %s key, want %s", got, auth.KeyType)
	}
	for _, mgr := range clusteraccess.Managers(t, cluster) {
		if got := authEntityKeyType(t, ctx, cluster, "mgr."+mgr.DaemonName); got != preferred {
			t.Fatalf("mgr.%s has a %s key, want %s", mgr.DaemonName, got, preferred)
		}
	}
}

// checkProfileTickets checks the ticket lifetimes that a MON and a MGR run
// with, and that global_id reclaim is not allowed insecurely.
func checkProfileTickets(t *testing.T, ctx context.Context, cluster *ceph.Container, monTTL, serviceTTL float64) {
	t.Helper()
	for _, daemon := range []string{"mon.a", "mgr." + clusteraccess.Managers(t, cluster)[0].DaemonName} {
		if got := runningOption(t, ctx, cluster, daemon, "auth_mon_ticket_ttl"); got != monTTL {
			t.Fatalf("%s auth_mon_ticket_ttl = %v, want %v", daemon, got, monTTL)
		}
		if got := runningOption(t, ctx, cluster, daemon, "auth_service_ticket_ttl"); got != serviceTTL {
			t.Fatalf("%s auth_service_ticket_ttl = %v, want %v", daemon, got, serviceTTL)
		}
	}
	if out, err := cluster.Ceph(ctx, "config", "show", "mon.a", "auth_allow_insecure_global_id_reclaim"); err != nil || strings.TrimSpace(string(out)) != "false" {
		t.Fatalf("mon.a auth_allow_insecure_global_id_reclaim = %q: %v", out, err)
	}
}

// profileClient runs the Ceph CLI as one client identity in its own container.
type profileClient struct {
	identity *ceph.ClientConfig
	ctr      testcontainers.Container
}

func startProfileClient(t *testing.T, ctx context.Context, cluster *ceph.Container, identity *ceph.ClientConfig, opts ...ceph.ClientContainerOptions) profileClient {
	t.Helper()
	ctr, err := testcontainers.Run(ctx, harness.NativeClientImage(t, harness.StaticFacts(cluster).Images.Client), identity.WithIdentity(opts...), ceph.WithIdleEntrypoint())
	testcontainers.CleanupContainer(t, ctr)
	if err != nil {
		t.Fatal(err)
	}
	return profileClient{identity: identity, ctr: ctr}
}

func (client profileClient) ceph(t *testing.T, ctx context.Context, args ...string) (int, string) {
	t.Helper()
	command := append([]string{"timeout", policyRejectTimeout, "ceph", "--id", client.identity.User(), "--connect-timeout", "10"}, args...)
	code, reader, err := client.ctr.Exec(ctx, command, tcexec.Multiplexed())
	if err != nil {
		t.Fatal(err)
	}
	output := readNativeEvidence(t, reader)
	return code, string(output)
}

// createProfileIdentities creates the client identities of a suite with keys
// of keyType: full access, read-only, one to revoke and restore, and one that
// may run only the fsid command. It checks each key's type and what the
// limited identities may do.
func createProfileIdentities(t *testing.T, ctx context.Context, cluster *ceph.Container, keyType ceph.CephxCipher) map[string]*ceph.ClientConfig {
	t.Helper()
	identities := map[string]*ceph.ClientConfig{}
	for name, caps := range map[string]ceph.ClientCaps{
		"test":        {Mon: "allow *", MGR: "allow *"},
		"readonly":    {Mon: "allow r", MGR: "allow r"},
		"revocable":   {Mon: "allow *", MGR: "allow *"},
		"configwatch": {Mon: `allow command "fsid"`, MGR: "allow r"},
	} {
		identity, err := cluster.CreateClient(ctx, name, caps)
		if err != nil {
			t.Fatal(err)
		}
		if got := cephxKeyType(t, clientKeyring(t, identity), identity.Name()); got != keyType {
			t.Fatalf("%s has a %s key, want %s", identity.Name(), got, keyType)
		}
		identities[name] = identity
	}
	status, err := harness.ObserveCluster(cluster).Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	watch := startProfileClient(t, ctx, cluster, identities["configwatch"])
	if code, out := watch.ceph(t, ctx, "fsid"); code != 0 || strings.TrimSpace(out) != status.FSID {
		t.Fatalf("configwatch fsid: exit %d: %s", code, out)
	}
	if code, out := watch.ceph(t, ctx, "mon", "stat"); code == 0 || !strings.Contains(out, "denied") {
		t.Fatalf("configwatch ran mon stat: exit %d: %s", code, out)
	}
	reader := startProfileClient(t, ctx, cluster, identities["readonly"])
	if code, out := reader.ceph(t, ctx, "mon", "stat"); code != 0 {
		t.Fatalf("readonly mon stat: exit %d: %s", code, out)
	}
	if code, out := reader.ceph(t, ctx, "config-key", "set", "tc-profile", "value"); code == 0 || !strings.Contains(out, "denied") {
		t.Fatalf("readonly wrote a config key: exit %d: %s", code, out)
	}
	t.Logf("client identities test, readonly, revocable and configwatch have %s keys; configwatch may run only fsid and readonly may not write", keyType)
	return identities
}

// checkProfileClientModes checks the modes of the client connections that
// daemon reports with messenger dump. A release without messenger dump, such
// as Squid, leaves the evidence to accepted and refused clients.
func checkProfileClientModes(t *testing.T, ctx context.Context, cluster *ceph.Container, daemon, want string) {
	t.Helper()
	var modes []string
	if err := json.Unmarshal([]byte(harness.ExecOutput(t, ctx, harness.ToolkitContainer(t, cluster), "python3", "-c", messengerClientModes, daemon)), &modes); err != nil {
		t.Fatal(err)
	}
	switch {
	case modes == nil:
		t.Logf("%s has no messenger dump", daemon)
	case len(modes) == 0 || slices.ContainsFunc(modes, func(mode string) bool { return mode != want }):
		t.Fatalf("%s client connections use %v, not only %s", daemon, modes, want)
	default:
		t.Logf("%s client connection modes from messenger dump: %v", daemon, modes)
	}
}

// checkProfileAddressFamily checks that every MON and the active MGR
// advertise addresses of the family: IPv6, or IPv4-mapped IPv6.
func checkProfileAddressFamily(t *testing.T, ctx context.Context, cluster *ceph.Container, family ceph.AddressFamily) {
	t.Helper()
	native, err := harness.ObserveCluster(cluster).DaemonAddresses(ctx)
	if err != nil || native.ActiveManager == nil {
		t.Fatalf("daemon addresses: %+v, %v", native, err)
	}
	vectors := map[string][]ceph.EntityAddress{"mgr." + native.ActiveManager.Name: native.ActiveManager.Addrs}
	for _, mon := range native.Monitors {
		vectors["mon."+mon.Name] = mon.Addrs
	}
	for name, vector := range vectors {
		for _, entry := range vector {
			address, err := netip.ParseAddrPort(entry.Addr)
			if err != nil {
				t.Fatalf("%s advertises %q: %v", name, entry.Addr, err)
			}
			mapped := address.Addr().Is4In6()
			if !address.Addr().Is6() || (family == ceph.AddressIPv4MappedIPv6) != mapped {
				t.Fatalf("%s advertises %s, not an address of %v", name, entry.Addr, family)
			}
		}
	}
	t.Logf("%d daemons advertise only %v addresses", len(vectors), family)
}

// probeOpenPort reports whether a TCP connection to address opens, and
// whether the daemon then sends its Messenger v2 banner within two seconds.
// A paused daemon's socket still accepts connections in the kernel, but the
// daemon never answers.
const probeOpenPort = `import json,socket,sys
host,port=sys.argv[1].rsplit(':',1)
s=socket.create_connection((host.strip('[]'),int(port)),timeout=5)
s.settimeout(2)
try:
    banner=s.recv(8)
except socket.timeout:
    banner=b''
s.close()
print(json.dumps({'open':True,'banner':banner.decode('latin-1')}))
`

// checkPausedButOpen checks that address accepts a TCP connection and sends
// no banner, as from a paused daemon.
func checkPausedButOpen(t *testing.T, ctx context.Context, cluster *ceph.Container, name, address string) {
	t.Helper()
	var probe struct {
		Open   bool   `json:"open"`
		Banner string `json:"banner"`
	}
	out := harness.ExecOutput(t, ctx, harness.ToolkitContainer(t, cluster), "python3", "-c", probeOpenPort, address)
	if err := json.Unmarshal([]byte(out), &probe); err != nil || !probe.Open || probe.Banner != "" {
		t.Fatalf("paused %s at %s: %s", name, address, out)
	}
}

// waitQuorumNames waits until the quorum is exactly names.
func waitQuorumNames(t *testing.T, ctx context.Context, cluster *ceph.Container, names ...string) {
	t.Helper()
	want := expect.Monitors{Quorum: names}
	var got expect.MonitorEvaluation
	for deadline := time.Now().Add(3 * time.Minute); ; {
		quorum, err := harness.ObserveCluster(cluster).QuorumStatus(ctx)
		if err == nil {
			got, err = want.Evaluate(quorum)
		}
		if err == nil && got.Matched {
			return
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			t.Fatalf("%v: %v", got, err)
		}
		time.Sleep(time.Second)
	}
}

// profileMonitorAddress returns the advertised v2 address of a MON.
func profileMonitorAddress(t *testing.T, ctx context.Context, cluster *ceph.Container, name string) string {
	t.Helper()
	native, err := harness.ObserveCluster(cluster).DaemonAddresses(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, mon := range native.Monitors {
		if mon.Name == name && len(mon.Addrs) > 0 {
			return mon.Addrs[0].Addr
		}
	}
	t.Fatalf("no address for mon.%s in %+v", name, native.Monitors)
	return ""
}

// reconnectProbe is a librados session that outlives the restart of every MON.
// It publishes each stage it reaches as a file in /tmp with its instance ID.
type reconnectProbe struct {
	// before are the stages to reach before the MONs stop and after those to
	// reach once they are back.
	before, after []string
	// log is the file in the client container with the output of the session.
	log string
	// launch starts the session in the background.
	launch func(t *testing.T, ctx context.Context, cluster *ceph.Container, client profileClient, log string)
}

// wait waits for the stages in turn and returns the librados instance that
// reached them, which must be instance unless that is empty.
func (p reconnectProbe) wait(t *testing.T, ctx context.Context, client profileClient, stages []string, instance string) string {
	t.Helper()
	for _, stage := range stages {
		got := harness.WaitClientFile(t, ctx, client.ctr, "/tmp/"+stage, p.log)
		if strings.HasPrefix(got, "failed ") {
			t.Fatal(got)
		}
		if got == "" || (instance != "" && instance != got) {
			t.Fatalf("%s: missing or changed librados instance", stage)
		}
		instance = got
		t.Logf("librados instance %s at %s", instance, stage)
	}
	return instance
}

// profileReconnect runs profileReconnectClient on the releases that keep the
// session, which is only Quincy. On the others it holds no session and has no
// stages.
func profileReconnect(t *testing.T, ctx context.Context, cluster *ceph.Container) reconnectProbe {
	t.Helper()
	if !harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityHeldReconnect) {
		return reconnectProbe{launch: func(*testing.T, context.Context, *ceph.Container, profileClient, string) {}}
	}
	return reconnectProbe{
		before: []string{"before"},
		after:  []string{"mon", "mgr", "renewed"},
		log:    "/tmp/reconnect.log",
		launch: func(t *testing.T, ctx context.Context, _ *ceph.Container, client profileClient, log string) {
			t.Helper()
			harness.ExecCommand(t, ctx, client.ctr, "sh", "-c",
				`timeout 480 python3 -u -c "$1" "$2" > "$3" 2>&1 </dev/null &`,
				"sh", profileReconnectClient, client.identity.User(), log)
		},
	}
}

// profileControls is a cluster with MONs a, b and c and two MGRs, and a client
// that must keep working after each daemon control.
type profileControls struct {
	cluster  *ceph.Container
	monitors map[string]*ceph.MonitorContainer
	client   profileClient
	// monTTL is the lifetime of the MON tickets.
	monTTL time.Duration
}

// profileStopGrace is the time a daemon gets to stop.
var profileStopGrace = 10 * time.Second

// exerciseProfileControls runs the daemon controls of a suite on a cluster
// with MONs a, b and c and two MGRs, whose MON tickets live monTTL. probe
// decides which session must survive the restart of every MON.
func exerciseProfileControls(t *testing.T, ctx context.Context, cluster *ceph.Container, identities map[string]*ceph.ClientConfig, monTTL time.Duration, probe reconnectProbe) {
	t.Helper()
	c := profileControls{cluster: cluster, monitors: map[string]*ceph.MonitorContainer{}, monTTL: monTTL}
	for _, mon := range clusteraccess.Monitors(t, cluster) {
		c.monitors[mon.DaemonName] = mon
	}
	if len(c.monitors) != 3 || c.monitors["a"] == nil || c.monitors["b"] == nil || c.monitors["c"] == nil {
		t.Fatalf("want MONs a, b and c: %v", c.monitors)
	}
	c.client = startProfileClient(t, ctx, cluster, identities["test"])
	c.expectClient(t, ctx, "before the controls")
	c.failOverPausedManager(t, ctx)
	c.restartStandbyManager(t, ctx)
	c.restartMonitor(t, ctx)
	c.restartEveryMonitor(t, ctx, probe)
	// The remaining controls are followed only by MON checks: a daemon whose
	// MON session was on the paused MON, once its MON tickets expired, can be
	// refused with EACCES when it reconnects, and its MON client then stops
	// authenticating. That happened to the active MGR in two of four runs with
	// 12-second tickets and a 25-second pause.
	c.pauseMonitor(t, ctx)
	c.stopMonitorForGood(t, ctx)
	t.Log("controls: paused MON and MGR kept their sockets open; MGR failover, standby stop and start, MON restart, all MONs restarted, and MON a stopped for good")
}

func (c profileControls) expectMON(t *testing.T, ctx context.Context, step string) {
	t.Helper()
	if code, out := c.client.ceph(t, ctx, "mon", "stat"); code != 0 {
		t.Fatalf("%s: client mon stat: exit %d: %s", step, code, out)
	}
}

func (c profileControls) expectClient(t *testing.T, ctx context.Context, step string) {
	t.Helper()
	c.expectMON(t, ctx, step)
	if code, out := c.client.ceph(t, ctx, "pg", "stat"); code != 0 {
		t.Fatalf("%s: client pg stat: exit %d: %s", step, code, out)
	}
}

// failOverPausedManager pauses the active MGR, fails it over and resumes it as
// the standby.
func (c profileControls) failOverPausedManager(t *testing.T, ctx context.Context) {
	t.Helper()
	before, err := harness.ObserveCluster(c.cluster).ManagerStatus(ctx)
	if err != nil {
		t.Fatalf("managers before the pause: %v", err)
	}
	if result, err := (expect.Managers{Available: true, StandbyCount: 1}).Evaluate(before); err != nil || !result.Matched {
		t.Fatalf("managers before the pause: %v, %v", result, err)
	}
	native, err := harness.ObserveCluster(c.cluster).DaemonAddresses(ctx)
	if err != nil || native.ActiveManager == nil || len(native.ActiveManager.Addrs) == 0 {
		t.Fatalf("active MGR address: %+v, %v", native, err)
	}
	var active *ceph.ManagerContainer
	for _, mgr := range clusteraccess.Managers(t, c.cluster) {
		if mgr.DaemonName == before.ActiveName {
			active = mgr
		}
	}
	if active == nil {
		t.Fatalf("active MGR %s is not owned", before.ActiveName)
	}
	pause, err := fault.Pause(ctx, c.cluster, active.Container)
	if err != nil {
		t.Fatal(err)
	}
	checkPausedButOpen(t, ctx, c.cluster, "mgr."+active.DaemonName, native.ActiveManager.Addrs[0].Addr)
	if _, err := c.cluster.Ceph(ctx, "mgr", "fail", before.ActiveName); err != nil {
		t.Fatal(err)
	}
	takeover := expect.Managers{Available: true, Active: before.Standbys[0].Name}
	for deadline := time.Now().Add(2 * time.Minute); ; {
		var result expect.ManagerEvaluation
		after, err := harness.ObserveCluster(c.cluster).ManagerStatus(ctx)
		if err == nil {
			result, err = takeover.Evaluate(after)
		}
		if err == nil && result.Matched {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the standby did not take over: %v, %v", result, err)
		}
		time.Sleep(time.Second)
	}
	if err := pause.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	waitProfileTopology(t, ctx, c.cluster, 3, 1)
	c.expectClient(t, ctx, "MGR failover")
}

// restartStandbyManager stops the standby MGR and starts it again.
func (c profileControls) restartStandbyManager(t *testing.T, ctx context.Context) {
	t.Helper()
	status, err := harness.ObserveCluster(c.cluster).ManagerStatus(ctx)
	if err != nil || len(status.Standbys) != 1 {
		t.Fatalf("managers: %+v, %v", status, err)
	}
	var standby *ceph.ManagerContainer
	for _, mgr := range clusteraccess.Managers(t, c.cluster) {
		if mgr.DaemonName == status.Standbys[0].Name {
			standby = mgr
		}
	}
	if standby == nil {
		t.Fatalf("standby MGR %s is not owned", status.Standbys[0].Name)
	}
	if err := standby.Stop(ctx, &profileStopGrace); err != nil {
		t.Fatal(err)
	}
	waitProfileTopology(t, ctx, c.cluster, 3, 0)
	if err := standby.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitProfileTopology(t, ctx, c.cluster, 3, 1)
}

// restartMonitor restarts MON c.
func (c profileControls) restartMonitor(t *testing.T, ctx context.Context) {
	t.Helper()
	if err := c.monitors["c"].Stop(ctx, &profileStopGrace); err != nil {
		t.Fatal(err)
	}
	waitQuorumNames(t, ctx, c.cluster, "a", "b")
	if err := c.monitors["c"].Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitQuorumNames(t, ctx, c.cluster, "a", "b", "c")
	c.expectClient(t, ctx, "mon.c restarted")
}

// restartEveryMonitor stops all MONs for 15 seconds and starts them. The
// session of probe spans the outage.
func (c profileControls) restartEveryMonitor(t *testing.T, ctx context.Context, probe reconnectProbe) {
	t.Helper()
	probe.launch(t, ctx, c.cluster, c.client, probe.log)
	instance := probe.wait(t, ctx, c.client, probe.before, "")

	// Keep the outage independent of the ticket lifetime. MON a's container
	// waits for the quorum when it starts, so b and c start first, and each
	// MON must come back at the address in the monmap.
	addresses := map[string]string{}
	for name := range c.monitors {
		addresses[name] = profileMonitorAddress(t, ctx, c.cluster, name)
	}
	for _, name := range []string{"a", "b", "c"} {
		if err := c.monitors[name].Stop(ctx, &profileStopGrace); err != nil {
			t.Fatal(err)
		}
	}
	stopped := time.Now()
	time.Sleep(15 * time.Second)
	harness.ExecCommand(t, ctx, c.client.ctr, "touch", "/tmp/restarting")
	down := time.Since(stopped)
	for _, name := range []string{"b", "c", "a"} {
		if err := c.monitors[name].Start(ctx); err != nil {
			t.Fatal(err)
		}
	}
	waitQuorumNames(t, ctx, c.cluster, "a", "b", "c")
	for name, address := range addresses {
		advertised, err := netip.ParseAddrPort(address)
		if err != nil {
			t.Fatal(err)
		}
		ip, err := c.monitors[name].ContainerIP(ctx)
		if err != nil || ip != advertised.Addr().String() {
			t.Fatalf("mon.%s came back at %s, not at its monmap address %s: %v", name, ip, address, err)
		}
	}
	waitProfileTopology(t, ctx, c.cluster, 3, 1)
	t.Logf("all MONs back in quorum after %s offline, active and standby MGRs present", down)
	harness.ExecCommand(t, ctx, c.client.ctr, "touch", "/tmp/resume")
	probe.wait(t, ctx, c.client, probe.after, instance)
	c.expectClient(t, ctx, "every MON restarted")
	t.Logf("every MON was down for %s with a %s MON ticket lifetime; the quorum, both MGRs and the client came back", down.Round(time.Second), c.monTTL)
}

// pauseMonitor pauses MON b: its TCP port stays open, the other two form the
// quorum, and it rejoins on resume.
func (c profileControls) pauseMonitor(t *testing.T, ctx context.Context) {
	t.Helper()
	address := profileMonitorAddress(t, ctx, c.cluster, "b")
	pause, err := fault.Pause(ctx, c.cluster, c.monitors["b"].Container)
	if err != nil {
		t.Fatal(err)
	}
	checkPausedButOpen(t, ctx, c.cluster, "mon.b", address)
	waitQuorumNames(t, ctx, c.cluster, "a", "c")
	c.expectMON(t, ctx, "mon.b paused")
	if err := pause.Resume(ctx); err != nil {
		t.Fatal(err)
	}
	waitQuorumNames(t, ctx, c.cluster, "a", "b", "c")
	c.expectMON(t, ctx, "mon.b resumed")
}

// stopMonitorForGood stops MON a. The other two keep the quorum, and the
// fixture CLI and clients keep working.
func (c profileControls) stopMonitorForGood(t *testing.T, ctx context.Context) {
	t.Helper()
	if err := c.monitors["a"].Stop(ctx, &profileStopGrace); err != nil {
		t.Fatal(err)
	}
	waitQuorumNames(t, ctx, c.cluster, "b", "c")
	if _, err := c.cluster.Ceph(ctx, "mon", "stat"); err != nil {
		t.Fatalf("fixture CLI without mon.a: %v", err)
	}
	c.expectMON(t, ctx, "mon.a stopped for good")
}

// profileReconnectClient records each completed step atomically. Allow the
// first commands to wait for service recovery, then exercise both tickets
// again after another two 12-second lifetimes.
const profileReconnectClient = `import json,os,rados,sys,time
c=rados.Rados(rados_id=sys.argv[1],conffile='/etc/ceph/ceph.conf',
              conf={'rados_mon_op_timeout':'60','rados_osd_op_timeout':'60'})
def publish(stage):
    with open('/tmp/instance.new','w') as f:
        f.write(str(c.get_instance_id()))
    os.replace('/tmp/instance.new','/tmp/'+stage)
def command(fn,prefix):
    r,_,err=fn(json.dumps({'prefix':prefix,'format':'json'}),b'')
    assert r==0,(prefix,r,err)
c.connect()
try:
    command(c.mon_command,'fsid')
    command(c.mgr_command,'pg stat')
    publish('before')
    while not os.path.exists('/tmp/resume'):
        time.sleep(0.2)
    command(c.mon_command,'fsid')
    publish('mon')
    command(c.mgr_command,'pg stat')
    publish('mgr')
    time.sleep(26)
    command(c.mon_command,'fsid')
    command(c.mgr_command,'pg stat')
    publish('renewed')
finally:
    c.shutdown()
`

// profileRenewalClient keeps one librados session for seconds while it sends
// a MON command and a MGR command every half second, so that the session
// renews its tickets when they expire. It prints the number of calls and the
// seconds the session lasted.
const profileRenewalClient = `import json,sys,time,rados
seconds=float(sys.argv[1])
c=rados.Rados(conffile='/etc/ceph/ceph.conf',conf={'rados_mon_op_timeout':'10','rados_osd_op_timeout':'10'})
c.connect()
calls=0
try:
    started=time.monotonic()
    while time.monotonic()-started<seconds:
        r,_,err=c.mon_command(json.dumps({'prefix':'fsid','format':'json'}),b'')
        assert r==0,('mon',r,err)
        r,_,err=c.mgr_command(json.dumps({'prefix':'pg stat','format':'json'}),b'')
        assert r==0,('mgr',r,err)
        calls+=1
        time.sleep(0.5)
    print(json.dumps({'calls':calls,'seconds':time.monotonic()-started}))
finally:
    c.shutdown()
`

// checkProfileRenewal runs profileRenewalClient in client for seconds, which
// should exceed the ticket lifetimes, and checks that every call of the one
// session succeeded until the end.
func checkProfileRenewal(t *testing.T, ctx context.Context, cluster *ceph.Container, client testcontainers.Container, seconds int) {
	t.Helper()
	result, err := cluster.RunNativeCommand(ctx, client, ceph.NativeCommand{
		Argv: []string{"python3", "-c", profileRenewalClient, fmt.Sprint(seconds)}, Timeout: time.Duration(seconds+60) * time.Second,
		MaxStdout: 64 << 10, MaxStderr: 64 << 10, Label: "ticket renewal session",
	})
	var session struct {
		Calls   int     `json:"calls"`
		Seconds float64 `json:"seconds"`
	}
	if err != nil || result.ExitCode != 0 || json.Unmarshal(result.Stdout, &session) != nil || session.Calls < 2 || session.Seconds < float64(seconds) {
		t.Fatalf("renewal session: %v, exit %d: %s %s", err, result.ExitCode, result.Stdout, result.Stderr)
	}
	t.Logf("one librados session made %d rounds of MON and MGR calls over %.1f seconds", session.Calls, session.Seconds)
}

// testMessengerClientSecureProfile starts the default secure profile: three
// MONs, two MGRs, no OSD, every connection secure on Messenger v2 only,
// AES256K keys and 12-second tickets. It checks the native result, creates
// the suite's identities and runs the daemon controls.
func testMessengerClientSecureProfile(t *testing.T) {
	runMessengerClientSecureProfile(t, 12*time.Second, profileReconnect)
}

// runMessengerClientSecureProfile runs the secure profile with tickets of ttl
// and the session that selectProbe chooses for the cluster.
func runMessengerClientSecureProfile(t *testing.T, ttl time.Duration, selectProbe func(*testing.T, context.Context, *ceph.Container) reconnectProbe) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Minute)
	defer cancel()
	image, roles := harness.IntegrationImages(t)
	base := append(slices.Clone(roles), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(2).WithNoInitialOSDs()),
		ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithMessengerMode(ceph.MessengerV2Secure)))
	auth := profileAuth(t, ctx, image, base, ceph.AuthConfig{KeyType: ceph.CipherAES256K, MonTicketTTL: ttl, ServiceTicketTTL: ttl})
	cluster, admin := harness.NewServiceClusterWithOptions(t, image, append(base, ceph.WithAuthConfig(auth))...)
	waitProfileTopology(t, ctx, cluster, 3, 1)
	checkMessengerV2Only(t, ctx, cluster)
	checkProfileCiphers(t, ctx, cluster, auth)
	checkProfileTickets(t, ctx, cluster, ttl.Seconds(), ttl.Seconds())
	if osds, err := harness.ObserveCluster(cluster).DaemonAddresses(ctx); err != nil || len(osds.OSDs) != 0 || len(clusteraccess.OSDs(t, cluster)) != 0 {
		t.Fatalf("the profile has OSDs: %+v, %v", osds.OSDs, err)
	}
	daemons := profileDaemons(t, cluster)
	for _, option := range []string{"ms_cluster_mode", "ms_service_mode", "ms_client_mode", "ms_mon_cluster_mode", "ms_mon_service_mode", "ms_mon_client_mode"} {
		waitEffectiveMode(t, ctx, cluster, option, "secure", daemons...)
	}
	identities := createProfileIdentities(t, ctx, cluster, auth.KeyType)
	checkProfileClientModes(t, ctx, cluster, "mon.a", "secure")
	// One session outlives two lifetimes of each ticket.
	checkProfileRenewal(t, ctx, cluster, admin, 2*int(ttl/time.Second)+6)
	exerciseProfileControls(t, ctx, cluster, identities, ttl, selectProbe(t, ctx, cluster))
}

// testMessengerClientModeRejection starts three MONs and two MGRs on
// Messenger v2 only, with one daemon type that accepts only CRC and the other
// only secure, and checks native clients that offer secure, CRC, or both.
// After the MGRs-CRC profile it makes the MGRs secure, restarts both and
// checks that the change survived.
func testMessengerClientModeRejection(t *testing.T, monitors, managers []ceph.MessengerConnectionMode, keyType ceph.CephxCipher) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	image, roles := harness.IntegrationImages(t)
	base := append(slices.Clone(roles), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(2).WithNoInitialOSDs()),
		ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithMessengerMode(ceph.MessengerV2Only).WithMessengerPolicy(ceph.MessengerPolicy{Monitors: monitors, Managers: managers})))
	auth := profileAuth(t, ctx, image, base, ceph.AuthConfig{KeyType: keyType, MonTicketTTL: 12 * time.Second, ServiceTicketTTL: 12 * time.Second})
	cluster, _ := harness.NewServiceClusterWithOptions(t, image, append(base, ceph.WithAuthConfig(auth))...)
	waitProfileTopology(t, ctx, cluster, 3, 1)
	checkMessengerV2Only(t, ctx, cluster)
	checkProfileCiphers(t, ctx, cluster, auth)
	mgrs := []string{}
	for _, mgr := range clusteraccess.Managers(t, cluster) {
		mgrs = append(mgrs, "mgr."+mgr.DaemonName)
	}
	waitEffectiveMode(t, ctx, cluster, "ms_mon_service_mode", strings.Join(modeNames(monitors), " "), "mon.a", "mon.b", "mon.c")
	waitEffectiveMode(t, ctx, cluster, "ms_mon_service_mode", strings.Join(modeNames(managers), " "), mgrs...)

	clientWith := func(name string, modes []ceph.MessengerConnectionMode) policyClient {
		return startPolicyClient(t, ctx, cluster, name, cluster.WithClient(
			ceph.ClientContainerOptions{}.WithMessengerPolicy(ceph.ClientMessengerPolicy{MonitorsAndManagers: modes, OtherDaemons: modes})))
	}
	secure, crc, ordered := clientWith("secure", modeSecure), clientWith("crc", modeCRC), clientWith("secure, then crc", modeSecureCRC)
	expectMode := func(step string, client policyClient, accepts []ceph.MessengerConnectionMode, offered []ceph.MessengerConnectionMode, daemon string, args ...string) {
		t.Helper()
		want := "accepted"
		if !slices.ContainsFunc(offered, func(mode ceph.MessengerConnectionMode) bool { return slices.Contains(accepts, mode) }) {
			want = "rejected"
			if daemon == "mgr" {
				want = "unanswered"
			}
		}
		client.expect(t, ctx, step, want, args...)
	}
	check := func(step string, monitors, managers []ceph.MessengerConnectionMode) {
		t.Helper()
		for _, client := range []struct {
			client  policyClient
			offered []ceph.MessengerConnectionMode
		}{{secure, modeSecure}, {crc, modeCRC}, {ordered, modeSecureCRC}} {
			expectMode(step, client.client, monitors, client.offered, "mon", "mon", "stat")
			// A client reaches a MGR only through a MON that accepted it.
			if slices.ContainsFunc(client.offered, func(mode ceph.MessengerConnectionMode) bool { return slices.Contains(monitors, mode) }) {
				expectMode(step, client.client, managers, client.offered, "mgr", "pg", "stat")
			}
		}
	}
	check("bootstrap policy", monitors, managers)

	if !slices.Equal(managers, modeCRC) {
		return
	}
	// Make the MGRs secure, restart both and check that they kept the mode.
	overridden, err := override.SetMessengerPolicy(ctx, cluster, ceph.MessengerPolicy{Managers: modeSecure})
	harness.RestoreOnCleanup(t, "the messenger policy", overridden)
	if err != nil {
		t.Fatal(err)
	}
	waitEffectiveMode(t, ctx, cluster, "ms_mon_service_mode", "secure", mgrs...)
	stop := 10 * time.Second
	for _, mgr := range clusteraccess.Managers(t, cluster) {
		if err := mgr.Stop(ctx, &stop); err != nil {
			t.Fatal(err)
		}
		if err := mgr.Start(ctx); err != nil {
			t.Fatal(err)
		}
	}
	waitProfileTopology(t, ctx, cluster, 3, 1)
	waitEffectiveMode(t, ctx, cluster, "ms_mon_service_mode", "secure", mgrs...)
	check("MGRs secure after their restart", monitors, modeSecure)
	if err := overridden.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	waitEffectiveMode(t, ctx, cluster, "ms_mon_service_mode", "crc", mgrs...)
	check("restored", monitors, managers)
}

func modeNames(modes []ceph.MessengerConnectionMode) []string {
	names := make([]string, 0, len(modes))
	for _, mode := range modes {
		names = append(names, string(mode))
	}
	return names
}

// testMessengerClientTicketProfile starts three MONs and two MGRs with the
// ticket lifetimes and MON timing of a profile, checks what the daemons and a
// client container run with, and sends a MON and a MGR command from the
// client.
func testMessengerClientTicketProfile(t *testing.T, monTTL, serviceTTL time.Duration, file string, options map[string]float64) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	image, roles := harness.IntegrationImages(t)
	base := append(slices.Clone(roles), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(2).WithNoInitialOSDs()),
		ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithMessengerMode(ceph.MessengerV2Secure)), ceph.WithConfigFile(profileConfigFile(t, file)))
	auth := profileAuth(t, ctx, image, base, ceph.AuthConfig{KeyType: ceph.CipherAES256K, MonTicketTTL: monTTL, ServiceTicketTTL: serviceTTL})
	cluster, client := harness.NewServiceClusterWithOptions(t, image, append(base, ceph.WithAuthConfig(auth))...)
	waitProfileTopology(t, ctx, cluster, 3, 1)
	checkMessengerV2Only(t, ctx, cluster)
	checkProfileTickets(t, ctx, cluster, monTTL.Seconds(), serviceTTL.Seconds())
	for name, want := range options {
		for _, daemon := range []string{"mon.a", "mgr." + clusteraccess.Managers(t, cluster)[0].DaemonName} {
			if got := runningOption(t, ctx, cluster, daemon, name); got != want {
				t.Fatalf("%s %s = %v, want %v", daemon, name, got, want)
			}
		}
		out := strings.TrimSpace(harness.ExecOutput(t, ctx, client, "ceph-conf", "-c", "/etc/ceph/ceph.conf", "--name", "client.admin", "--show-config-value", name))
		if got, err := strconv.ParseFloat(out, 64); err != nil || got != want {
			t.Fatalf("client %s = %q, want %v: %v", name, out, want, err)
		}
	}
	harness.ExecCommand(t, ctx, client, "ceph", "--connect-timeout", "10", "fsid")
	harness.ExecCommand(t, ctx, client, "ceph", "--connect-timeout", "10", "pg", "stat")
}

// testMessengerClientDelayedManagers starts three MONs with no MGR, then two
// MGRs one after the other, as a suite that tests manager availability does.
func testMessengerClientDelayedManagers(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	image, roles := harness.IntegrationImages(t)
	base := append(slices.Clone(roles), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithNoInitialManagers().WithNoInitialOSDs()),
		ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithMessengerMode(ceph.MessengerV2Secure)))
	auth := profileAuth(t, ctx, image, base, ceph.AuthConfig{KeyType: ceph.CipherAES256K, MonTicketTTL: 12 * time.Second, ServiceTicketTTL: 12 * time.Second})
	cluster, _ := harness.NewServiceClusterWithOptions(t, image, append(base, ceph.WithAuthConfig(auth))...)
	waitProfileTopology(t, ctx, cluster, 3, -1)
	status, err := harness.ObserveCluster(cluster).ManagerStatus(ctx)
	if err != nil || status.Available || status.ActiveGID != 0 || len(status.Standbys) != 0 || len(clusteraccess.Managers(t, cluster)) != 0 {
		t.Fatalf("a MGR exists before any was started: %+v, %v", status, err)
	}
	if _, err := cluster.AddManager(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	waitProfileTopology(t, ctx, cluster, 3, 0)
	if _, err := cluster.AddManager(ctx, "b"); err != nil {
		t.Fatal(err)
	}
	waitProfileTopology(t, ctx, cluster, 3, 1)
	checkMessengerV2Only(t, ctx, cluster)
	checkProfileCiphers(t, ctx, cluster, auth)
	status, err = harness.ObserveCluster(cluster).ManagerStatus(ctx)
	if err != nil || status.ActiveName != "a" || status.Standbys[0].Name != "b" {
		t.Fatalf("managers after the delayed starts: %+v, %v", status, err)
	}
	t.Log("three MONs ran without a MGR; mgr.a became active and mgr.b its standby when started later")
}

// testMessengerClientCRCProfile starts three MONs, two MGRs and a MemStore OSD
// on Messenger v2 only, with every daemon accepting only CRC from clients. The
// OSD gets the legacy CRUSH map and a one-PG, size-one pool without
// hashpspool, and a CRC-only client writes, stats and reads an object.
func testMessengerClientCRCProfile(t *testing.T, auth ceph.AuthConfig, extra ...testcontainers.ContainerCustomizer) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	image, roles := harness.IntegrationImages(t)
	base := append(slices.Clone(roles), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(2).WithOSDCount(1).WithPoolDefaults(1, 1)), ceph.WithOSDStorage(ceph.OSDStorage{}.WithObjectStore(ceph.OSDMemStore).WithBlockSize(256<<20)), legacyPoolFlags(t),
		ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithMessengerMode(ceph.MessengerV2Only).WithMessengerPolicy(ceph.MessengerPolicy{Monitors: modeCRC, Managers: modeCRC, OSDs: modeCRC})))
	base = append(base, extra...)
	auth = profileAuth(t, ctx, image, base, auth)
	cluster, _ := harness.NewServiceClusterWithOptions(t, image, append(base, ceph.WithAuthConfig(auth))...)
	waitProfileTopology(t, ctx, cluster, 3, 1)
	checkMessengerV2Only(t, ctx, cluster)
	checkProfileCiphers(t, ctx, cluster, auth)
	monsAndMgrs := slices.DeleteFunc(profileDaemons(t, cluster), func(daemon string) bool { return strings.HasPrefix(daemon, "osd.") })
	waitEffectiveMode(t, ctx, cluster, "ms_mon_service_mode", "crc", monsAndMgrs...)
	waitEffectiveMode(t, ctx, cluster, "ms_service_mode", "crc", "osd.0")
	if got := authEntityKeyType(t, ctx, cluster, "osd.0"); got != auth.KeyType {
		t.Fatalf("osd.0 has a %s key, want %s", got, auth.KeyType)
	}

	installCRUSHMap(t, ctx, cluster, legacyCRUSHMap)
	assertLegacyCRUSHMap(t, ctx, cluster)
	pool, err := cluster.CreatePool(ctx, ceph.PoolConfig{Name: "tc-msgr-profile", PGNum: 1, Replicas: 1, MinSize: 1, NoHashPSPool: true, Application: "rados"})
	if err != nil {
		t.Fatal(err)
	}
	if err := harness.ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	checkMemStoreLegacyPool(t, ctx, cluster, pool.Name)

	crc := startPolicyClient(t, ctx, cluster, "crc", cluster.WithClient(
		ceph.ClientContainerOptions{}.WithMessengerPolicy(ceph.ClientMessengerPolicy{MonitorsAndManagers: modeCRC, OtherDaemons: modeCRC})))
	secure := startPolicyClient(t, ctx, cluster, "secure", cluster.WithClient(
		ceph.ClientContainerOptions{}.WithMessengerPolicy(ceph.ClientMessengerPolicy{MonitorsAndManagers: modeSecure, OtherDaemons: modeSecure})))
	crc.expect(t, ctx, "crc only", "accepted", "mon", "stat")
	crc.expect(t, ctx, "crc only", "accepted", "pg", "stat")
	crc.expect(t, ctx, "crc only", "accepted", "tell", "osd.0", "version")
	secure.expect(t, ctx, "crc only", "rejected", "mon", "stat")
	harness.ExecCommand(t, ctx, crc.ctr, "sh", "-c", "head -c 10513 /dev/urandom > /tmp/object && rados -p "+pool.Name+" put profile /tmp/object && rados -p "+pool.Name+" stat profile && rados -p "+pool.Name+" get profile /tmp/read")
	assertContainerFilesEqual(t, ctx, crc.ctr, "/tmp/object", "/tmp/read")
	checkProfileClientModes(t, ctx, cluster, "mon.a", "crc")
	if harness.StaticFacts(cluster).UsesHostNetwork {
		checkHostProcessReachesDaemons(t, ctx, cluster)
	}
	t.Logf("CRC profile: v2 only, %s keys, legacy CRUSH and pool %s without hashpspool on a MemStore OSD; a CRC-only client wrote and read an object, a secure-only client was refused", auth.KeyType, pool.Name)
}

// testMessengerClientAddressProfile starts three MONs and two MGRs on
// Messenger v2 only with IPv6 or IPv4-mapped IPv6 addresses, and checks the
// addresses and a client.
func testMessengerClientAddressProfile(t *testing.T, family ceph.AddressFamily) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	image, roles := harness.IntegrationImages(t)
	base := append(slices.Clone(roles), ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(2).WithNoInitialOSDs()),
		ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithMessengerMode(ceph.MessengerV2Secure).WithAddressFamily(family)))
	auth := profileAuth(t, ctx, image, base, ceph.AuthConfig{KeyType: ceph.CipherAES256K, MonTicketTTL: 12 * time.Second, ServiceTicketTTL: 12 * time.Second})
	cluster, client := harness.NewServiceClusterWithOptions(t, image, append(base, ceph.WithAuthConfig(auth))...)
	waitProfileTopology(t, ctx, cluster, 3, 1)
	checkMessengerV2Only(t, ctx, cluster)
	checkProfileAddressFamily(t, ctx, cluster, family)
	checkProfileCiphers(t, ctx, cluster, auth)
	harness.ExecCommand(t, ctx, client, "ceph", "--connect-timeout", "10", "pg", "stat")
}

// testMessengerClientWithoutKeyTypes runs the secure profile on an image
// without key types: AES256K is refused before any daemon starts, and the
// AES profile works.
func testMessengerClientWithoutKeyTypes(t *testing.T, image string) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	base := []testcontainers.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithMonitorCount(3).WithManagerCount(2).WithNoInitialOSDs()),
		ceph.WithNetworkConfig(ceph.NetworkConfig{}.WithMessengerMode(ceph.MessengerV2Secure))}
	if imageHasKeyTypes(t, ctx, image) {
		t.Fatalf("negative control lost its property: ceph-authtool of %s has --key-type", image)
	}
	auth := profileAuth(t, ctx, image, base, ceph.AuthConfig{KeyType: ceph.CipherAES256K, MonTicketTTL: 12 * time.Second, ServiceTicketTTL: 12 * time.Second})
	cluster, _ := harness.NewServiceClusterWithOptions(t, image, append(base, ceph.WithAuthConfig(auth))...)
	waitProfileTopology(t, ctx, cluster, 3, 1)
	checkMessengerV2Only(t, ctx, cluster)
	checkProfileCiphers(t, ctx, cluster, auth)
	checkProfileTickets(t, ctx, cluster, 12, 12)
	createProfileIdentities(t, ctx, cluster, ceph.CipherAES)
	t.Logf("Ceph %s: v2-only secure profile with three MONs, two MGRs and AES keys", harness.StaticFacts(cluster).CephVersion)
}

// checkHostProcessReachesDaemons dials every address that the MON, MGR and
// OSD maps advertise from the test process itself, not from a container, and
// reads the Messenger v2 banner that the daemon sends first.
func checkHostProcessReachesDaemons(t *testing.T, ctx context.Context, cluster *ceph.Container) {
	t.Helper()
	native, err := harness.ObserveCluster(cluster).DaemonAddresses(ctx)
	if err != nil || native.ActiveManager == nil || len(native.ActiveManager.Addrs) == 0 {
		t.Fatalf("daemon addresses: %+v, %v", native, err)
	}
	endpoints := map[string]string{}
	add := func(name string, vector []ceph.EntityAddress) {
		for _, entry := range vector {
			endpoints[entry.Addr] = name
		}
	}
	add("mgr."+native.ActiveManager.Name, native.ActiveManager.Addrs)
	for _, mon := range native.Monitors {
		add("mon."+mon.Name, mon.Addrs)
	}
	for _, osd := range native.OSDs {
		add(fmt.Sprintf("osd.%d", osd.ID), slices.Concat(osd.Public, osd.Cluster, osd.HeartbeatFront, osd.HeartbeatBack))
	}
	var dialer net.Dialer
	for address, name := range endpoints {
		dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		conn, err := dialer.DialContext(dialCtx, "tcp", address)
		cancel()
		if err != nil {
			t.Fatalf("the test process cannot reach %s at %s: %v", name, address, err)
		}
		banner := make([]byte, 8)
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		_, err = io.ReadFull(conn, banner)
		_ = conn.Close()
		if err != nil || string(banner) != "ceph v2\n" {
			t.Fatalf("%s at %s sent %q: %v", name, address, banner, err)
		}
	}
	t.Logf("the test process read the Messenger v2 banner from %d advertised daemon addresses", len(endpoints))
}

// profileDaemons names every owned MON, MGR and OSD.
func profileDaemons(t testing.TB, cluster *ceph.Container) []string {
	var daemons []string
	for _, mon := range clusteraccess.Monitors(t, cluster) {
		daemons = append(daemons, "mon."+mon.DaemonName)
	}
	for _, mgr := range clusteraccess.Managers(t, cluster) {
		daemons = append(daemons, "mgr."+mgr.DaemonName)
	}
	for _, osd := range clusteraccess.OSDs(t, cluster) {
		daemons = append(daemons, fmt.Sprintf("osd.%d", osd.ID))
	}
	return daemons
}
