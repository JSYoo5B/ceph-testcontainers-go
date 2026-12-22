package mirror

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/google/uuid"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

func TestRBDMirrorScopeAndNamespaceDefaults(t *testing.T) {
	for _, tc := range []struct {
		config Config
		scope  Scope
		mode   Mode
	}{
		{Config{Pool: "images"}, ScopeImage, ModeSnapshot},
		{Config{Pool: "images", Scope: ScopePool}, ScopePool, ModeJournal},
		{Config{Pool: "images", Scope: ScopeImage, Mode: ModeJournal}, ScopeImage, ModeJournal},
		{Config{Pool: "images", Scope: ScopePool, SourceNamespace: "ns-a"}, ScopePool, ModeJournal},
		{Config{Pool: "images", DestinationNamespace: "ns-b"}, ScopeImage, ModeSnapshot},
	} {
		got, err := normalizeRBDMirrorConfig(tc.config)
		if err != nil || got.Scope != tc.scope || got.Mode != tc.mode || got.SourceNamespace != tc.config.SourceNamespace || got.DestinationNamespace != tc.config.DestinationNamespace {
			t.Fatalf("normalization changed explicit default namespace semantics: got=%+v error=%v", got, err)
		}
	}
	for _, scope := range []Scope{"namespace", " pool", "pool ", "--force"} {
		if _, err := normalizeRBDMirrorConfig(Config{Pool: "images", Scope: scope}); err == nil {
			t.Errorf("invalid scope %q accepted", scope)
		}
	}
	if _, err := normalizeRBDMirrorConfig(Config{Pool: "images", Scope: ScopePool, Mode: ModeSnapshot}); err == nil {
		t.Fatal("pool scope accepted snapshot mode")
	}
	for _, namespace := range []string{"--force", ".hidden", "n/s", "n@s", " ns", "ns ", "n\x00", strings.Repeat("n", 129)} {
		for _, source := range []bool{true, false} {
			config := Config{Pool: "images"}
			if source {
				config.SourceNamespace = namespace
			} else {
				config.DestinationNamespace = namespace
			}
			if _, err := normalizeRBDMirrorConfig(config); err == nil {
				t.Errorf("invalid namespace %q accepted", namespace)
			}
		}
	}
}

// Ceph 19 has neither init-only nor remote namespace mapping. The default
// namespace is prepared in image mode and the native reply omits the remote.
func TestRBDMirrorNamespacePolicyOnCeph19(t *testing.T) {
	steps, err := planRBDMirrorSite(nil, "ns-a", "ns-a", "source", ScopeImage, nativeRBDMirrorPolicy{Mode: "disabled"}, nativeRBDMirrorPolicy{Mode: "disabled"}, true)
	if err != nil {
		t.Fatal(err)
	}
	if len(steps) != 2 || steps[0].mode != "image" || steps[0].namespace != "" || !steps[0].legacy || steps[1].mode != "image" || steps[1].namespace != "ns-a" || !steps[1].legacy {
		t.Fatalf("Ceph 19 steps = %+v", steps)
	}
	if remote := legacyRBDRemoteNamespace("image", nil, "ns-a"); remote == nil || *remote != "ns-a" {
		t.Fatalf("legacy remote namespace = %v", remote)
	}
	if remote := legacyRBDRemoteNamespace("disabled", nil, "ns-a"); remote != nil {
		t.Fatal("disabled policy gained a remote namespace")
	}
	explicit := "ns-b"
	if remote := legacyRBDRemoteNamespace("pool", &explicit, "ns-a"); remote != &explicit {
		t.Fatal("native remote namespace was replaced")
	}
}

func TestRBDMirrorNamespacePolicyPlannerPreservesDefaultAndExistingScope(t *testing.T) {
	disabled := nativeRBDMirrorPolicy{Mode: "disabled"}
	remote := "ns-b"
	for _, mode := range []string{"disabled", "init-only", "image", "pool"} {
		base := disabled
		if mode != "disabled" {
			base = nativeRBDMirrorPolicy{Mode: mode, MirrorUUID: testMirrorUUID("base-uuid"), RemoteNamespace: stringPointer(""), SiteName: "source"}
		}
		steps, err := planRBDMirrorSite(nil, "ns-a", remote, "source", ScopePool, base, disabled, false)
		if err != nil {
			t.Fatal(err)
		}
		want := 1
		if mode == "disabled" {
			want = 2
			if steps[0].mode != "init-only" || steps[0].namespace != "" {
				t.Fatal("disabled default namespace was not prepared as init-only")
			}
		}
		if len(steps) != want || steps[len(steps)-1].namespace != "ns-a" || steps[len(steps)-1].remote != remote || steps[len(steps)-1].mode != "pool" {
			t.Fatalf("default mode %q was unnecessarily changed: %+v", mode, steps)
		}
	}
	base := nativeRBDMirrorPolicy{Mode: "init-only", MirrorUUID: testMirrorUUID("base-uuid"), RemoteNamespace: stringPointer(""), SiteName: "source"}
	selected := nativeRBDMirrorPolicy{Mode: "pool", MirrorUUID: testMirrorUUID("namespace-uuid"), RemoteNamespace: &remote}
	steps, err := planRBDMirrorSite(nil, "ns-a", remote, "source", ScopePool, base, selected, false)
	if err != nil || len(steps) != 0 {
		t.Fatalf("matching policy must be unchanged: %+v %v", steps, err)
	}
	for _, tc := range []struct{ mode, remote, site string }{{"image", "ns-b", "source"}, {"pool", "other", "source"}, {"pool", "ns-b", "other-site"}} {
		selected.Mode, selected.RemoteNamespace, base.SiteName = tc.mode, stringPointer(tc.remote), tc.site
		if _, err := planRBDMirrorSite(nil, "ns-a", "ns-b", "source", ScopePool, base, selected, false); err == nil {
			t.Fatalf("existing scope/mapping/site was implicitly reconfigured: %+v", tc)
		}
	}
}

func TestRBDMirrorNamespaceProvisionUsesExplicitEmptyRemote(t *testing.T) {
	source, destination := newRBDNamespacePolicyFixture(), newRBDNamespacePolicyFixture()
	link := &Container{pair: rbdMirrorPair{sourceClient: source, destinationClient: destination, config: Config{
		Pool: "images", Scope: ScopePool, SourceNamespace: "ns-a", SourceSite: "source", DestinationSite: "destination",
	}}}
	if err := link.pair.provisionPolicies(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(source.mutations) != 2 || len(destination.mutations) != 1 {
		t.Fatalf("unexpected scope mutations: source=%v destination=%v", source.mutations, destination.mutations)
	}
	if !slices.Equal(source.mutations[0], []string{"rbd", "mirror", "pool", "enable", "--site-name", "source", "images", "init-only"}) || !slices.Equal(source.mutations[1], []string{"rbd", "mirror", "pool", "enable", "--site-name", "source", "images/ns-a", "pool", "--remote-namespace", ""}) || !slices.Equal(destination.mutations[0], []string{"rbd", "mirror", "pool", "enable", "--site-name", "destination", "images", "pool", "--remote-namespace", "ns-a"}) {
		t.Fatalf("default namespace was treated as an omitted mapping: source=%v destination=%v", source.mutations, destination.mutations)
	}
	// Repeating composition preserves matching policy, UUIDs and enrollment.
	if err := link.pair.provisionPolicies(t.Context()); err != nil || len(source.mutations) != 2 || len(destination.mutations) != 1 {
		t.Fatalf("matching policies were rewritten: error=%v", err)
	}
}

// A mapping between differently named namespaces needs --remote-namespace in
// the rbd of both setup clients and of both clusters' client toolkits, whatever
// their release numbers say. The refusal names the side that lacks it.
func TestRBDNamespaceMappingRefusalNamesTheSideThatLacksIt(t *testing.T) {
	for name, tc := range map[string]struct {
		source, destination string
		// squid lists the rbd that lack the option: "source", "destination",
		// "source client" or "destination client".
		squid                  []string
		target, version, image string
	}{
		"Squid destination": {source: "20.2.4", destination: "19.2.5", squid: []string{"destination", "destination client"},
			target: "destination cluster", version: "19.2.5", image: "sha256:destination"},
		"Squid source": {source: "19.2.5", destination: "20.2.4", squid: []string{"source", "source client"},
			target: "source cluster", version: "19.2.5", image: "sha256:source"},
		"setup client without the option": {source: "20.2.4", destination: "20.2.4", squid: []string{"destination client"},
			target: "destination setup client", image: "sha256:destination-client"},
		"stripped Tentacle cluster": {source: "20.2.4", destination: "20.2.4", squid: []string{"destination"},
			target: "destination cluster", version: "20.2.4", image: "sha256:destination"},
		"backported Squid": {source: "19.2.5", destination: "19.2.5"},
		"both sides able":  {source: "20.2.4", destination: "20.2.4"},
	} {
		t.Run(name, func(t *testing.T) {
			fixture := func(role string) *rbdNamespacePolicyFixture {
				f := newRBDNamespacePolicyFixture()
				f.squidRBD, f.image = slices.Contains(tc.squid, role), "sha256:"+strings.ReplaceAll(role, " ", "-")
				return f
			}
			source, destination := fixture("source client"), fixture("destination client")
			sourceCluster := testhelper.TestCluster(fixture("source"), testhelper.TestConfig{})
			destinationCluster := testhelper.TestCluster(fixture("destination"), testhelper.TestConfig{})
			testhelper.TestSetCephVersion(sourceCluster, tc.source)
			testhelper.TestSetCephVersion(destinationCluster, tc.destination)
			link := &Container{pair: rbdMirrorPair{sourceClient: source, destinationClient: destination, config: Config{
				Pool: "images", Scope: ScopeImage, SourceNamespace: "ns-a", DestinationNamespace: "ns-b", SourceSite: "source", DestinationSite: "destination",
				Source: sourceCluster, Destination: destinationCluster,
			}}}
			if err := link.pair.detectNamespaceMapping(t.Context()); err != nil {
				t.Fatal(err)
			}
			err := link.pair.provisionPolicies(t.Context())
			if tc.target == "" {
				if err != nil || len(destination.mutations) == 0 || !slices.Contains(destination.mutations[len(destination.mutations)-1], "--remote-namespace") {
					t.Fatalf("a supported mapping returned %v after %v", err, destination.mutations)
				}
				return
			}
			var refusal *ceph.OperationError
			if !errors.As(err, &refusal) || refusal.Kind != ceph.ErrUnsupported || !errors.Is(err, ceph.ErrUnsupported) || refusal.Target != tc.target ||
				refusal.Version != tc.version || refusal.Capability != "RBD remote namespace mapping" || refusal.Image != tc.image ||
				!strings.Contains(err.Error(), `mirroring RBD namespace "ns-`) || !strings.Contains(err.Error(), "rbd-mirror, cls_rbd and librbd") {
				t.Fatalf("refusal = %v (%+v)", err, refusal)
			}
			if len(source.mutations) != 0 || len(destination.mutations) != 0 {
				t.Fatalf("a refused mapping changed source=%v destination=%v", source.mutations, destination.mutations)
			}
		})
	}
}

func TestRBDMirrorNamespaceProvisionRejectsBothEndpointsBeforeMutation(t *testing.T) {
	for _, scenario := range []string{"destination scope", "destination mapping", "site on another pool", "outside edit", "bad readback"} {
		t.Run(scenario, func(t *testing.T) {
			source, destination := newRBDNamespacePolicyFixture(), newRBDNamespacePolicyFixture()
			link := &Container{pair: rbdMirrorPair{sourceClient: source, destinationClient: destination, config: Config{
				Pool: "images", Scope: ScopePool, SourceNamespace: "ns-a", DestinationNamespace: "ns-b", SourceSite: "source", DestinationSite: "destination",
			}}}
			switch scenario {
			case "destination scope":
				destination.policies["images/ns-b"] = nativeRBDMirrorPolicy{Mode: "image", MirrorUUID: testMirrorUUID("uuid"), RemoteNamespace: stringPointer("ns-a")}
			case "destination mapping":
				destination.policies["images/ns-b"] = nativeRBDMirrorPolicy{Mode: "pool", MirrorUUID: testMirrorUUID("uuid"), RemoteNamespace: stringPointer("other")}
			case "site on another pool":
				destination.site = "existing-other-site"
			case "outside edit":
				source.beforeInfo = func(c *rbdNamespacePolicyFixture, spec string, count int) {
					if spec == "images" && count == 2 {
						c.policies[spec] = nativeRBDMirrorPolicy{Mode: "image", MirrorUUID: testMirrorUUID("outside-uuid"), RemoteNamespace: stringPointer(""), SiteName: "source"}
					}
				}
			case "bad readback":
				source.falseSuccess = true
			}
			if err := link.pair.provisionPolicies(t.Context()); err == nil {
				t.Fatal("incompatible or changed native policy accepted")
			}
			wantSource := 0
			if scenario == "bad readback" {
				wantSource = 1
			}
			if len(source.mutations) != wantSource || len(destination.mutations) != 0 {
				t.Fatalf("preflight/guard failed to contain mutation: source=%v destination=%v", source.mutations, destination.mutations)
			}
		})
	}
}

func TestRBDMirrorNamespacePartialSetupCanBeReadAfterLostReply(t *testing.T) {
	source, destination := newRBDNamespacePolicyFixture(), newRBDNamespacePolicyFixture()
	source.lostReply = true
	link := &Container{pair: rbdMirrorPair{sourceClient: source, destinationClient: destination, config: Config{Pool: "images", Scope: ScopePool, SourceSite: "source", DestinationSite: "destination"}}}
	if err := link.pair.provisionPolicies(t.Context()); err == nil {
		t.Fatal("lost native reply unexpectedly succeeded")
	}
	status, err := link.PolicyStatus(t.Context())
	if err != nil || status.Source.Mode != "pool" || status.Source.RemoteNamespace != "" || status.Source.MirrorUUID == "" || status.Destination.Mode != "disabled" {
		t.Fatalf("partial native state was hidden or rolled back: %+v %v", status, err)
	}
	source.lostReply = false
	if err := link.pair.provisionPolicies(t.Context()); err != nil || len(source.mutations) != 1 || len(destination.mutations) != 1 {
		t.Fatalf("reconciliation rewrote completed native policy: source=%v destination=%v error=%v", source.mutations, destination.mutations, err)
	}
}

func TestRBDMirrorNamespaceReadRequiresNativeModeUUIDAndRemote(t *testing.T) {
	const mirrorUUID = "4f0c2d64-8e0d-4b5e-9c41-6d1c3f6b2a10"
	for _, data := range []string{`{`, `{}`, `{"mode":"unexpected"}`, `{"mode":"pool","mirror_uuid":"` + mirrorUUID + `"}`, `{"mode":"image","remote_namespace":""}`,
		`{"mode":"image","mirror_uuid":"uuid","remote_namespace":""}`, `{"mode":"image","mirror_uuid":"00000000-0000-0000-0000-000000000000","remote_namespace":""}`,
		`{"mode":"image","mirror_uuid":"4F0C2D64-8E0D-4B5E-9C41-6D1C3F6B2A10","remote_namespace":""}`,
		`{"mode":"image","mode":"image","mirror_uuid":"` + mirrorUUID + `","remote_namespace":""}`, `{"mode":"image","mirror_uuid":"` + mirrorUUID + `","remote_namespace":""} {}`} {
		client := newRBDNamespacePolicyFixture()
		client.infoOverride = data
		if _, _, err := rbdSetupRead.policy(t.Context(), client, "images", "ns-a", false); err == nil {
			t.Errorf("incomplete, non-canonical or malformed native policy accepted: %s", data)
		}
	}
	client := newRBDNamespacePolicyFixture()
	client.infoOverride = `{"mode":"init-only","mirror_uuid":"` + mirrorUUID + `","remote_namespace":""}`
	if _, _, err := rbdSetupRead.policy(t.Context(), client, "images", "ns-a", false); err == nil {
		t.Fatal("named init-only policy accepted")
	}
	// Ceph 19 omits remote_namespace because it pairs only same-named
	// namespaces; only a legacy read fills it and the UUID is still required.
	client = newRBDNamespacePolicyFixture()
	client.infoOverride = `{"mode":"pool","mirror_uuid":"` + mirrorUUID + `"}`
	policy, _, err := rbdSetupRead.policy(t.Context(), client, "images", "ns-a", true)
	if err != nil || policy.RemoteNamespace == nil || *policy.RemoteNamespace != "ns-a" {
		t.Fatalf("Ceph 19 policy = %+v, %v", policy, err)
	}
	client.infoOverride = `{"mode":"pool"}`
	if _, _, err := rbdSetupRead.policy(t.Context(), client, "images", "ns-a", true); err == nil {
		t.Fatal("Ceph 19 policy without UUID accepted")
	}
}

func TestRBDMirrorNamespaceImageEnrollmentAndPoolIdentity(t *testing.T) {
	client := &rbdEnableFixture{info: `{"name":"volume","id":"source","features":["exclusive-lock"]}`, afterEnable: rbdImageStatusInfo("source", "snapshot", "global", true)}
	link := &Container{pair: rbdMirrorPair{sourceClient: client, config: Config{Pool: "images", SourceNamespace: "ns-a", Mode: ModeSnapshot}}}
	if err := link.EnableImage(t.Context(), "volume"); err != nil || len(client.calls) != 3 || client.calls[0][2] != "images/ns-a/volume" || client.calls[1][4] != "images/ns-a/volume" || !slices.Equal(client.calls[0], client.calls[2]) {
		t.Fatalf("enrollment lost source namespace: %v error=%v", client.calls, err)
	}
	client.calls = nil
	link.pair.config.Scope = ScopePool
	link.pair.config.Mode = ModeJournal
	if err := link.EnableImage(t.Context(), "volume"); err == nil || !strings.Contains(err.Error(), "pool-scope") || len(client.calls) != 0 {
		t.Fatal("pool enrollment should require journal features, without per-image enable")
	}
	link.pair.config.Scope = ScopeImage
	link.pair.destinationClient = &rbdEnableFixture{}
	link.closed = true
	if err := link.EnableImage(t.Context(), "volume"); err == nil || !strings.Contains(err.Error(), "terminated") || len(client.calls) != 0 {
		t.Fatal("terminated fixture performed enrollment")
	}
	if _, err := link.PolicyStatus(t.Context()); err == nil || !strings.Contains(err.Error(), "fixture is unavailable or terminated") {
		t.Fatal("terminated fixture reported policy")
	}
	source, destination := newRBDNamespacePolicyFixture(), newRBDNamespacePolicyFixture()
	link = &Container{pair: rbdMirrorPair{config: Config{Pool: "images", Source: &ceph.Container{Container: source}, Destination: &ceph.Container{Container: destination}}, poolIdentities: &rbdMirrorPoolIdentities{source: 42, destination: 42}}}
	if err := link.pair.checkPools(t.Context()); err != nil {
		t.Fatal(err)
	}
	destination.poolID = 43
	if err := link.pair.checkPools(t.Context()); err == nil {
		t.Fatal("same-name replacement pool was adopted")
	}
}

func TestRBDMirrorNativePolicyIdentityGuardsLaterMutations(t *testing.T) {
	for _, scenario := range []string{"source base UUID", "source namespace UUID", "destination namespace UUID", "namespace scope", "namespace mapping", "default mapping", "site identity"} {
		t.Run(scenario, func(t *testing.T) {
			source, destination := newRBDNamespacePolicyFixture(), newRBDNamespacePolicyFixture()
			link := &Container{pair: rbdMirrorPair{sourceClient: source, destinationClient: destination, config: Config{
				Pool: "images", Scope: ScopeImage, SourceNamespace: "ns-a", DestinationNamespace: "ns-b", SourceSite: "source", DestinationSite: "destination",
				Source: &ceph.Container{Container: source}, Destination: &ceph.Container{Container: destination},
			}}}
			if err := link.pair.provisionPolicies(t.Context()); err != nil {
				t.Fatal(err)
			}
			captured := link.pair.policyIdentities
			client, spec := source, "images/ns-a"
			if scenario == "source base UUID" || scenario == "default mapping" {
				spec = "images"
			}
			if scenario == "destination namespace UUID" {
				client, spec = destination, "images/ns-b"
			}
			policy := client.policies[spec]
			switch scenario {
			case "source base UUID", "source namespace UUID", "destination namespace UUID":
				policy.MirrorUUID = testMirrorUUID("same-name-native-replacement")
			case "namespace scope":
				policy.Mode = "pool"
			case "namespace mapping", "default mapping":
				policy.RemoteNamespace = stringPointer("outside-mapping")
			case "site identity":
				source.site = "outside-site"
			}
			client.policies[spec] = policy
			for _, operation := range []struct {
				name string
				call func() error
			}{
				{"EnableImage", func() error { return link.EnableImage(t.Context(), "volume") }},
				{"Rebootstrap", func() error { return link.Rebootstrap(t.Context()) }},
				{"AddDaemon", func() error { _, err := link.AddDaemon(t.Context(), "new"); return err }},
			} {
				if err := operation.call(); err == nil || !strings.Contains(err.Error(), "identity changed") {
					t.Fatalf("%s failed to guard %s before mutation: %v", operation.name, scenario, err)
				}
			}
			status, err := link.PolicyStatus(t.Context())
			if err != nil || status.Source.MirrorUUID == "" || link.pair.policyIdentities != captured || len(source.mutations) != 2 || len(destination.mutations) != 2 {
				t.Fatalf("read-only status adopted replacement policy or hid native state: %+v error=%v", status, err)
			}
			if err := link.pair.checkPolicyIdentities(t.Context()); err == nil {
				t.Fatal("PolicyStatus adopted an outside policy change")
			}
		})
	}
}

func stringPointer(value string) *string { return &value }

type rbdNamespacePolicyFixture struct {
	testcontainers.Container
	policies     map[string]nativeRBDMirrorPolicy
	infoCounts   map[string]int
	mutations    [][]string
	site         string
	poolID       int64
	infoOverride string
	fsid         string
	peers        []rbdMirrorPeer
	falseSuccess bool
	lostReply    bool
	beforeInfo   func(*rbdNamespacePolicyFixture, string, int)
	// squidRBD gives the client an rbd without --remote-namespace.
	squidRBD bool
	// image is the ID of the client's image.
	image string
}

// Inspect reports the client's image.
func (c *rbdNamespacePolicyFixture) Inspect(context.Context) (*container.InspectResponse, error) {
	return &container.InspectResponse{Image: c.image}, nil
}

func newRBDNamespacePolicyFixture() *rbdNamespacePolicyFixture {
	return &rbdNamespacePolicyFixture{policies: make(map[string]nativeRBDMirrorPolicy), infoCounts: make(map[string]int), poolID: 42}
}

func (c *rbdNamespacePolicyFixture) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if clustertest.Supervised(args) {
		return clustertest.Supervise(ctx, args, opts, c.Exec)
	}
	var data []byte
	switch {
	case c.fsid != "" && (slices.Equal(args, []string{"ceph", "--connect-timeout", "5", "fsid"}) || slices.Equal(args, []string{"ceph", "fsid"})):
		data = []byte(c.fsid)
	case slices.Equal(args, []string{"rbd", "help", "mirror", "pool", "enable"}):
		data = []byte("usage: rbd mirror pool enable [--pool <pool>] [--namespace <namespace>] \n  [--site-name <site-name>] \n")
		if !c.squidRBD {
			data = append(data, "  [--remote-namespace <remote-namespace>] \n"...)
		}
	case slices.Equal(args, []string{"ceph", "config-key", "ls", "--format", "json"}):
		data = []byte(`[]`)
		if c.site != "" {
			data = []byte(`["rbd/mirror/site_name"]`)
		}
	case slices.Equal(args, []string{"ceph", "config-key", "get", "rbd/mirror/site_name"}):
		data = []byte(c.site)
	case len(args) > 5 && slices.Equal(args[:4], []string{"rbd", "mirror", "pool", "info"}):
		spec := args[4]
		c.infoCounts[spec]++
		if c.beforeInfo != nil {
			c.beforeInfo(c, spec, c.infoCounts[spec])
		}
		policy := c.policies[spec]
		if policy.Mode == "" {
			policy.Mode = "disabled"
		}
		if policy.Mode != "disabled" && !strings.Contains(spec, "/") {
			policy.SiteName = c.site
		}
		data, _ = json.Marshal(policy)
		if c.peers != nil && !strings.Contains(spec, "/") {
			data, _ = json.Marshal(struct {
				nativeRBDMirrorPolicy
				Peers []rbdMirrorPeer `json:"peers"`
			}{policy, c.peers})
		}
		if c.infoOverride != "" {
			data = []byte(c.infoOverride)
		}
	case len(args) >= 8 && slices.Equal(args[:4], []string{"rbd", "mirror", "pool", "enable"}):
		c.mutations = append(c.mutations, slices.Clone(args))
		if !c.falseSuccess {
			c.site = args[5]
			remote := ""
			if len(args) == 10 {
				remote = args[9]
			}
			c.policies[args[6]] = nativeRBDMirrorPolicy{Mode: args[7], MirrorUUID: testMirrorUUID("native-" + args[6]), RemoteNamespace: &remote}
		}
		if c.lostReply {
			return 0, nil, errors.New("lost native mutation reply")
		}
	case slices.Equal(args, []string{"ceph", "--connect-timeout", "5", "osd", "pool", "ls", "detail", "--format", "json"}):
		data = fmt.Appendf(nil, `[{"pool_id":%d,"pool_name":"images","type":1,"size":2,"min_size":1,"pg_num":8,"crush_rule":0,"pg_autoscale_mode":"off","erasure_code_profile":"","flags_names":"","quota_max_bytes":0,"quota_max_objects":0}]`, c.poolID)
	default:
		return 0, nil, fmt.Errorf("unexpected command %v", args)
	}
	var stream bytes.Buffer
	header := [8]byte{byte(stdcopy.Stdout)}
	binary.BigEndian.PutUint32(header[4:], uint32(len(data)))
	stream.Write(header[:])
	stream.Write(data)
	return 0, bytes.NewReader(stream.Bytes()), nil
}

func TestDecodeLegacyRBDMirrorUUID(t *testing.T) {
	const value = "0f0e5c9a-2b4b-4d4e-9a55-7a1c0e9f1b2c"
	if got, err := decodeLegacyRBDMirrorUUID([]byte(value)); err != nil || got != value {
		t.Fatalf("decode = %q, %v", got, err)
	}
	for name, data := range map[string][]byte{
		"empty":    {},
		"prefixed": append([]byte{byte(len(value)), 0, 0, 0}, value...),
		"newline":  []byte(value + "\n"),
		"not uuid": []byte("abc"),
	} {
		if got, err := decodeLegacyRBDMirrorUUID(data); err == nil {
			t.Fatalf("%s value decoded as %q", name, got)
		}
	}
}

func TestRBDMirrorNamespaceNamesFollowTheRBDResourceRule(t *testing.T) {
	for _, name := range []string{"", "ns", "_n.s-1", strings.Repeat("n", 128)} {
		if _, err := normalizeRBDMirrorScopeAndNamespaces(Config{SourceNamespace: name, DestinationNamespace: name}); err != nil {
			t.Errorf("namespace %q refused: %v", name, err)
		}
	}
	for _, name := range []string{"-ns", ".ns", "n s", "n/s", strings.Repeat("n", 129)} {
		if _, err := normalizeRBDMirrorScopeAndNamespaces(Config{DestinationNamespace: name}); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Errorf("namespace %q: %v, want ErrInvalidRequest", name, err)
		}
		if _, err := (&Container{}).BindNamespace(t.Context(), name, "ns"); err == nil {
			t.Errorf("namespace %q was bound", name)
		}
	}
}

// testMirrorUUID is a canonical, non-nil mirror UUID that stands for name.
func testMirrorUUID(name string) string {
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte(name)).String()
}

func TestMirrorPoolAdmission(t *testing.T) {
	list := func() ([]string, error) { return []string{"present"}, nil }
	err := validateMirrorPool("erasure", "images", "", func() ([]string, error) {
		t.Fatal("queried namespaces on an erasure-coded metadata pool")
		return nil, nil
	})
	if !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("metadata pool: %v", err)
	}
	if err := validateMirrorPool("replicated", "images", "missing", list); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("missing namespace: %v", err)
	}
	for _, ns := range []string{"", "present"} {
		if err := validateMirrorPool("replicated", "images", ns, list); err != nil {
			t.Fatalf("namespace %q: %v", ns, err)
		}
	}
	readErr := errors.New("namespace read failed")
	if err := validateMirrorPool("replicated", "images", "missing", func() ([]string, error) { return nil, readErr }); err != readErr {
		t.Fatalf("namespace read: %v", err)
	}
}
