//go:build all || (integration && features)

package rgw_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1" // #nosec G505 -- RGW's IAM thumbprint format.
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/integration/harness"
	"github.com/JSYoo5B/ceph-testcontainers-go/override"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/moby/moby/api/types/container"
	dockerNet "github.com/moby/moby/api/types/network"
	tc "github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/network"
	"github.com/testcontainers/testcontainers-go/wait"
)

// Keep the service on a private bridge even for host RGW. Publish only
// loopback ports and retain the mapping when the container restarts.
func servicePort(t *testing.T, port string) (string, tc.ContainerCustomizer) {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_, hostPort, _ := net.SplitHostPort(addr)
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	return addr, tc.WithHostConfigModifier(func(h *container.HostConfig) {
		if h.PortBindings == nil {
			h.PortBindings = dockerNet.PortMap{}
		}
		h.PortBindings[dockerNet.MustParsePort(port+"/tcp")] = []dockerNet.PortBinding{{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: hostPort}}
	})
}

func serviceCluster(t *testing.T, host bool) *ceph.Container {
	opts := []tc.ContainerCustomizer{ceph.WithClusterConfig(ceph.ClusterConfig{}.WithOSDCount(1))}
	if host {
		opts = append(opts, ceph.WithHostNetwork())
	}
	cluster, _ := harness.NewServiceCluster(t, opts...)
	return cluster
}

func serviceSetting(t *testing.T, ctx context.Context, c *ceph.Container, name, value string) {
	change, err := override.SetConfig(ctx, c, ceph.ConfigSetting{Section: "client.admin", Name: name, Value: value})
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if change.Restore(cleanup) != nil {
			t.Errorf("restore %s", name)
		}
	})
	if err != nil {
		t.Fatalf("set %s", name)
	}
}

func serviceGateway(t *testing.T, ctx context.Context, c *ceph.Container) (*rgw.Gateway, harness.S3HTTPClient) {
	g, err := rgw.Start(ctx, c, rgw.Config{SkipUserCreation: true})
	if err != nil {
		t.Fatal(err)
	}
	endpoint, err := g.S3Endpoint(ctx)
	if err != nil {
		t.Fatal(err)
	}
	user, err := g.CreateUser(ctx, rgw.UserConfig{ID: "tc-owner"})
	if err != nil {
		t.Fatal("create owner")
	}
	access, secret, err := user.CreationKey().Credentials()
	if err != nil {
		t.Fatal("read owner credentials")
	}
	return g, harness.S3HTTPClient{Endpoint: endpoint, Region: g.Region, AccessKey: access, SecretKey: secret, HTTP: &http.Client{Timeout: 2 * time.Minute}}
}

type testRealm struct {
	tc.Container
	local, issuer, secret string
}

func startRealm(t *testing.T, ctx context.Context, c *ceph.Container, host bool) testRealm {
	local, binding := servicePort(t, "8080")
	r := testRealm{local: "http://" + local, secret: rand.Text()}
	base := "http://tc-idp:8080"
	opts := []tc.ContainerCustomizer{tc.WithExposedPorts("8080/tcp"), binding}
	if host {
		base = r.local
	} else {
		opts = append(opts, network.WithNetworkName([]string{"tc-idp"}, harness.StaticFacts(c).NetworkName))
	}
	r.issuer = base + "/realms/test"
	var clients []string
	for _, id := range []string{"service", "other", "short"} {
		lifetime := "600"
		audience := id
		if id == "short" {
			lifetime = "10"
			audience = "service"
		}
		clients = append(clients, fmt.Sprintf(`{"clientId":%q,"secret":%q,"serviceAccountsEnabled":true,"fullScopeAllowed":false,"attributes":{"access.token.lifespan":%q},"protocolMappers":[{"name":"audience","protocol":"openid-connect","protocolMapper":"oidc-audience-mapper","config":{"included.custom.audience":%q,"access.token.claim":"true"}}]}`, id, r.secret, lifetime, audience))
	}
	realm := `{"realm":"test","enabled":true,"clients":[` + strings.Join(clients, ",") + `]}`
	opts = append(opts, tc.WithEnv(map[string]string{"KC_HOSTNAME": base, "KC_BOOTSTRAP_ADMIN_USERNAME": "admin", "KC_BOOTSTRAP_ADMIN_PASSWORD": r.secret}), tc.WithFiles(tc.ContainerFile{Reader: strings.NewReader(realm), ContainerFilePath: "/opt/keycloak/data/import/test-realm.json", FileMode: 0o644}), tc.WithCmd("start-dev", "--import-realm"), tc.WithWaitStrategy(wait.ForHTTP("/realms/test/.well-known/openid-configuration").WithPort("8080/tcp").WithStartupTimeout(2*time.Minute)))
	var err error
	r.Container, err = tc.Run(ctx, "quay.io/keycloak/keycloak:26.8.4", opts...)
	tc.CleanupContainer(t, r.Container)
	if err != nil {
		t.Fatal("start test realm")
	}
	return r
}

func (r testRealm) token(t *testing.T, ctx context.Context, id string) string {
	form := url.Values{"client_id": {id}, "client_secret": {r.secret}, "grant_type": {"client_credentials"}}
	resp := harness.RGWBackendDo(t, http.DefaultClient, formRequest(t, ctx, r.local+"/realms/test/protocol/openid-connect/token", form))
	var value struct {
		Token string `json:"access_token"`
	}
	if json.Unmarshal(resp.Body, &value) != nil || value.Token == "" {
		t.Fatalf("issue %s token: HTTP %d", id, resp.Code)
	}
	return value.Token
}

func formRequest(t *testing.T, ctx context.Context, endpoint string, form url.Values) *http.Request {
	req, err := http.NewRequestWithContext(ctx, "POST", endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		t.Fatal("create form request")
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return req
}

func (r testRealm) thumbprint(t *testing.T, ctx context.Context) string {
	req, err := http.NewRequestWithContext(ctx, "GET", r.local+"/realms/test/protocol/openid-connect/certs", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp := harness.RGWBackendDo(t, http.DefaultClient, req)
	var jwks struct {
		Keys []struct {
			Use string
			X5C []string
		}
	}
	if json.Unmarshal(resp.Body, &jwks) != nil {
		t.Fatal("read JWKS")
	}
	for _, key := range jwks.Keys {
		if key.Use == "sig" && len(key.X5C) > 0 {
			der, err := base64.StdEncoding.DecodeString(key.X5C[0])
			if err != nil {
				t.Fatal("decode signing certificate")
			}
			return fmt.Sprintf("%x", sha1.Sum(der)) // #nosec G401 -- IAM requires SHA-1.
		}
	}
	t.Fatal("no signing certificate")
	return ""
}

func serviceAction(t *testing.T, ctx context.Context, s harness.S3HTTPClient, service, action string, form url.Values, want int) []byte {
	form.Set("Action", action)
	req := formRequest(t, ctx, s.Endpoint+"/", form)
	harness.S3FeatureSign(req, s, []byte(form.Encode()), time.Now().UTC(), service)
	resp := harness.RGWBackendDo(t, s.HTTP, req)
	if resp.Code != want {
		var e struct {
			Code string `xml:"Error>Code"`
		}
		_ = xml.Unmarshal(resp.Body, &e)
		t.Fatalf("%s: HTTP %d %s, want %d", action, resp.Code, e.Code, want)
	}
	return resp.Body
}

type webService struct {
	s3Probe
	arn string
}
type webResult struct {
	Status                      int
	Code, Role, Outcome, SHA256 string
}

func (s webService) command(ctx context.Context, token, operation string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, s.path, append([]string{"-endpoint", s.endpoint, "-region", s.region, "-role-arn", s.arn, "-bucket", "tc-web", "-object", "allowed", "-operation", operation}, args...)...)
	cmd.Env = []string{"TC_WEB_TOKEN=" + token}
	return cmd
}

func (s webService) exchange(t *testing.T, ctx context.Context, token string, want int) webResult {
	t.Helper()
	data, err := s.command(ctx, token, "get").Output()
	var result webResult
	if err != nil || json.Unmarshal(data, &result) != nil {
		t.Fatal("web identity probe failed")
	}
	if result.Status != want || (want == 0 && (result.Role != "assumed" || result.Outcome != "accepted" || result.SHA256 != fmt.Sprintf("%x", sha256.Sum256([]byte("data"))))) || (want != 0 && result.Role != "") {
		t.Fatalf("web identity: status %d code %s role %s outcome %s, want status %d", result.Status, result.Code, result.Role, result.Outcome, want)
	}
	return result
}

func testWebIdentity(t *testing.T, host bool) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Minute)
	defer cancel()
	cluster := serviceCluster(t, host)
	r := startRealm(t, ctx, cluster, host)
	serviceSetting(t, ctx, cluster, "rgw_sts_key", rgwRolesSTSKey(t, ctx, cluster))
	serviceSetting(t, ctx, cluster, "rgw_s3_auth_use_sts", "true")
	g, s := serviceGateway(t, ctx, cluster)
	probe := buildS3Probe(t, ctx, s.Endpoint, s.Region)
	s.Request(t, ctx, "PUT", "/tc-web", nil, 200)
	for _, key := range []string{"allowed", "excluded"} {
		s.Request(t, ctx, "PUT", "/tc-web/"+key, []byte("data"), 200)
	}
	thumb := r.thumbprint(t, ctx)
	create := url.Values{"Url": {r.issuer}, "ClientIDList.member.1": {"service"}, "ThumbprintList.member.1": {thumb}}
	serviceAction(t, ctx, s, "iam", "CreateOpenIDConnectProvider", create, 403)
	if _, err := g.Admin(ctx, "caps", "add", "--uid", "tc-owner", "--caps", "oidc-provider=*"); err != nil {
		t.Fatal("grant provider capability")
	}
	defer func() {
		if _, err := g.Admin(ctx, "caps", "rm", "--uid", "tc-owner", "--caps", "oidc-provider=*"); err != nil {
			t.Error("remove capability")
		}
	}()
	body := serviceAction(t, ctx, s, "iam", "CreateOpenIDConnectProvider", create, 200)
	var registration struct {
		ARN string `xml:"CreateOpenIDConnectProviderResult>OpenIDConnectProviderArn"`
	}
	if xml.Unmarshal(body, &registration) != nil || registration.ARN == "" {
		t.Fatal("missing provider ARN")
	}
	provider := url.Values{"OpenIDConnectProviderArn": {registration.ARN}}
	defer serviceAction(t, ctx, s, "iam", "DeleteOpenIDConnectProvider", provider, 200)
	readback := serviceAction(t, ctx, s, "iam", "GetOpenIDConnectProvider", provider, 200)
	if !bytes.Contains(readback, []byte("service")) || !strings.Contains(strings.ToLower(string(readback)), thumb) {
		t.Fatal("provider readback differs")
	}
	token := r.token(t, ctx, "service")
	payload, err := base64.RawURLEncoding.DecodeString(strings.Split(token, ".")[1])
	var claims struct{ Sub, Iss string }
	if err != nil || json.Unmarshal(payload, &claims) != nil || claims.Sub == "" || claims.Iss != r.issuer {
		t.Fatal("unexpected issuer or subject")
	}
	role := func(name, claim, value string) webService {
		if claim == "app_id" {
			value = `["service","other"]`
		} else {
			value = fmt.Sprintf("%q", value)
		}
		trust := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Federated":%q},"Action":"sts:AssumeRoleWithWebIdentity","Condition":{"StringEquals":{%q:%s}}}]}`, registration.ARN, strings.TrimPrefix(r.issuer, "http://")+":"+claim, value)
		read := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::tc-web/allowed"}]}`
		handle, err := g.CreateRole(ctx, rgw.RoleConfig{Name: name, TrustPolicy: trust, Policies: []rgw.RolePolicy{{Name: "read", Document: read}}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
			defer stop()
			if handle.Remove(cleanup) != nil {
				t.Error("remove web role")
			}
		})
		arn, err := handle.ARN()
		doc := rgwRoleDocument(t, ctx, g, name)
		if err != nil || doc.ARN != arn || doc.Trust != trust {
			t.Fatal("role readback differs")
		}
		return webService{probe, arn}
	}
	service := role("web-app", "app_id", "service")
	service.exchange(t, ctx, token, 0)
	data, err := service.command(ctx, token, "put").Output()
	var write webResult
	if err != nil || json.Unmarshal(data, &write) != nil || write.Role != "assumed" || write.Outcome != "refused" || write.Status != 403 {
		t.Fatal("expected denied write")
	}
	role("web-sub", "sub", claims.Sub).exchange(t, ctx, token, 0)
	role("web-deny", "sub", "different").exchange(t, ctx, token, 403)
	parts := strings.Split(token, ".")
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(signature) == 0 {
		t.Fatal("missing signature")
	}
	signature[0] ^= 1
	parts[2] = base64.RawURLEncoding.EncodeToString(signature)
	for _, bad := range []string{strings.Join(parts, "."), r.token(t, ctx, "other")} {
		service.exchange(t, ctx, bad, 403)
		service.exchange(t, ctx, token, 0)
	}
	short := r.token(t, ctx, "short")
	service.exchange(t, ctx, short, 0)
	var expiry struct{ Exp int64 }
	encoded, err := base64.RawURLEncoding.DecodeString(strings.Split(short, ".")[1])
	if err != nil || json.Unmarshal(encoded, &expiry) != nil || expiry.Exp == 0 || time.Until(time.Unix(expiry.Exp, 0)) > 15*time.Second {
		t.Fatal("expected short token lifetime")
	}
	select {
	case <-time.After(time.Until(time.Unix(expiry.Exp+1, 0))):
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	service.exchange(t, ctx, short, 403)
	service.exchange(t, ctx, token, 0)
}
