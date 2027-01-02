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
	"io"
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

// Keep the diagnostic, excluding credentials in form data or Basic auth.
func serviceDiagnostic(message, secret string) string {
	if secret == "" {
		return message
	}
	return strings.NewReplacer(
		secret, "[redacted]",
		url.QueryEscape(secret), "[redacted]",
		base64.StdEncoding.EncodeToString([]byte("tester:"+secret)), "[redacted]",
		base64.StdEncoding.EncodeToString([]byte("admin:"+secret)), "[redacted]",
	).Replace(message)
}

func cleanupService(t *testing.T, ctr *tc.DockerContainer, secret string) {
	t.Helper()
	if ctr == nil {
		return
	}
	tc.CleanupContainer(t, ctr)
	// Registered last so logs are read before removal, even after startup failure.
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		harness.LogContainerTail(t, ctx, ctr, func(message string) string { return serviceDiagnostic(message, secret) })
	})
}

func serviceSetting(t *testing.T, ctx context.Context, c *ceph.Container, name, value string) {
	change, err := override.SetConfig(ctx, c, ceph.ConfigSetting{Section: "client.admin", Name: name, Value: value})
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if change == nil {
			return
		}
		if err := change.Restore(cleanup); err != nil {
			t.Errorf("restore %s: %s", name, serviceDiagnostic(err.Error(), value))
		}
	})
	if err != nil {
		t.Fatalf("set %s: %s", name, serviceDiagnostic(err.Error(), value))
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
		t.Fatalf("create owner: %v", err)
	}
	access, secret, err := user.CreationKey().Credentials()
	if err != nil {
		t.Fatalf("read owner credentials: %v", err)
	}
	return g, harness.S3HTTPClient{Endpoint: endpoint, Region: g.Region, AccessKey: access, SecretKey: secret, HTTP: &http.Client{Timeout: 2 * time.Minute}}
}

type testRealm struct {
	tc.Container
	local, issuer, secret string
	singleKey             bool
}

func startRealm(t *testing.T, ctx context.Context, c *ceph.Container, host bool) testRealm {
	local, binding := servicePort(t, "8080")
	r := testRealm{
		local:     "http://" + local,
		secret:    rand.Text(),
		singleKey: !harness.CapabilitySupported(t, ctx, c, harness.CapabilityRGWThumbprintSelection),
	}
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
	// Early Squid uses the first published certificate. Expose just the
	// signer so the order of signing and encryption keys cannot affect it.
	var components string
	if r.singleKey {
		components = `"components":{"org.keycloak.keys.KeyProvider":[
            {"id":"test-signer","name":"signer","providerId":"rsa-generated","config":{"priority":["100"],"keyUse":["SIG"],"algorithm":["RS256"]}},
            {"name":"hmac","providerId":"hmac-generated","config":{"priority":["100"],"algorithm":["HS512"]}},
            {"name":"aes","providerId":"aes-generated","config":{"priority":["100"]}}
        ]},`
	}
	realm := `{"realm":"test","enabled":true,` + components + `"clients":[` + strings.Join(clients, ",") + `]}`
	opts = append(opts, tc.WithEnv(map[string]string{"KC_HOSTNAME": base, "KC_BOOTSTRAP_ADMIN_USERNAME": "admin", "KC_BOOTSTRAP_ADMIN_PASSWORD": r.secret}), tc.WithFiles(tc.ContainerFile{Reader: strings.NewReader(realm), ContainerFilePath: "/opt/keycloak/data/import/test-realm.json", FileMode: 0o644}), tc.WithCmd("start-dev", "--import-realm"), tc.WithWaitStrategy(wait.ForHTTP("/realms/test/.well-known/openid-configuration").WithPort("8080/tcp").WithStartupTimeout(2*time.Minute)))
	ctr, err := tc.Run(ctx, harness.KeycloakImage, opts...)
	r.Container = ctr
	cleanupService(t, ctr, r.secret)
	if err != nil {
		t.Fatalf("start test realm: %s", serviceDiagnostic(err.Error(), r.secret))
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
	t.Helper()
	req, err := newFormRequest(ctx, endpoint, form)
	if err != nil {
		t.Fatal(err)
	}
	return req
}

func newFormRequest(ctx context.Context, endpoint string, form url.Values) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, "POST", endpoint, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, fmt.Errorf("create form request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return req, nil
}

func (r testRealm) thumbprint(t *testing.T, ctx context.Context, token string) string {
	var header struct{ Kid string }
	raw, err := base64.RawURLEncoding.DecodeString(strings.Split(token, ".")[0])
	if err != nil || json.Unmarshal(raw, &header) != nil || header.Kid == "" {
		t.Fatal("missing signing key ID")
	}
	req, err := http.NewRequestWithContext(ctx, "GET", r.local+"/realms/test/protocol/openid-connect/certs", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp := harness.RGWBackendDo(t, http.DefaultClient, req)
	var jwks struct {
		Keys []struct {
			Kid, Use string
			X5C      []string
		}
	}
	if json.Unmarshal(resp.Body, &jwks) != nil {
		t.Fatal("read JWKS")
	}
	if r.singleKey && len(jwks.Keys) != 1 {
		t.Fatalf("expected only the signing key, got %d published keys", len(jwks.Keys))
	}
	for _, key := range jwks.Keys {
		if key.Kid == header.Kid && key.Use == "sig" && len(key.X5C) > 0 {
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
	t.Helper()
	return sessionAction(t, ctx, s, "", service, action, form, want)
}

func sessionAction(t *testing.T, ctx context.Context, s harness.S3HTTPClient, session, service, action string, form url.Values, want int) []byte {
	t.Helper()
	body, err := sessionRequest(ctx, s, session, service, action, form, want)
	if err != nil {
		t.Fatal(err)
	}
	return body
}

// sessionRequest is sessionAction for a cleanup, which must not call t.Fatal.
func sessionRequest(ctx context.Context, s harness.S3HTTPClient, session, service, action string, form url.Values, want int) ([]byte, error) {
	form.Set("Action", action)
	req, err := newFormRequest(ctx, s.Endpoint+"/", form)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", action, err)
	}
	if session != "" {
		req.Header.Set("X-Amz-Security-Token", session)
	}
	harness.S3FeatureSign(req, s, []byte(form.Encode()), time.Now().UTC(), service)
	resp, err := s.HTTP.Do(req)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", action, err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("%s: read the reply: %w", action, err)
	}
	if resp.StatusCode != want {
		var e struct {
			Code string `xml:"Error>Code"`
		}
		_ = xml.Unmarshal(body, &e)
		return nil, fmt.Errorf("%s: HTTP %d %s, want %d", action, resp.StatusCode, e.Code, want)
	}
	return body, nil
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

func (s webService) run(t *testing.T, ctx context.Context, token, operation string) webResult {
	t.Helper()
	cmd := s.command(ctx, token, operation)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	data, err := cmd.Output()
	if err != nil {
		t.Fatalf("web identity %s probe: %v: %s", operation, err, serviceDiagnostic(stderr.String(), token))
	}
	var result webResult
	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatalf("decode web identity %s result: %v", operation, err)
	}
	result.Code = serviceDiagnostic(result.Code, token)
	return result
}

func (s webService) exchange(t *testing.T, ctx context.Context, token string, want int) webResult {
	t.Helper()
	result := s.run(t, ctx, token, "get")
	if result.Status != want || (want == 0 && (result.Role != "assumed" || result.Outcome != "accepted" || result.SHA256 != fmt.Sprintf("%x", sha256.Sum256([]byte("data"))))) || (want != 0 && result.Role != "") {
		t.Fatalf("web identity: status %d code %s role %s outcome %s, want status %d", result.Status, result.Code, result.Role, result.Outcome, want)
	}
	return result
}

// Early Squid checks the broad roles cap for provider operations. Use
// the IAM policy path with only the three operations this fixture needs.
func assumeProviderRole(t *testing.T, ctx context.Context, g *rgw.Gateway, owner harness.S3HTTPClient, issuer string) (harness.S3HTTPClient, string) {
	t.Helper()
	const trust = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"arn:aws:iam:::user/tc-owner"},"Action":"sts:AssumeRole"}]}`
	// Squid rejects a literal port separator in policy resources. Match
	// that one character while keeping the host, port and realm fixed.
	resource := "arn:aws:iam:::oidc-provider/" + strings.Replace(strings.TrimPrefix(issuer, "http://"), ":", "?", 1)
	policy := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["iam:CreateOIDCProvider","iam:GetOIDCProvider","iam:DeleteOIDCProvider"],"Resource":%q}]}`, resource)
	role, err := g.CreateRole(ctx, rgw.RoleConfig{Name: "web-provider", TrustPolicy: trust, Policies: []rgw.RolePolicy{{Name: "provider", Document: policy}}})
	if role != nil {
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
			defer stop()
			if err := role.Remove(cleanup); err != nil {
				t.Errorf("remove provider role: %v", err)
			}
		})
	}
	if err != nil {
		t.Fatal(err)
	}
	arn, err := role.ARN()
	if err != nil {
		t.Fatal(err)
	}
	doc := rgwRoleDocument(t, ctx, g, role.Name())
	if doc.ARN != arn || doc.Trust != trust || len(doc.Policies) != 1 || doc.Policies[0].Value != policy {
		t.Fatal("provider role readback differs")
	}
	body := serviceAction(t, ctx, owner, "sts", "AssumeRole", url.Values{"RoleArn": {arn}, "RoleSessionName": {"provider"}, "Version": {"2011-06-15"}}, 200)
	var assumed struct {
		Credentials struct {
			Access string `xml:"AccessKeyId"`
			Secret string `xml:"SecretAccessKey"`
			Token  string `xml:"SessionToken"`
		} `xml:"AssumeRoleResult>Credentials"`
	}
	if xml.Unmarshal(body, &assumed) != nil || assumed.Credentials.Access == "" || assumed.Credentials.Secret == "" || assumed.Credentials.Token == "" {
		t.Fatal("missing provider role credentials")
	}
	session := owner
	session.AccessKey, session.SecretKey = assumed.Credentials.Access, assumed.Credentials.Secret
	// A roles grant would also allow reading this role.
	sessionAction(t, ctx, session, assumed.Credentials.Token, "iam", "GetRole", url.Values{"RoleName": {role.Name()}}, 403)
	return session, assumed.Credentials.Token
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
	token := r.token(t, ctx, "service")
	thumb := r.thumbprint(t, ctx, token)
	create := url.Values{"Url": {r.issuer}, "ClientIDList.member.1": {"service"}, "ThumbprintList.member.1": {thumb}}
	serviceAction(t, ctx, s, "iam", "CreateOpenIDConnectProvider", create, 403)
	var session string
	if harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityRGWOIDCProviderRole) {
		s, session = assumeProviderRole(t, ctx, g, s, r.issuer)
	} else {
		if _, err := g.Admin(ctx, "caps", "add", "--uid", "tc-owner", "--caps", "oidc-provider=*"); err != nil {
			t.Fatalf("grant provider capability: %v", err)
		}
		defer func() {
			harness.Undo(t, "remove capability", func(ctx context.Context) error {
				_, err := g.Admin(ctx, "caps", "rm", "--uid", "tc-owner", "--caps", "oidc-provider=*")
				return err
			})
		}()
	}
	iam := func(action string, form url.Values, want int) []byte {
		t.Helper()
		return sessionAction(t, ctx, s, session, "iam", action, form, want)
	}
	providerARN := "arn:aws:iam:::oidc-provider/" + strings.TrimPrefix(r.issuer, "http://")
	provider := url.Values{"OpenIDConnectProviderArn": {providerARN}}
	registered := false
	remove := func() {
		registered = false // A failed delete must not be replayed by cleanup.
		iam("DeleteOpenIDConnectProvider", provider, 200)
	}
	defer func() {
		if registered {
			harness.Undo(t, "remove the provider", func(ctx context.Context) error {
				_, err := sessionRequest(ctx, s, session, "iam", "DeleteOpenIDConnectProvider", provider, 200)
				return err
			})
		}
	}()
	register := func(wantThumb string) {
		t.Helper()
		create.Set("ThumbprintList.member.1", wantThumb)
		body := iam("CreateOpenIDConnectProvider", create, 200)
		var registration struct {
			ARN string `xml:"CreateOpenIDConnectProviderResult>OpenIDConnectProviderArn"`
		}
		if xml.Unmarshal(body, &registration) != nil || registration.ARN != providerARN {
			t.Fatal("missing or unexpected provider ARN")
		}
		registered = true
		readback := iam("GetOpenIDConnectProvider", provider, 200)
		if !bytes.Contains(readback, []byte("service")) || !strings.Contains(strings.ToLower(string(readback)), wantThumb) {
			t.Fatal("provider readback differs")
		}
	}
	register(thumb)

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
		trust := fmt.Sprintf(`{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Federated":%q},"Action":"sts:AssumeRoleWithWebIdentity","Condition":{"StringEquals":{%q:%s}}}]}`, providerARN, strings.TrimPrefix(r.issuer, "http://")+":"+claim, value)
		read := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::tc-web/allowed"}]}`
		handle, err := g.CreateRole(ctx, rgw.RoleConfig{Name: name, TrustPolicy: trust, Policies: []rgw.RolePolicy{{Name: "read", Document: read}}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			cleanup, stop := context.WithTimeout(context.Background(), time.Minute)
			defer stop()
			if err := handle.Remove(cleanup); err != nil {
				t.Errorf("remove web role: %v", err)
			}
		})
		arn, err := handle.ARN()
		doc := rgwRoleDocument(t, ctx, g, name)
		if err != nil {
			t.Fatalf("read role ARN: %v", err)
		}
		if doc.ARN != arn || doc.Trust != trust {
			t.Fatal("role readback differs")
		}
		return webService{probe, arn}
	}
	service := role("web-app", "app_id", "service")
	service.exchange(t, ctx, token, 0)
	write := service.run(t, ctx, token, "put")
	if write.Role != "assumed" || write.Outcome != "refused" || write.Status != 403 {
		t.Fatalf("expected denied write, got status %d code %s outcome %s", write.Status, write.Code, write.Outcome)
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

	service.outage(t, ctx, cluster, r, r.token(t, ctx, "service"))
	// Without thumbprint selection, revoke the provider before publishing
	// a replacement. The 403 then proves refusal for an absent provider.
	if r.singleKey {
		remove()
		t.Log("provider revoked before single-key rotation")
	}
	r.rotate(t, ctx)
	fresh := r.token(t, ctx, "service")
	next := r.thumbprint(t, ctx, fresh)
	if next == thumb {
		t.Fatal("realm still signs with original key")
	}
	service.exchange(t, ctx, fresh, 403)
	update := url.Values{"OpenIDConnectProviderArn": {providerARN}, "ThumbprintList.member.1": {next}}
	if !harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityRGWUpdateThumbprint) {
		body := iam("UpdateOpenIDConnectProviderThumbprint", update, 405)
		if !bytes.Contains(body, []byte("MethodNotAllowed")) {
			t.Fatal("expected MethodNotAllowed for thumbprint update")
		}
		if registered {
			remove()
		}
		register(next)
	} else {
		iam("UpdateOpenIDConnectProviderThumbprint", update, 200)
	}
	service.exchange(t, ctx, fresh, 0)
}

func (s webService) outage(t *testing.T, ctx context.Context, cluster *ceph.Container, r testRealm, token string) {
	status, code := http.StatusBadRequest, "InvalidArgument"
	if harness.CapabilitySupported(t, ctx, cluster, harness.CapabilityRGWSTSOutageAccessDenied) {
		status, code = http.StatusForbidden, "AccessDenied"
	}
	cmd := s.command(ctx, token, "get", "-hold")
	input, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	output, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start held session: %v", err)
	}
	defer func() {
		_ = input.Close()
		if err := cmd.Wait(); err != nil {
			t.Errorf("held session: %v: %s", err, serviceDiagnostic(stderr.String(), token))
		}
	}()
	decoder := json.NewDecoder(output)
	get := func(key, outcome string, status int) {
		var result webResult
		if _, err := fmt.Fprintln(input, key); err != nil {
			t.Fatalf("request held GET: %v", err)
		}
		if err := decoder.Decode(&result); err != nil {
			t.Fatalf("read held GET: %v", err)
		}
		if result.Role != "assumed" || result.Outcome != outcome || result.Status != status {
			t.Fatalf("held session GET %s: expected %s, got status %d code %s outcome %s", key, outcome, result.Status, serviceDiagnostic(result.Code, token), result.Outcome)
		}
		if outcome == "accepted" && result.SHA256 != fmt.Sprintf("%x", sha256.Sum256([]byte("data"))) {
			t.Fatal("held session read wrong object")
		}
	}
	get("allowed", "accepted", 0)
	if err := r.Stop(ctx, nil); err != nil {
		t.Fatalf("stop provider: %s", serviceDiagnostic(err.Error(), r.secret))
	}
	get("allowed", "accepted", 0)
	get("excluded", "refused", 403)
	result := s.exchange(t, ctx, token, status)
	if result.Code != code {
		t.Fatalf("outage: HTTP %d %s, want %s", status, result.Code, code)
	}
	t.Logf("provider stopped: STS returned HTTP %d %s", status, code)
	if err := r.Start(ctx); err != nil {
		t.Fatalf("restart provider: %s", serviceDiagnostic(err.Error(), r.secret))
	}
	s.exchange(t, ctx, r.token(t, ctx, "service"), 0)
}

func (r testRealm) rotate(t *testing.T, ctx context.Context) {
	form := url.Values{"client_id": {"admin-cli"}, "grant_type": {"password"}, "username": {"admin"}, "password": {r.secret}}
	response := harness.RGWBackendDo(t, http.DefaultClient, formRequest(t, ctx, r.local+"/realms/master/protocol/openid-connect/token", form))
	var admin struct {
		Token string `json:"access_token"`
	}
	if json.Unmarshal(response.Body, &admin) != nil || admin.Token == "" {
		t.Fatalf("authenticate realm administrator: HTTP %d", response.Code)
	}
	call := func(method, path, body string, want int) []byte {
		req, err := http.NewRequestWithContext(ctx, method, r.local+"/admin/realms/test"+path, strings.NewReader(body))
		if err != nil {
			t.Fatalf("build realm request: %v", err)
		}
		req.Header.Set("Authorization", "Bearer "+admin.Token)
		req.Header.Set("Content-Type", "application/json")
		reply := harness.RGWBackendDo(t, http.DefaultClient, req)
		if reply.Code != want {
			t.Fatalf("realm %s: HTTP %d", method, reply.Code)
		}
		return reply.Body
	}
	var realm struct{ ID string }
	if json.Unmarshal(call("GET", "", "", 200), &realm) != nil || realm.ID == "" {
		t.Fatal("read realm ID")
	}
	component := fmt.Sprintf(`{"name":"replacement","parentId":%q,"providerId":"rsa-generated","providerType":"org.keycloak.keys.KeyProvider","config":{"priority":["1000"],"active":["true"],"enabled":["true"],"algorithm":["RS256"],"keySize":["2048"]}}`, realm.ID)
	call("POST", "/components", component, 201)
	if r.singleKey {
		call("DELETE", "/components/test-signer", "", 204)
	}
}
