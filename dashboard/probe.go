package dashboard

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
)

// probeScript makes the readiness requests of one probe inside the control
// container, which reaches the managers on the cluster network (the host
// network for a host-network cluster). It reads its request as JSON from
// standard input, so the password never appears in arguments, and prints one
// JSON report. It never follows a redirect: a standby answers 303 with the
// active manager's URL. Every connection completes its TLS handshake and
// compares the presented certificate with the installed one by its SHA-256
// fingerprint before it writes a request, so no password or session token
// reaches a listener that presents another certificate, including one that
// changes its certificate between requests. After the first mismatch the
// probe makes no further request. The certificate is not verified against a
// CA, because the trust anchor is the caller's and the fixture only checks
// that the listener serves the certificate it installed.
const probeScript = `import hashlib, http.client, json, socket, ssl, sys, urllib.parse
req = json.load(sys.stdin)
url = urllib.parse.urlsplit(req["url"])
report = {"results": [], "login_pending": False, "finished": False}
def conn():
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return http.client.HTTPSConnection(url.hostname, url.port or 443, timeout=req["timeout"], context=ctx)
def call(method, path, body=None, token=None):
    if "mismatch" in report:
        return {"error": "skipped after a certificate mismatch"}
    c = conn()
    try:
        c.connect()
        presented = hashlib.sha256(c.sock.getpeercert(True)).hexdigest()
        if presented != req["fingerprint"]:
            report["mismatch"] = presented
            return {"error": "certificate mismatch"}
        headers = {"Accept": "application/vnd.ceph.api.v1.0+json", "Content-Type": "application/json"}
        if token:
            headers["Authorization"] = "Bearer " + token
        if method == "POST" and path == "/api/auth":
            report["login_pending"] = True
        c.request(method, path, body=None if body is None else json.dumps(body), headers=headers)
        r = c.getresponse()
        data = r.read(65537)
        if len(data) > 65536:
            raise http.client.HTTPException("response body exceeds probe limit")
        if r.length is not None and r.length != 0:
            raise http.client.IncompleteRead(data, r.length)
        result = {"status": r.status, "location": r.getheader("Location") or "", "body": data.decode("utf-8", "replace")}
        if method == "POST" and path == "/api/auth":
            report["login_pending"] = False
        return result
    except socket.timeout:
        return {"error": "timeout"}
    except (OSError, http.client.HTTPException) as e:
        return {"error": type(e).__name__ + ": " + str(e)[:200]}
    finally:
        c.close()
report["rejected"] = call("GET", "/api/summary")
login = call("POST", "/api/auth", {"username": req["username"], "password": req["password"]})
token = ""
if login.get("status") == 201:
    try:
        token = json.loads(login["body"]).get("token") or ""
    except ValueError:
        pass
report["login"] = {k: v for k, v in login.items() if k != "body"}
report["token"] = token
if token:
    for path in req["paths"]:
        result = call("GET", path, token=token)
        result["path"] = path
        report["results"].append(result)
report["finished"] = True
json.dump(report, sys.stdout)
`

// probeRequest is the standard input of probeScript.
type probeRequest struct {
	URL         string   `json:"url"`
	Fingerprint string   `json:"fingerprint"`
	Username    string   `json:"username"`
	Password    string   `json:"password"`
	Paths       []string `json:"paths"`
	Timeout     float64  `json:"timeout"`
}

// newProbeRequest encodes the standard input of probeScript: the probe
// accepts only a listener that presents the certificate with fingerprint
// want, logs in as username and GETs paths with the session token.
func newProbeRequest(url, want, username, password string, paths []string) ([]byte, error) {
	return json.Marshal(probeRequest{URL: url, Fingerprint: want, Username: username, Password: password, Paths: paths, Timeout: probeTimeout.Seconds()})
}

// probeResult is one HTTP exchange of probeScript.
type probeResult struct {
	Path     string `json:"path"`
	Status   int    `json:"status"`
	Location string `json:"location"`
	Body     string `json:"body"`
	Error    string `json:"error"`
}

// probeReport is the output of probeScript. Mismatch is the fingerprint of
// the first certificate other than the installed one that a connection was
// presented, empty when every connection was presented the installed one.
// Token is the session token of the owned account, which the fixture
// registers as a secret and never returns.
type probeReport struct {
	LoginPending bool          `json:"login_pending"`
	Finished     bool          `json:"finished"`
	Mismatch     string        `json:"mismatch"`
	Rejected     probeResult   `json:"rejected"`
	Login        probeResult   `json:"login"`
	Token        string        `json:"token"`
	Results      []probeResult `json:"results"`
}

// result returns the exchange of path.
func (r probeReport) result(path string) (probeResult, bool) {
	for _, result := range r.Results {
		if result.Path == path {
			return result, true
		}
	}
	return probeResult{}, false
}

// probeTimeout bounds each HTTP exchange of a probe.
const probeTimeout = 20 * time.Second

// runProbe runs probeScript against url with the account's credentials and
// GETs paths with the session token, on connections that present the
// certificate with fingerprint want.
func runProbe(ctx context.Context, c *ceph.Container, url, want, username, password string, paths ...string) (probeReport, error) {
	request, err := newProbeRequest(url, want, username, password, paths)
	if err != nil {
		return probeReport{}, err
	}
	command := ceph.NativeCommand{
		Argv:    []string{"python3", "-I", "-c", probeScript},
		Timeout: time.Duration(len(paths)+3)*probeTimeout + 10*time.Second, MaxStdout: 1 << 20, MaxStderr: 64 << 10,
		Label: "dashboard readiness probe",
	}
	if err := ctx.Err(); err != nil {
		return probeReport{}, err
	}
	result, admitted, err := runInputCommand(ctx, c, command, request)
	if err != nil {
		return probeReport{LoginPending: admitted && !errors.Is(err, ceph.ErrInvalidRequest) && !errors.Is(err, ceph.ErrImageCapability)}, err
	}
	if result.ExitCode != 0 {
		return probeReport{LoginPending: true}, fmt.Errorf("dashboard readiness probe: %w", servicehook.NativeFailure("python3", result.ExitCode, nil, nil))
	}
	report, err := decodeProbeReport(result.Stdout)
	if err != nil {
		report.LoginPending = true
	}
	return report, err
}

func decodeProbeReport(data []byte) (probeReport, error) {
	var report probeReport
	if err := strictjson.Decode(data, &report, strictjson.Options{RejectNull: true}); err != nil || !report.Finished {
		return probeReport{}, errors.New("decode dashboard readiness probe report")
	}
	return report, nil
}

// fingerprint is the SHA-256 of a DER certificate, as probeScript compares it.
func fingerprint(der []byte) string {
	sum := sha256.Sum256(der)
	return hex.EncodeToString(sum[:])
}

// summary is the part of GET /api/summary that identifies the manager that
// answered.
type summary struct {
	ManagerID string `json:"mgr_id"`
}

// checkReadiness judges one probe of the account against the active manager:
// every connection was presented the installed certificate, an unauthenticated summary request
// is refused, the right one logs in, and /api/summary is answered by active.
func checkReadiness(report probeReport, active string) error {
	switch {
	case report.Mismatch != "":
		return errors.New("dashboard listener presents a certificate other than the installed one")
	case report.Rejected.Error != "":
		return fmt.Errorf("dashboard listener unreachable: %s", report.Rejected.Error)
	case report.Rejected.Status == 303:
		return errors.New("dashboard listener is a standby that redirects to the active manager")
	case report.Rejected.Status != 401 && report.Rejected.Status != 403:
		return fmt.Errorf("dashboard unauthenticated summary answered HTTP %d", report.Rejected.Status)
	case report.Login.Error != "":
		return fmt.Errorf("dashboard login: %s", report.Login.Error)
	case report.Login.Status != 201 || report.Token == "":
		return fmt.Errorf("dashboard refused the owned account with HTTP %d", report.Login.Status)
	}
	result, ok := report.result(summaryPath)
	if !ok || result.Error != "" || result.Status != 200 {
		return fmt.Errorf("dashboard %s answered HTTP %d %s", summaryPath, result.Status, result.Error)
	}
	var answered summary
	if err := strictjson.Decode([]byte(result.Body), &answered, strictjson.Options{RejectNull: true}); err != nil || answered.ManagerID == "" {
		return fmt.Errorf("decode dashboard %s", summaryPath)
	}
	if answered.ManagerID != active {
		return fmt.Errorf("dashboard %s was answered by mgr.%s, the active manager is mgr.%s", summaryPath, answered.ManagerID, active)
	}
	return nil
}

const summaryPath = "/api/summary"
