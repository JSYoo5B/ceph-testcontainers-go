import hashlib, http.client, json, socket, ssl, sys, urllib.parse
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
