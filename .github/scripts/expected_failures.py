"""Failures of Ceph releases that Discovery expects, and how to recognise them.

Discovery runs every test on one patch, so it meets the defects of old patches
again. An entry here names one of them. tests.py still runs the test, keeps the
raw result and only then asks classify() whether the failure is the known one.
Pull requests, releases, /ci and Periodic never ask.

A failure matches an entry only if all of this holds:

- the patch and the test are listed, and the job did not leave out the network
  mode that the test uses;
- every pattern of evidence appears in the output of the test, in this order;
- every line that the test itself logged matches one of the known lines. Go 1.26
  prints t.Error like t.Log, so an unknown line may be another failure.

Anything else stays a failure: a test that did not finish, a leftover container
and a cleanup error included. When an entry no longer applies, its tests pass
and the job summary says so. Remove the entry then.
"""
import re

ISSUES = "https://github.com/JSYoo5B/ceph-testcontainers-go/issues/"

# A line of t.Log, t.Error or t.Fatal, of a subtest too.
LOGGED = re.compile(r"^ {4,}[\w.-]+\.go:\d+: (.*)", re.MULTILINE)


def zone(name, text):
    """text in what the cleanup logs about one zone, before the next zone."""
    return r"RGW zone=%s native=(?:(?!RGW zone=).)*?%s" % (name, text)


# The create of a bucket in the EU zonegroup, which zone c forwards to master zone a.
FORWARDED_BUCKET = {
    "tests": {"TestHostNetworkRGWZonegroupsAndRemovalTopology": "host",
              "TestMultiClusterRGWZonegroupsAndRemovalTopology": "bridge"},
    "reason": "the metadata master answers the forwarded create of the EU bucket with HTTP 400, "
              "and the EU gateway returns HTTP 503 ServiceUnavailable",
    "unverified": "the removal of a zone and the retention of objects, which the test checks after this step",
    "evidence": (
        r"/tc-zonegroup-us/retained returned the expected HTTP 200 answer",
        r"/tc-zonegroup-us/retained returned the expected HTTP 301 answer",
        r"S3 PUT /tc-zonegroup-eu returned 503, want 200: [^\n]*<Code>ServiceUnavailable</Code>[^\n]*-eu</HostId>",
        zone("a", r'"PUT /tc-zonegroup-eu\?rgwx-uid=[^\n"]*&rgwx-zonegroup=[^\n"]* HTTP/1\.1" 400 '),
        zone("c", r'"PUT /tc-zonegroup-eu HTTP/1\.1" 503 '),
    ),
    "logged": (
        r"bucket metadata ready in zone [abc]: ",
        r"multisite /tc-zonegroup-us/retained returned the expected HTTP (200|301) answer",
        r"S3 PUT /tc-zonegroup-eu returned 503, want 200: ",
        r"RGW zone=[abc] native=\[[^]]*\] error=<nil> ",
        r"container [0-9a-f]+ state: status=running ",
        r"container [0-9a-f]+ log excerpt:",
    ),
}

EXPECTED = [
    {**FORWARDED_BUCKET, "issue": 1297, "releases": ("19.2.0",)},
    {**FORWARDED_BUCKET, "issue": 1660, "releases": ("17.2.8", "18.2.8")},
]


def entry_for(name, release, network):
    """The entry for a test on a patch. A job without a network mode runs every mode."""
    for entry in EXPECTED:
        if release in entry["releases"] and network in ("", entry["tests"].get(name)) and name in entry["tests"]:
            return entry
    return None


def shows(entry, output):
    """Whether this output is the known failure and nothing else."""
    position = 0
    for pattern in entry["evidence"]:
        found = re.compile(pattern, re.DOTALL).search(output, position)
        if not found:
            return False
        position = found.end()
    return "panic: " not in output and all(
        any(re.match(known, line) for known in entry["logged"]) for line in LOGGED.findall(output))


def classify(name, record, release, network):
    """What to add to the record of a finished test, or None."""
    entry = entry_for(name, release, network)
    if entry is None or record["result"] not in ("pass", "fail"):
        return None
    if record["result"] == "pass":
        kind = "unexpected pass"
    elif shows(entry, "".join(record["output"])):
        kind = "expected failure"
    else:
        return None
    found = {"class": kind, "issue": ISSUES + str(entry["issue"]), "network": entry["tests"][name], "reason": entry["reason"]}
    return {**found, "unverified": entry["unverified"]} if kind == "expected failure" else found
