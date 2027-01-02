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

A test that runs each network mode as a subtest is judged once per mode, on the
output of that subtest. Its failure is the known one only if that explains every
mode that failed and the test logged nothing outside these subtests. A mode that
the entry does not name has no known failure, so it must pass.

Anything else stays a failure: a test that did not finish, a leftover container
and a cleanup error included. When an entry no longer applies, its tests pass
and the job summary says so. Remove the entry then. A pass says nothing about an
intermittent failure, so the summary does not report it.
"""
import re

ISSUES = "https://github.com/JSYoo5B/ceph-testcontainers-go/issues/"

# A line of t.Log, t.Error or t.Fatal, of a subtest too.
LOGGED = re.compile(r"^ {4,}[\w.-]+\.go:\d+: (.*)", re.MULTILINE)

# The network modes of a test that runs each one as a subtest.
NETWORKS = ("bridge", "host")

# The classes of a mode that keep the test a failure.
UNEXPLAINED = {"other failure", "no result"}


def zone(name, text):
    """text in what the cleanup logs about one zone, before the next zone."""
    return r"RGW zone=%s native=(?:(?!RGW zone=).)*?%s" % (name, text)


# The create of a bucket in the EU zonegroup, which zone c forwards to master zone a.
FORWARDED_BUCKET = {
    "tests": {"TestHostNetworkMultiClusterRGWZonegroupsAndRemovalTopology": "host",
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

# The first write after the broker stopped. Its bucket notifies Kafka directly, so RGW answers only
# after the producer reports the delivery.
OUTAGE_PUT = (r'S3 PUT /kafka-direct/in/outage: Put "http://[^"/]+/kafka-direct/in/outage": '
              r"context deadline exceeded \(Client\.Timeout exceeded while awaiting headers\)$")
KAFKA_OUTAGE = {
    "tests": {"TestRGWBrokerNotifications": ("bridge", "host")},
    "reason": "the gateway sends no response headers for a direct notification write while Kafka is stopped, "
              "and the client gives up after four minutes",
    "unverified": "the persistent write during the outage, the queue, and the delivery and recovery after Kafka restarts, "
                  "which the test checks after this step",
    "evidence": (
        r"=== RUN   \S+/kafka\n",
        # The same container started and stopped, and nothing started again before the write failed.
        r"Container started: ([0-9a-f]+)\n(?:(?!--- ).)*?Container stopped: \1\n"
        r"(?:(?!--- |Container started: ).)*?_test\.go:\d+: " + OUTAGE_PUT,
        r"^ *--- FAIL: \S+/kafka \(",
        r"=== RUN   \S+/rabbit\n",
        r"CreateTopic: HTTP 400 InvalidInput ",
        r"^ *--- PASS: \S+/rabbit \(",
    ),
    "logged": (
        OUTAGE_PUT,
        r'capability "[^"]+" supported=false by the release row of Ceph ',
        r"CreateTopic: HTTP 400 InvalidInput ",
        r"RabbitMQ delivery requires opting in to endpoint credentials over HTTP, which this gateway does not support$",
        r"container [0-9a-f]+ state: status=running ",
        r"container [0-9a-f]+ log excerpt:",
    ),
}

# The gateway crash after the broker restarted and the queued event arrived. Only the gateway may have
# exited, and its backtrace must have the two frames of the recorded crashes: libc, then an address
# whose low 32 bits are zero.
QUEUE_PROBE = (r"kafka-persistent: expected 0 queue entries, last count unavailable: [^\n]*"
               r"the container is not running, or is paused$")
GATEWAY_REFUSED = r'Post "http://[^"/]+/": dial tcp \S+: connect: connection refused$'
KAFKA_RESTART_CRASH = {
    "tests": {"TestRGWBrokerNotifications": ("bridge",)},
    "intermittent": True,
    "reason": "the gateway sometimes exits with a segmentation fault in a messenger thread after Kafka restarts, "
              "and the cause is not confirmed",
    "unverified": "the empty queue and the direct delivery after Kafka restarts, and the RabbitMQ transport refusal, "
                  "which the test checks after this step",
    "evidence": (
        r"=== RUN   \S+/kafka\n",
        # The same container started, stopped and started again around the two writes.
        r"Container started: ([0-9a-f]+)\n(?:(?!--- ).)*?Container stopped: \1\n"
        r"(?:(?!--- |Container started: ).)*?_test\.go:\d+: kafka-direct: PUT during the outage took "
        r"(?:(?!--- |Container started: ).)*?_test\.go:\d+: kafka-persistent: PUT during the outage took "
        r"(?:(?!--- |Container started: ).)*?Container started: \1\n"
        r"(?:(?!--- |Container started: ).)*?_test\.go:\d+: " + QUEUE_PROBE,
        r"^ *--- FAIL: \S+/kafka \(",
        r"=== RUN   \S+/rabbit\n",
        r"_test\.go:\d+: " + GATEWAY_REFUSED,
        r"^ *--- FAIL: \S+/rabbit \((?:(?!state: status=exited).)*"
        r"container ([0-9a-f]+) state: status=exited exit=1 oom=false [^\n]*\n"
        r"[^\n]*: container \1 log excerpt:\n(?:(?!state: status=).)*?"
        r"\*\*\* Caught signal \(Segmentation fault\) \*\*\n"
        r" *in thread [0-9a-f]+ thread_name:msgr-worker-\d+\n\s*"
        r"ceph version [^\n]*\n"
        r" *1: /lib64/libc\.so\.6\(\+0x[0-9a-f]+\) \[0x[0-9a-f]+\]\n"
        r" *2: \[0x[0-9a-f]+0{8}\]\n *NOTE: "
        r"(?:(?!state: status=exited).)*\Z",
    ),
    "logged": (
        r"kafka-(direct|persistent): PUT during the outage took ",
        QUEUE_PROBE,
        r'capability "[^"]+" supported=false by the release row of Ceph ',
        GATEWAY_REFUSED,
        r"container [0-9a-f]+ state: status=running ",
        r"container [0-9a-f]+ state: status=exited exit=1 oom=false ",
        r"container [0-9a-f]+ log excerpt:",
    ),
}

# The value of a test is its network mode, or a tuple if it runs each mode as a subtest of that name.
# The tuple names the modes with the known failure.
EXPECTED = [
    {**FORWARDED_BUCKET, "issue": 1297, "releases": ("19.2.0",)},
    {**FORWARDED_BUCKET, "issue": 1660, "releases": ("17.2.8", "18.2.8")},
    {**KAFKA_OUTAGE, "issue": 2030, "releases": ("17.2.2", "17.2.3")},
    {**KAFKA_RESTART_CRASH, "issue": 2081, "releases": ("17.2.8",)},
]


def entry_for(name, release, network):
    """The entry for a test on a patch. A job without a network mode runs every mode."""
    for entry in EXPECTED:
        if release in entry["releases"] and name in entry["tests"] and selected(entry["tests"][name], network):
            return entry
    return None


def selected(modes, network):
    """The modes of a test that a job runs."""
    return [mode for mode in ((modes,) if isinstance(modes, str) else modes) if network in ("", mode)]


def shows(entry, output):
    """Whether this output is the known failure and nothing else."""
    position = 0
    for pattern in entry["evidence"]:
        found = re.compile(pattern, re.DOTALL | re.MULTILINE).search(output, position)
        if not found:
            return False
        position = found.end()
    return "panic: " not in output and all(
        any(re.match(known, line) for known in entry["logged"]) for line in LOGGED.findall(output))


def split(name, modes, output):
    """The result and output of each mode's subtest, and the output outside these subtests."""
    parts = {}
    for mode in modes:
        subtest = re.escape(name + "/" + mode)
        block = re.compile(r"^=== RUN   %s\n(.*?)^ *--- (PASS|FAIL|SKIP): %s \(" % (subtest, subtest), re.DOTALL | re.MULTILINE)
        found = block.search(output)
        if found:
            parts[mode] = (found[2].lower(), found[1])
            output = output[:found.start()] + output[found.end():]
    return parts, output


def classify(name, record, release, network):
    """What to add to the record of a finished test: one finding for each network mode.
    Empty if the list does not know the test or recognises nothing in its failure."""
    entry = entry_for(name, release, network)
    if entry is None or record["result"] not in ("pass", "fail"):
        return []
    known, output = selected(entry["tests"][name], network), "".join(record["output"])
    if isinstance(entry["tests"][name], str):
        modes, parts, outside = known, {known[0]: (record["result"], output)}, ""
    else:
        modes = selected(NETWORKS, network)
        parts, outside = split(name, modes, output)
    clean = "panic: " not in outside and not LOGGED.search(outside)
    found = []
    for mode in modes:
        result, text = parts.get(mode, ("missing", ""))
        if result == "pass" and (mode not in known or entry.get("intermittent")):
            continue
        if result == "pass":
            kind = "unexpected pass"
        elif result == "fail":
            kind = "expected failure" if mode in known and clean and shows(entry, text) else "other failure"
        elif result == "missing":
            kind = "no result"
        else:
            continue  # tests.py reports a skip
        finding = {"class": kind, "issue": ISSUES + str(entry["issue"]), "network": mode, "reason": entry["reason"]}
        found.append({**finding, "unverified": entry["unverified"]} if kind == "expected failure" else finding)
    if record["result"] == "fail" and all(finding["class"] in UNEXPLAINED for finding in found):
        return []
    return found


def explains(found):
    """Whether these findings say that a failed test shows known failures and nothing else."""
    classes = {finding["class"] for finding in found}
    return "expected failure" in classes and not classes & UNEXPLAINED
