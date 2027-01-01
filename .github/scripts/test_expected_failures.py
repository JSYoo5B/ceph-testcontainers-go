"""The output below is cut from Discovery 53048590792, Squid 19.2.0. Reef 18.2.8
logged the same lines in Discovery 53069562732, and Quincy 17.2.8 in Discovery
53107246430."""
import unittest

import expected_failures as expected
import tests

HOST, BRIDGE = "TestHostNetworkRGWZonegroupsAndRemovalTopology", "TestMultiClusterRGWZonegroupsAndRemovalTopology"
STEP = "    zonegroups-removal_integration_test.go:11: "
CLEANUP = "    zonegroups_topology_integration_helpers_test.go:%d: "
REFUSED = (STEP + 'S3 PUT /tc-zonegroup-eu returned 503, want 200: <?xml version="1.0" encoding="UTF-8"?><Error><Code>'
           "ServiceUnavailable</Code><Message></Message><BucketName>tc-zonegroup-eu</BucketName>"
           "<RequestId>tx0-4202-c</RequestId><HostId>4202-c-eu</HostId></Error>\n")
MASTER = ('        2027-01-01T04:05:03.719+0000 7fba668b3640  1 beast: 0x7fba032a34a0: 127.0.0.1 - - [01/Jan/2027:04:05:03.718 +0000] '
          '"PUT /tc-zonegroup-eu?rgwx-uid=tc-user-1&rgwx-zonegroup=8cb3f7f2 HTTP/1.1" 400 200 - - - latency=0.000999987s\n')
CLIENT = ('        2027-01-01T04:05:03.719+0000 7fca96fcf640  1 beast: 0x7fca3bed14a0: 127.0.0.1 - tc-user-1 [01/Jan/2027:04:05:03.717 +0000] '
          '"PUT /tc-zonegroup-eu HTTP/1.1" 503 233 - "Go-http-client/1.1" - latency=0.001999974s\n')


def zone(name, log):
    return (CLEANUP % 68 + "RGW zone=%s native=[period get] error=<nil> output={\n" % name
            + CLEANUP % 68 + 'RGW zone=%s native=[metadata sync status --format json] error=<nil> output={"sync_status":{}}\n' % name
            + CLEANUP % 71 + "container 9b0f837d state: status=running exit=0 oom=false\n"
            + CLEANUP % 71 + "container 9b0f837d log excerpt:\n" + log)


KNOWN = "".join((
    "=== RUN   " + BRIDGE + "\n", "2027/01/01 04:05:23 Container started: 26feed4479cb\n",
    *(STEP + "bucket metadata ready in zone %s: master=%s epoch=2\n" % pair for pair in (("a", "true"), ("b", "false"), ("c", "false"))),
    STEP + "multisite /tc-zonegroup-us/retained returned the expected HTTP 200 answer after 4.088s\n",
    STEP + "multisite /tc-zonegroup-us/retained returned the expected HTTP 301 answer after 1ms\n",
    REFUSED, zone("a", MASTER), zone("b", ""), zone("c", CLIENT), "--- FAIL: " + BRIDGE + " (231.20s)\n"))


class Squid(unittest.TestCase):
    release, issue = "19.2.0", 1297

    def classify(self, output=KNOWN, name=BRIDGE, release=None, network="", result="fail"):
        record = {"result": result, "output": output.splitlines(keepends=True)}
        found = expected.classify(name, record, release or self.release, network)
        self.assertLessEqual(len(found), 1)
        return found[0] if found else None

    def kind(self, *args, **options):
        found = self.classify(*args, **options)
        return found and found["class"]

    def test_the_documented_failure_is_recognised_in_both_modes(self):
        for name, network in ((HOST, "host"), (BRIDGE, "bridge")):
            for job_network in ("", network):
                with self.subTest(name, job_network=job_network):
                    found = self.classify(name=name, network=job_network)
                    self.assertEqual((found["class"], found["network"]), ("expected failure", network))
                    self.assertEqual(found["issue"], expected.ISSUES + str(self.issue))
                    self.assertIn("removal", found["unverified"])
                    self.assertIn("retention", found["unverified"])

    def test_another_patch_test_or_network_mode_is_not(self):
        for release in ("17.2.7", "17.2.9", "18.2.7", "19.2.3", "20.2.6"):
            self.assertIsNone(self.kind(release=release))
        self.assertIsNone(self.kind(name="TestRGWS3"))
        self.assertIsNone(self.kind(name=BRIDGE, network="host"))
        self.assertIsNone(self.kind(name=HOST, network="bridge"))

    def test_every_part_of_the_evidence_is_needed(self):
        for part in ("HTTP 200 answer", "HTTP 301 answer", "ServiceUnavailable", REFUSED, MASTER, CLIENT):
            with self.subTest(part[:60]):
                self.assertIn(part, KNOWN)
                self.assertIsNone(self.kind(KNOWN.replace(part, "")))

    def test_another_operation_with_503_is_a_failure(self):
        other = KNOWN.replace("PUT /tc-zonegroup-eu", "PUT /tc-zonegroup-us")
        self.assertIsNone(self.kind(other))
        self.assertIsNone(self.kind(KNOWN + STEP + "S3 DELETE /tc-zonegroup-eu returned 503, want 204: <Error/>\n"))

    def test_the_refusal_must_come_from_the_master(self):
        self.assertIsNone(self.kind(KNOWN.replace(zone("a", MASTER) + zone("b", ""), zone("a", "") + zone("b", MASTER))))

    def test_another_answer_of_either_gateway_is_a_failure(self):
        for known, changed in ((MASTER, MASTER.replace('" 400 ', '" 500 ')), (MASTER, MASTER.replace('" 400 ', '" 200 ')),
                               (CLIENT, CLIENT.replace('" 503 ', '" 500 '))):
            with self.subTest(changed):
                self.assertNotEqual(known, changed)
                self.assertIsNone(self.kind(KNOWN.replace(known, changed)))

    def test_any_other_logged_error_keeps_the_failure(self):
        for line in (CLEANUP % 77 + "cleanup RGW topology: context deadline exceeded\n",
                     "        x_test.go:9: a subtest failed too\n", "panic: runtime error\n",
                     CLEANUP % 68 + "RGW zone=b native=[period get] error=exit 1 output=\n"):
            with self.subTest(line.strip()):
                self.assertIsNone(self.kind(KNOWN + line))

    def test_only_a_finished_test_is_classified(self):
        self.assertIsNone(self.kind(result="missing"))
        self.assertIsNone(self.kind(result="skip"))

    def test_an_unexpected_pass_names_the_issue(self):
        for name in (HOST, BRIDGE):
            found = self.classify("", name=name, result="pass")
            self.assertEqual((found["class"], found["issue"]), ("unexpected pass", expected.ISSUES + str(self.issue)))


class Reef(Squid):
    release, issue = "18.2.8", 1660


class Quincy(Squid):
    release, issue = "17.2.8", 1660


class Entries(unittest.TestCase):
    def test_entries_name_tests_that_exist_and_explain_themselves(self):
        found = tests.find_tests()
        for entry in expected.EXPECTED:
            self.assertEqual(set(entry), {"issue", "releases", "tests", "reason", "unverified", "evidence", "logged"})
            self.assertLessEqual(set(entry["tests"]), set(found))
            for modes in entry["tests"].values():
                self.assertLessEqual(set(expected.selected(modes, "")), {"host", "bridge"})
            self.assertTrue(entry["evidence"] and entry["logged"] and entry["reason"] and entry["unverified"])


if __name__ == "__main__":
    unittest.main()
