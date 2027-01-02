"""The output below is cut from Discovery 53048590792, Squid 19.2.0. Reef 18.2.8
logged the same lines in Discovery 53069562732, and Quincy 17.2.8 in Discovery
53107246430. The broker output is cut from Discovery 53125957118,
Quincy 17.2.3. Quincy 17.2.2 logged the same lines in Discovery 53141809766.
The gateway crash is cut from Discovery 53107246430, Quincy 17.2.8. Discovery
52857045401 logged the same lines on that patch."""
import unittest

import expected_failures as expected
import tests

HOST, BRIDGE = "TestHostNetworkMultiClusterRGWZonegroupsAndRemovalTopology", "TestMultiClusterRGWZonegroupsAndRemovalTopology"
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


BROKER = "TestRGWBrokerNotifications"
AT = "    s3_brokers_integration_helpers_test.go:%d: "
OUTAGE = (AT % 376 + 'S3 PUT /kafka-direct/in/outage: Put "http://127.0.0.1:32777/kafka-direct/in/outage": '
          "context deadline exceeded (Client.Timeout exceeded while awaiting headers)\n")
STARTED = "2027/01/01 16:02:25 \u2705 Container started: 4824f6e0adb9\n"
STOPPED = "2027/01/01 16:02:55 \u2705 Container stopped: 4824f6e0adb9\n"
REFUSAL = AT % 318 + "CreateTopic: HTTP 400 InvalidInput (185 bytes), secure transport reason in response=false, new log refusals checked=1\n"
GATEWAY = "    services_integration.go:251: container 791b2c373252 state: status=running exit=0 oom=false\n"
KAFKA = "".join((
    STARTED, STOPPED, OUTAGE,
    "    user_web_identity_integration_helpers_test.go:88: container 4824f6e0adb9 log excerpt:\n",
    "        [2027-01-01 16:02:55,496] INFO App info kafka.server for 1 unregistered\n",
    STOPPED.replace("16:02:55", "16:06:55")))
RABBIT = "".join((
    "2027/01/01 16:06:59 \u2705 Container started: 8c48d6c17798\n",
    AT % 318 + 'capability "RGW CreateTopic returns InvalidArgument" supported=false by the release row of Ceph 17.2.3\n',
    REFUSAL,
    AT % 320 + "RabbitMQ delivery requires opting in to endpoint credentials over HTTP, which this gateway does not support\n"))


def subtest(name, result, output):
    return "=== RUN   %s\n%s--- %s: %s (275.95s)\n" % (name, output, result, name)


def broker_mode(mode, result="FAIL", kafka=KAFKA, rabbit=RABBIT, rabbit_result="PASS", cleanup=GATEWAY):
    name = BROKER + "/" + mode
    return subtest(name, result, subtest(name + "/kafka", "FAIL", kafka) + subtest(name + "/rabbit", rabbit_result, rabbit) + cleanup)


PASSED = {mode: subtest(BROKER + "/" + mode, "PASS", AT % 377 + "kafka-direct: PUT during the outage took 5ms\n")
          for mode in ("bridge", "host")}


class KafkaOutage(unittest.TestCase):
    release = "17.2.3"

    def classes(self, *modes, network="", release=None, result="fail", after=""):
        output = subtest(BROKER, result.upper(), "".join(modes) + after)
        record = {"result": result, "output": output.splitlines(keepends=True)}
        self.found = expected.classify(BROKER, record, release or self.release, network)
        return {finding["network"]: finding["class"] for finding in self.found}

    def test_the_timeout_is_recognised_in_each_mode_and_in_both(self):
        for modes in (("bridge",), ("host",), ("bridge", "host")):
            with self.subTest(modes):
                network = modes[0] if len(modes) == 1 else ""
                self.assertEqual(self.classes(*map(broker_mode, modes), network=network), dict.fromkeys(modes, "expected failure"))
                self.assertTrue(expected.explains(self.found))
                for finding in self.found:
                    self.assertEqual(finding["issue"], expected.ISSUES + "2030")
                    for step in ("persistent write", "queue", "recovery"):
                        self.assertIn(step, finding["unverified"])

    def test_another_patch_or_network_is_a_failure(self):
        for release in ("17.2.1", "17.2.4", "17.2.8", "18.2.8"):
            self.assertEqual(self.classes(broker_mode("bridge"), broker_mode("host"), release=release), {})
        self.assertEqual(self.classes(broker_mode("bridge"), network="host"), {})
        self.assertEqual(self.classes(broker_mode("bridge"), network="default"), {})

    def test_a_pass_is_reported_for_its_own_mode(self):
        self.assertEqual(self.classes(broker_mode("bridge"), PASSED["host"]), {"bridge": "expected failure", "host": "unexpected pass"})
        self.assertTrue(expected.explains(self.found))
        self.assertEqual(self.classes(*PASSED.values(), result="pass"), dict.fromkeys(PASSED, "unexpected pass"))
        self.assertEqual(self.classes(PASSED["host"], network="host", result="pass"), {"host": "unexpected pass"})

    def test_a_missing_mode_stays_visible(self):
        self.assertEqual(self.classes(broker_mode("bridge")), {"bridge": "expected failure", "host": "no result"})
        self.assertFalse(expected.explains(self.found))
        unfinished = broker_mode("host").rsplit("--- FAIL", 1)[0]
        self.assertEqual(self.classes(broker_mode("bridge"), unfinished), {})
        self.assertEqual(self.classes(PASSED["bridge"], result="pass"), {"bridge": "unexpected pass", "host": "no result"})

    def test_another_failure_in_a_mode_is_not_waived(self):
        restarted = STARTED.replace("16:02:25", "16:03:25")
        others = {
            "another path": {"kafka": KAFKA.replace("kafka-direct/in/outage", "kafka-persistent/in/outage")},
            "after the restart": {"kafka": KAFKA.replace("/in/outage", "/in/recovered")},
            "the broker started again": {"kafka": KAFKA.replace(OUTAGE, restarted + OUTAGE)},
            "the broker never stopped": {"kafka": KAFKA.replace(STOPPED, "", 1)},
            "another container stopped": {"kafka": KAFKA.replace(STOPPED, STOPPED.replace("4824", "0000"), 1)},
            "the body timed out": {"kafka": KAFKA.replace("while awaiting headers", "while reading body")},
            "the test ran out of time": {"kafka": KAFKA.replace(" (Client.Timeout exceeded while awaiting headers)", "")},
            "no timeout": {"kafka": KAFKA.replace(OUTAGE, "")},
            # 17.2.8: the writes succeed, and the gateway crashes after Kafka restarts.
            "a gateway crash": {"kafka": STARTED + STOPPED + AT % 377 + "kafka-direct: PUT during the outage took 5.367s\n" + restarted
                                + AT % 389 + "kafka-persistent: expected 0 queue entries, last count unavailable: exit 1\n",
                                "cleanup": GATEWAY.replace("running exit=0", "exited exit=1")},
            "the gateway exited": {"cleanup": GATEWAY.replace("running exit=0", "exited exit=139")},
            "RabbitMQ failed": {"rabbit_result": "FAIL"},
            "RabbitMQ was skipped": {"rabbit_result": "SKIP"},
            "no RabbitMQ refusal": {"rabbit": RABBIT.replace(REFUSAL, "")},
            "another RabbitMQ answer": {"rabbit": RABBIT.replace("HTTP 400 InvalidInput", "HTTP 500 InternalError")},
            "a cleanup error": {"cleanup": GATEWAY + "    services_integration.go:260: terminate gateway: context deadline exceeded\n"},
            "a panic": {"cleanup": GATEWAY + "panic: runtime error\n"},
        }
        for what, changes in others.items():
            for mode, other in (("bridge", "host"), ("host", "bridge")):
                with self.subTest(what, mode=mode):
                    changed = broker_mode(mode, **changes)
                    self.assertNotEqual(changed, broker_mode(mode))
                    self.assertEqual(self.classes(changed, network=mode), {})
                    self.assertEqual(self.classes(changed, broker_mode(other)), {mode: "other failure", other: "expected failure"})
                    self.assertFalse(expected.explains(self.found))

    def test_a_missing_rabbit_subtest_is_a_failure(self):
        name = BROKER + "/bridge"
        self.assertEqual(self.classes(subtest(name, "FAIL", subtest(name + "/kafka", "FAIL", KAFKA) + GATEWAY), network="bridge"), {})

    def test_an_error_outside_the_modes_keeps_the_failure(self):
        for line in ("    user_external_services_integration_test.go:20: cleanup: exit 1\n", "panic: runtime error\n"):
            self.assertEqual(self.classes(broker_mode("bridge"), broker_mode("host"), after=line), {})


class KafkaOutageOn1722(KafkaOutage):
    release = "17.2.2"


RESTARTED = STARTED.replace("16:02:25", "16:03:01")
DIRECT = AT % 377 + "kafka-direct: PUT during the outage took 5.386s\n"
PERSISTENT = AT % 377 + "kafka-persistent: PUT during the outage took 4ms\n"
PROBE = (AT % 305 + "kafka-persistent: expected 0 queue entries, last count unavailable: probe 1 after 1ms: RGW topic get: "
         "radosgw-admin may still run in its container: exec radosgw-admin supervisor: the container is not running, or is paused\n")
CRASH_KAFKA = STARTED + STOPPED + DIRECT + PERSISTENT + RESTARTED + PROBE + STOPPED
REFUSED_CONNECTION = AT % 318 + 'Post "http://127.0.0.1:32777/": dial tcp 127.0.0.1:32777: connect: connection refused\n'
CRASH_RABBIT = RABBIT[:RABBIT.index(REFUSAL)] + REFUSED_CONNECTION
SIGNAL = "             0> 2027-01-01T12:49:23.686+0000 7f509d521640 -1 *** Caught signal (Segmentation fault) **\n"
THREAD = "         in thread 7f509d521640 thread_name:msgr-worker-1\n"
FRAMES = ("         1: /lib64/libc.so.6(+0x3e730) [0x7f50a4b5a730]\n"
          "         2: [0x7f5000000000]\n")
EXITED = "    services_integration.go:251: container e34d6b9c6967 state: status=exited exit=1 oom=false started=2027-01-01T12:48:30Z\n"
CRASHED = (EXITED + "    services_integration.go:251: container e34d6b9c6967 log excerpt:\n" + SIGNAL + THREAD + "        \n"
           "         ceph version 17.2.8 (f817ceb7f187defb1d021d6328fa833eb8e943b3) quincy (stable)\n" + FRAMES
           + "         NOTE: a copy of the executable, or `objdump -rdS <executable>` is needed to interpret this.\n")


def crash_mode(mode="bridge", kafka=CRASH_KAFKA, rabbit=CRASH_RABBIT, rabbit_result="FAIL", cleanup=GATEWAY + CRASHED):
    return broker_mode(mode, kafka=kafka, rabbit=rabbit, rabbit_result=rabbit_result, cleanup=cleanup)


class KafkaRestartCrash(unittest.TestCase):
    release = "17.2.8"
    classes = KafkaOutage.classes

    def test_the_crash_is_recognised_on_bridge(self):
        for network, others in (("bridge", ()), ("", (PASSED["host"],))):
            with self.subTest(network):
                self.assertEqual(self.classes(crash_mode(), *others, network=network), {"bridge": "expected failure"})
                self.assertTrue(expected.explains(self.found))
                self.assertEqual(self.found[0]["issue"], expected.ISSUES + "2081")
                self.assertIn("cause is not confirmed", self.found[0]["reason"])
                for step in ("queue", "direct delivery", "RabbitMQ"):
                    self.assertIn(step, self.found[0]["unverified"])

    def test_a_pass_is_normal(self):
        self.assertEqual(self.classes(*PASSED.values(), result="pass"), {})
        for mode, output in PASSED.items():
            self.assertEqual(self.classes(output, network=mode, result="pass"), {})

    def test_another_patch_or_network_is_a_failure(self):
        for release in ("17.2.2", "17.2.7", "17.2.9", "18.2.8"):
            self.assertEqual(self.classes(crash_mode(), network="bridge", release=release), {})
        self.assertEqual(self.classes(crash_mode("host"), network="host"), {})
        self.assertEqual(self.classes(PASSED["bridge"], crash_mode("host")), {})

    def test_the_host_mode_must_pass(self):
        for host in (crash_mode("host"), broker_mode("host")):
            self.assertEqual(self.classes(crash_mode(), host), {"bridge": "expected failure", "host": "other failure"})
            self.assertFalse(expected.explains(self.found))
        self.assertEqual(self.classes(crash_mode()), {"bridge": "expected failure", "host": "no result"})
        self.assertFalse(expected.explains(self.found))
        self.assertEqual(self.classes(PASSED["bridge"], result="pass"), {"host": "no result"})

    def test_another_failure_on_bridge_is_not_waived(self):
        cleanup = GATEWAY + CRASHED
        others = {
            "the outage write timeout": {"kafka": KAFKA, "rabbit": RABBIT, "rabbit_result": "PASS", "cleanup": GATEWAY},
            "no direct write": {"kafka": CRASH_KAFKA.replace(DIRECT, "")},
            "no persistent write": {"kafka": CRASH_KAFKA.replace(PERSISTENT, "")},
            "the broker did not restart": {"kafka": CRASH_KAFKA.replace(RESTARTED, "")},
            "another container started": {"kafka": CRASH_KAFKA.replace(RESTARTED, RESTARTED.replace("4824", "0000"))},
            "the queue kept its entry": {"kafka": CRASH_KAFKA.replace("last count unavailable", "last count 1")},
            "the queue probe timed out": {"kafka": CRASH_KAFKA.replace("the container is not running, or is paused", "context deadline exceeded")},
            "the event did not arrive": {"kafka": CRASH_KAFKA.replace(PROBE, AT % 288 + "kafka-persistent: missing expected events\n")},
            "RabbitMQ passed": {"rabbit_result": "PASS"},
            "RabbitMQ timed out": {"rabbit": CRASH_RABBIT.replace("connect: connection refused", "i/o timeout")},
            "no RabbitMQ request": {"rabbit": CRASH_RABBIT.replace(REFUSED_CONNECTION, "")},
            "the gateway kept running": {"cleanup": cleanup.replace("exited exit=1", "running exit=0")},
            "another exit code": {"cleanup": cleanup.replace("exit=1", "exit=139")},
            "out of memory": {"cleanup": cleanup.replace("exit=1 oom=false", "exit=1 oom=true")},
            "no crash in the log": {"cleanup": GATEWAY + EXITED},
            "an abort": {"cleanup": cleanup.replace("Segmentation fault", "Aborted")},
            "another thread": {"cleanup": cleanup.replace("msgr-worker-1", "kafka_manager")},
            "another address": {"cleanup": cleanup.replace("[0x7f5000000000]", "[0x7f5000000010]")},
            "a longer backtrace": {"cleanup": cleanup.replace(FRAMES, FRAMES + "         3: clone()\n")},
            "a named frame": {"cleanup": cleanup.replace("2: [", "2: (RGWOp::execute()+0x10) [")},
            "another container exited before": {"cleanup": EXITED.replace("e34d", "0000") + CRASHED},
            "another container exited after": {"cleanup": CRASHED + EXITED.replace("e34d", "0000")},
            "a cleanup error": {"cleanup": cleanup + "    services_integration.go:260: terminate gateway: context deadline exceeded\n"},
            "a panic": {"cleanup": cleanup + "panic: runtime error\n"},
        }
        for what, changes in others.items():
            with self.subTest(what):
                changed = crash_mode(**changes)
                self.assertNotEqual(changed, crash_mode())
                self.assertEqual(self.classes(changed, network="bridge"), {})
                self.assertEqual(self.classes(changed, PASSED["host"]), {})

    def test_an_error_outside_the_modes_keeps_the_failure(self):
        line = "    user_external_services_integration_test.go:20: cleanup: exit 1\n"
        self.assertEqual(self.classes(crash_mode(), PASSED["host"], after=line), {})


class Entries(unittest.TestCase):
    def test_entries_name_tests_that_exist_and_explain_themselves(self):
        found = tests.find_tests()
        for entry in expected.EXPECTED:
            self.assertEqual(set(entry) - {"intermittent"}, {"issue", "releases", "tests", "reason", "unverified", "evidence", "logged"})
            self.assertLessEqual(set(entry["tests"]), set(found))
            for modes in entry["tests"].values():
                self.assertLessEqual(set(expected.selected(modes, "")), {"host", "bridge"})
            self.assertTrue(entry["evidence"] and entry["logged"] and entry["reason"] and entry["unverified"])


if __name__ == "__main__":
    unittest.main()
