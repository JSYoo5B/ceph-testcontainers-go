"""Record write latency on Docker's filesystem while native tests run.

A hosted runner's storage can stop completing writes for several seconds. A
test that fails meanwhile did nothing wrong, but its log does not say so.
WriteProbe times one small synchronous write a second beside the tests, and
verdict compares its slow samples with the run times of the failed tests.

The write replaces one block that is already allocated and calls fdatasync,
so it waits for the device and forces no commit of the filesystem journal,
which can include the data of other files. A write can still wait behind a
commit that another process started and that waits for a container whose I/O a
test limits. Such a delay is the test's own. The probe therefore writes
nothing while a container has an I/O limit, and drops a slow write during
which one had a limit. A record that is missing, failed or did not cover the
whole run never counts as a stall.
"""

import datetime
import glob
import json
import os
from pathlib import Path
import subprocess
import tempfile
import threading
import time

import go_test_log


INTERVAL_SECONDS = 1.0
BLOCK_BYTES = 4096
# Samples at least this slow are kept one by one; the others only count in
# the percentiles.
SLOW_SECONDS = 0.5
# A sample at least this slow is a runner storage stall. Ordinary hosted runs
# stay below 0.3 s (docs/contributing/ci.md, "Runner storage stalls").
STALL_SECONDS = 5.0
# How long stop waits for a write that is still in flight.
STOP_SECONDS = 25.0
CGROUP_ROOT = "/sys/fs/cgroup"
VERDICT_FILE = "runner-stall.json"


def docker_root():
    result = subprocess.run(["docker", "info", "--format", "{{.DockerRootDir}}"], capture_output=True, text=True,
                            timeout=30)
    root = result.stdout.strip()
    if result.returncode or not root.startswith("/"):
        raise OSError("Docker data root is unavailable")
    return root


def probe_directory(candidates, root=docker_root, stat=os.stat):
    """The first candidate on the filesystem of Docker's data root."""
    device = stat(root()).st_dev
    for candidate in candidates:
        if stat(candidate).st_dev == device:
            return Path(candidate)
    raise OSError("no writable directory is on Docker's filesystem")


def io_limited(root=CGROUP_ROOT):
    """Whether a container's cgroup has a cgroup v2 I/O limit now. io.max
    lists only devices with a limit."""
    for pattern in ("system.slice/docker-*.scope/**/io.max", "docker/**/io.max"):
        for path in glob.iglob(os.path.join(root, pattern), recursive=True):
            try:
                if Path(path).read_text().strip():
                    return True
            except OSError:
                # The container ended meanwhile.
                continue
    return False


def synchronous_write(descriptor):
    os.pwrite(descriptor, os.urandom(BLOCK_BYTES), 0)
    # macOS has no fdatasync; CI runs on Linux.
    getattr(os, "fdatasync", os.fsync)(descriptor)


class WriteProbe:
    """Times synchronous writes from start to stop on its own thread."""

    def __init__(self, candidates, root=docker_root, write=synchronous_write, interval=INTERVAL_SECONDS,
                 stop_seconds=STOP_SECONDS, limited=io_limited):
        self.candidates, self.root, self.write = candidates, root, write
        self.interval, self.stop_seconds = interval, stop_seconds
        self.limited, self.skipped, self.discarded = limited, 0, 0
        # Whether a write is in flight, and whether watch saw a limit during it.
        self.writing, self.exposed, self.finished = False, False, threading.Event()
        self.samples, self.error, self.cpu_seconds = [], None, 0.0
        self.stopping, self.thread = threading.Event(), None
        self.started_at, self.origin = time.time(), time.monotonic()

    def now(self):
        """Seconds since the probe was made, the clock of every record."""
        return time.monotonic() - self.origin

    def start(self):
        try:
            directory = probe_directory(self.candidates, self.root)
            file = tempfile.TemporaryFile(dir=directory, buffering=0)
        except (OSError, subprocess.SubprocessError) as error:
            self.error = str(error)[:200]
            return self
        self.thread = threading.Thread(target=self.sample, args=(file,), daemon=True)
        self.thread.start()
        threading.Thread(target=self.watch, daemon=True).start()
        return self

    def watch(self):
        """Look for an I/O limit while a write is in flight.

        A limit can start after the check before the write, and the write can
        complete because the limit ended, so checks around it are not enough.
        A limit that falls between two looks is shorter than the interval and
        cannot explain a stall."""
        while not self.finished.wait(self.interval):
            if self.writing and self.limited():
                self.exposed = True

    def timed_write(self, descriptor):
        self.exposed, self.writing = False, True
        began = self.now()
        self.write(descriptor)
        duration = self.now() - began
        self.writing = False
        if duration >= SLOW_SECONDS and (self.exposed or self.limited()):
            self.discarded += 1
        else:
            self.samples.append((began, duration))

    def sample(self, file):
        try:
            with file:
                # The first write allocates the block, so it is not a sample.
                self.write(file.fileno())
                while True:
                    began = self.now()
                    if self.limited():
                        self.skipped += 1
                    else:
                        self.timed_write(file.fileno())
                    self.cpu_seconds = time.thread_time()
                    if self.stopping.wait(max(0.0, self.interval - (self.now() - began))):
                        return
        except OSError as error:
            self.error = str(error)[:200]
        finally:
            self.finished.set()

    def stop(self):
        """End sampling and return the record. A write in flight belongs to
        it, so stop waits for that write within its bound."""
        ended = self.now()
        self.stopping.set()
        if self.thread is not None:
            self.thread.join(self.stop_seconds)
            if self.thread.is_alive():
                self.error = "a write did not complete within %g s after the tests" % self.stop_seconds
        samples = list(self.samples)
        seconds = sorted(duration for _, duration in samples)
        record = {"started_at": timestamp(self.started_at), "seconds": round(ended, 3),
                  "interval_seconds": self.interval, "write_bytes": BLOCK_BYTES, "stall_seconds": STALL_SECONDS,
                  "complete": self.error is None and bool(samples), "error": self.error, "samples": len(samples),
                  "skipped_while_limited": self.skipped, "discarded_while_limited": self.discarded,
                  "cpu_seconds": round(self.cpu_seconds, 3),
                  "slow": [{"at": timestamp(self.started_at + began), "offset": round(began, 3),
                            "seconds": round(duration, 3)} for began, duration in samples if duration >= SLOW_SECONDS]}
        if seconds:
            record["latency_seconds"] = {name: round(seconds[min(len(seconds) - 1, int(len(seconds) * share))], 6)
                                         for name, share in (("p50", 0.5), ("p99", 0.99), ("max", 1.0))}
        return record


def timestamp(seconds):
    return datetime.datetime.fromtimestamp(seconds, datetime.timezone.utc).isoformat(timespec="milliseconds")


class TestTimes:
    """When each test of a verbose Go log ran, from the arrival of its lines.

    A subtest's result line is printed only when its parent ends, so the end
    is the start plus the time that the result line reports. A parallel test
    starts again at its CONT line, and Go does not count its pause."""

    def __init__(self):
        self.began, self.windows = {}, {}

    def line(self, line, now):
        line = line.rstrip("\r\n")
        if run := go_test_log.RUN_LINE.fullmatch(line):
            self.began[run[1]] = now
        elif line.startswith("=== CONT"):
            name = line[len("=== CONT"):].strip()
            if name in self.began:
                self.began[name] = now
        elif result := go_test_log.RESULT_LINE.fullmatch(line):
            began = self.began.get(result[2])
            if began is not None:
                self.windows[result[2]] = (began, began + float(result[3]))


def verdict(record, windows, failed_tests):
    """Whether a stall overlaps the run time of every failed test.

    A failed test with a failed subtest is judged by its subtests. One failed
    test without a stall makes the whole failure an ordinary one."""
    failed = [name for name in failed_tests if name != "package failure"]
    leaves = [name for name in failed if not any(other.startswith(name + "/") for other in failed)]
    if not record or not record.get("complete"):
        return {"stalled": False, "reason": "no complete write latency record", "tests": {}}
    stalls = [sample for sample in record["slow"] if sample["seconds"] >= record["stall_seconds"]]
    tests = {}
    for name in leaves:
        if name in windows:
            began, ended = windows[name]
            found = [sample for sample in stalls
                     if sample["offset"] <= ended and began <= sample["offset"] + sample["seconds"]]
            if found:
                tests[name] = found
    if not leaves:
        reason = "no failed test is named"
    elif len(tests) < len(leaves):
        reason = "no stall during " + ", ".join(name for name in leaves if name not in tests)
    else:
        reason = None
    return {"stalled": reason is None, "reason": reason, "tests": tests}


def record_verdict(directory, report):
    """Write VERDICT_FILE beside a native report whose failure is a stall.

    The runtime workflow allows its one retry only when this file exists, so
    a head without this module, or a run that crashed, keeps its failure."""
    if (report.get("runner_stall") or {}).get("stalled"):
        (Path(directory) / VERDICT_FILE).write_text(
            json.dumps(report["runner_stall"], indent=2, sort_keys=True) + "\n", encoding="utf-8")


def summary(report):
    """Markdown for the job summary of a failed native run, or nothing."""
    found, latency = report.get("runner_stall"), report.get("write_latency")
    if not found:
        return ""
    lines = ["### Runner storage during the failed tests", ""]
    if found["stalled"]:
        lines += ["Infrastructure stall: the runner's storage did not complete a write during every failed test.", "",
                  "| Failed test | Slow write (UTC) | Seconds |", "| --- | --- | ---: |"]
        lines += ["| `%s` | %s | %.1f |" % (name, sample["at"], sample["seconds"])
                  for name, samples in sorted(found["tests"].items()) for sample in samples]
    else:
        lines.append("Not a runner storage stall: " + found["reason"] + ".")
    if latency:
        lines += ["", "%d writes were timed, the slowest took %.3f s. A stall takes at least %g s."
                  % (latency["samples"], (latency.get("latency_seconds") or {}).get("max", 0), latency["stall_seconds"])]
        if latency["error"]:
            lines.append("The record is incomplete: " + latency["error"] + ".")
    return "\n".join(lines) + "\n\n"
