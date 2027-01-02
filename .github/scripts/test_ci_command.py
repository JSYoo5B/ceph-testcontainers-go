import json
import os
import subprocess
import tempfile
import unittest
from unittest import mock

import ci_command as ci

OLD, NEW = "a" * 40, "b" * 40
DEFAULT = ci.tests.RELEASES[0]


class GitHub:
    """The part of the API that the script uses. Commands go to pull request 7."""

    def __init__(self, sha=OLD):
        self.sha, self.repository = sha, "o/r"
        self.comments, self.reactions, self.statuses, self.jobs, self.runs = [], {}, [], {}, []
        self.cancelled = []
        self.edited = set()
        self.others = {}  # number: (head, comments) of more open pull requests
        self.newest_first = True

    def comment(self, body, association="OWNER", user="User"):
        number = len(self.comments) + 1
        self.comments.append({"id": number, "node_id": str(number), "body": body, "author_association": association,
                              "user": {"type": user}, "reactions": {"confused": 0, "eyes": 0}})
        return self.comments[-1]

    def react(self, comment, login=ci.BOT, content="confused"):
        self.reactions.setdefault(comment["id"], []).append({"user": {"login": login}, "content": content})
        comment["reactions"][content] += 1

    def __call__(self, path, method="GET", **fields):
        path, _, query = path.partition("?")
        parts = path.split("/")
        if method == "GET":
            if path == "pulls":
                if "head=" in query and not query.endswith("&head=o%3Atopic%2F%231"):
                    return []
                heads = {7: self.sha, **{number: head for number, (head, _) in self.others.items()}}
                return [{"number": number, "head": {"sha": heads[number]}}
                        for number in sorted(heads, reverse=self.newest_first)]
            if parts[0] == "pulls" and int(parts[1]) in self.others:
                return {"head": {"sha": self.others[int(parts[1])][0]}}
            if parts[0] == "issues" and parts[1].isdigit() and int(parts[1]) in self.others:
                return self.others[int(parts[1])][1]
            if parts[0] == "pulls":
                return {"head": {"sha": self.sha, "repo": {"full_name": self.repository}}}
            if path == "issues/7/comments":
                return list(self.comments)
            if path.endswith("/reactions"):
                return [r for r in self.reactions.get(int(parts[2]), []) if query == "content=" + r["content"]]
            if path.endswith("/statuses"):
                return [status for status in reversed(self.statuses) if status["sha"] == parts[1]]
            if path.endswith("/runs"):
                return {"workflow_runs": self.runs}
        elif parts[0] == "statuses":
            return self.statuses.append({"sha": parts[1], "creator": {"login": ci.BOT}, **fields})
        elif path == "issues/7/comments":
            return self.comment(fields["body"], "NONE", "Bot") and None
        elif path.endswith("/reactions"):
            comment = self.comments[int(parts[2]) - 1]
            return self.react(comment, content=fields["content"])
        elif path.endswith("/cancel"):
            return self.cancelled.append(int(parts[2]))
        raise AssertionError((method, path))

    def graphql(self, command, *, input, **options):
        if command != ["gh", "api", "graphql", "--input", "-"]:
            raise AssertionError(command)
        ids = json.loads(input)["variables"]["ids"]
        nodes = [{"lastEditedAt": "now" if int(node) in self.edited else None} for node in ids]
        return subprocess.CompletedProcess(command, 0, json.dumps({"data": {"nodes": nodes}}))

    def jobs_of(self, run):
        return self.jobs.get(run, [])

    def state(self, context=ci.GATE, sha=None):
        return next((status["state"] for status in reversed(self.statuses)
                     if status["context"] == context and status["sha"] == (sha or self.sha)), None)


class Case(unittest.TestCase):
    def setUp(self):
        self.github, self.outputs = GitHub(), {}
        for patch in (mock.patch.object(ci, "api", self.github),
                      mock.patch.object(ci.subprocess, "run", lambda *a, **kw: self.github.graphql(*a, **kw)),
                      mock.patch.object(ci, "checked_out", lambda directory: self.github.sha),
                      mock.patch.object(ci, "all_jobs", lambda run: self.github.jobs_of(int(run))),
                      mock.patch.object(ci.tests, "write_output", self.outputs.__setitem__),
                      mock.patch.object(ci.tests, "published_releases", lambda: ["18.2.8", *ci.tests.RELEASES]),
                      mock.patch.dict(os.environ, {"GITHUB_SERVER_URL": "https://g", "GITHUB_REPOSITORY": "o/r", "GITHUB_RUN_ID": "0"}),
                      mock.patch("builtins.print")):
            patch.start()
            self.addCleanup(patch.stop)

    def say(self, body, association="OWNER"):
        """Post a comment and handle it. Returns the statuses that its run will report."""
        self.outputs.clear()
        self.run_id = int(os.environ["GITHUB_RUN_ID"]) + 1  # every comment starts a run
        os.environ["GITHUB_RUN_ID"] = str(self.run_id)
        event = {"comment": self.github.comment(body, association), "issue": {"number": 7}}
        ci.accept(event, ci.tests.ROOT)
        return list(json.loads(self.outputs.get("statuses", "{}")))

    def finish(self, results, sha=None, run=None, status=ci.REQUIRE):
        """End a run, the last one by default, whose items had these job conclusions."""
        run = run or self.run_id
        self.github.jobs[run] = [{"name": "%s / x %d" % (item, number), "conclusion": conclusion}
                                 for item, conclusions in results.items() for number, conclusion in enumerate(conclusions)]
        with mock.patch.dict(os.environ, {"GITHUB_RUN_ID": str(run)}):
            plans = {status + item: ["%s / x %d" % (item, i) for i in range(len(values))]
                     for item, values in results.items()}
            ci.finish(7, sha or self.github.sha, plans)

    def push(self, sha=NEW):
        self.github.sha = sha
        ci.publish_gate(7)


class Parse(unittest.TestCase):
    def test_words_and_releases_make_items(self):
        self.assertEqual(ci.parse("text\n/ci run rgw TestA* on 18.2.8 19.2.8\n"), [("run", [
            "rgw on 18.2.8", "rgw on 19.2.8", "TestA* on 18.2.8", "TestA* on 19.2.8"])])
        self.assertEqual(ci.parse("/ci require rgw on all"), [("require", ["rgw on all"])])
        self.assertEqual(ci.parse("/ci run TestA on 19.2.8+20.2.6"), [("run", ["TestA on 19.2.8+20.2.6"])])
        self.assertEqual(ci.parse("/ci retry"), [("retry", [])])

    def test_other_text_is_no_command(self):
        self.assertEqual(ci.parse("we use /ci run rgw here\n`/ci run rgw`\n/cirun"), [])

    def test_incomplete_commands_are_refused(self):
        for body in ("/ci", "/ci test rgw", "/ci run", "/ci run rgw on", "/ci retry on 18.2.8", "/ci drop"):
            with self.subTest(body), self.assertRaises(ValueError):
                ci.parse(body)

    def test_command_after_a_longer_closing_fence(self):
        self.assertEqual(ci.parse("```sh\n/ci drop rbd\n ````\n/ci retry"), [("retry", [])])

    def test_text_edits_come_from_graphql_even_with_identical_timestamps(self):
        comments = [{"id": i, "node_id": str(i), "created_at": "now", "updated_at": "now"} for i in range(2)]
        comments[0]["updated_at"] = "later"  # hidden
        nodes = [{"lastEditedAt": None}, {"lastEditedAt": "now"}]
        with mock.patch.object(ci.subprocess, "run") as query:
            query.return_value.stdout = json.dumps({"data": {"nodes": nodes}})
            self.assertEqual(ci.edited_ids(comments), {1})
            self.assertEqual(json.loads(query.call_args.kwargs["input"])["variables"]["ids"], ["0", "1"])
            query.return_value.stdout = json.dumps({"errors": [{}], "data": {"nodes": nodes}})
            with self.assertRaises(RuntimeError):
                ci.edited_ids(comments)


class Gate(Case):
    def test_finish_needs_each_planned_title(self):
        self.say("/ci require rbd TestRGWS3")
        titles = [job["title"] for job in json.loads(self.outputs["jobs"])]
        rbd = [title for title in titles if title.startswith("rbd on ")]
        other = [title for title in titles if title not in rbd]
        self.assertGreater(len(rbd), 1)
        for listed in (rbd[:1], rbd[:-1] + [rbd[0]], rbd[:-1] + ["rbd on " + DEFAULT + " / unexpected"], rbd):
            with self.subTest(listed=listed):
                self.github.jobs[self.run_id] = [{"name": title, "conclusion": "success"} for title in listed + other]
                ci.main(["finish", "--pull", "7", "--sha", OLD, "--statuses", self.outputs["statuses"]])
                self.assertEqual(self.github.state(ci.REQUIRE + "TestRGWS3 on " + DEFAULT), "success")
                self.assertEqual(self.github.state(), "success" if listed == rbd else "failure")

    def test_drop_checks_every_item_before_accepting_any(self):
        self.say("/ci require rbd")
        self.say("/ci drop rbd typo")
        self.assertEqual(self.github.state(), "pending")
        self.assertIn("not required", self.github.comments[-1]["body"])
        self.say("/ci drop rbd\n/ci run typo")
        self.assertEqual(self.github.state(), "pending")
        with mock.patch.object(ci.tests, "find_tests", return_value={}):
            self.say("/ci drop rbd")
        self.assertEqual(self.github.state(), "success")

    def test_only_an_accepted_drop_counts(self):
        self.say("/ci require rbd")
        drop = self.github.comment("/ci drop rbd\n/ci run typo")
        self.github.react(drop, login="someone", content="eyes")
        ci.publish_gate(7)
        self.assertEqual(self.github.state(), "pending")
        self.github.edited.add(drop["id"])
        ci.publish_gate(7)
        self.assertEqual(self.github.state(), "error")

    def test_edit_and_deletion_recompute_even_after_the_command_disappears(self):
        self.say("/ci require rbd")
        self.say("/ci drop rbd")
        drop = self.github.comments[-1]
        self.assertEqual(self.github.state(), "success")
        drop["updated_at"] = "later"  # hidden, no text edit
        ci.publish_gate(7)
        self.assertEqual(self.github.state(), "success")
        self.github.edited.add(drop["id"])
        for body in ("/ci drop rbd\n/ci run typo", "removed"):
            drop["body"] = body
            ci.publish_gate(7)
            self.assertEqual(self.github.state(), "error")
        self.github.comments.pop()
        ci.main(["edit", "--pull", "7"])
        self.assertEqual(self.github.state(), "pending")
        self.github.comments.clear()
        ci.main(["edit", "--pull", "7"])
        self.assertEqual(self.github.state(), "success")

    def test_examples_neither_start_runs_nor_change_requirements(self):
        self.say("/ci require rbd")
        for example in ("~~~sh\n%s\n~~~", "  ````text\n```\n%s\n````",
                        "    %s", "\t%s", "> %s", " %s"):
            with self.subTest(example):
                self.assertEqual(self.say(example % "/ci run rgw"), [])
                drop = self.github.comment(example % "/ci drop rbd")
                self.github.react(drop, content="eyes")
                ci.publish_gate(7)
                self.assertEqual(self.github.state(), "pending")

    def test_failure_reading_comments_withdraws_success_until_the_next_evaluation(self):
        ci.publish_gate(7)

        def unavailable(path, method="GET", **fields):
            if path.startswith("issues/7/comments?") and self.github.reactions:
                raise RuntimeError("comments unavailable")
            return self.github(path, method, **fields)

        with mock.patch.object(ci, "api", unavailable), self.assertRaisesRegex(RuntimeError, "comments unavailable"):
            self.say("/ci require rbd")
        self.assertEqual(self.github.state(), "error")
        ci.publish_gate(7)
        self.assertEqual(self.github.state(), "pending")

    def test_failure_rechecking_a_published_success_closes_the_gate(self):
        def unavailable(path, method="GET", **fields):
            if path == "pulls/7" and self.github.state() == "success":
                raise RuntimeError("cannot refresh head")
            return self.github(path, method, **fields)

        with mock.patch.object(ci, "api", unavailable), self.assertRaisesRegex(RuntimeError, "cannot refresh head"):
            ci.publish_gate(7)
        self.assertEqual(self.github.state(), "error")

    def test_a_later_requirement_cannot_validate_an_earlier_drop(self):
        drop = self.github.comment("/ci drop rbd")
        self.github.comment("/ci require rbd")
        ci.accept({"comment": drop, "issue": {"number": 7}}, ci.tests.ROOT)
        self.assertIn("not required", self.github.comments[-1]["body"])
        self.assertEqual(self.github.state(), "pending")

    def test_nothing_required_passes(self):
        self.push()
        self.assertEqual(self.github.state(), "success")

    def test_run_is_only_information(self):
        self.assertEqual(self.say("/ci run rgw"), ["ci run: rgw on " + DEFAULT])
        self.finish({"rgw on " + DEFAULT: ["failure"]}, status=ci.RUN)
        self.assertEqual(self.github.state("ci run: rgw on " + DEFAULT), "failure")
        self.assertEqual(self.github.state(), "success")

    def test_run_does_not_replace_a_required_result(self):
        self.say("/ci require rgw")
        self.finish({"rgw on " + DEFAULT: ["failure"] * 7})
        self.say("/ci run rgw")
        self.assertEqual(self.github.state(), "failure")
        self.finish({"rgw on " + DEFAULT: ["success"] * 7}, status=ci.RUN)
        self.assertEqual(self.github.state(), "failure")

    def test_one_comment_that_runs_and_requires_an_item_runs_it_once(self):
        for body in ("/ci run rgw\n/ci require rgw", "/ci require rgw\n/ci run rgw"):
            with self.subTest(body):
                self.assertEqual(self.say(body), ["ci require: rgw on " + DEFAULT])

    def test_the_last_required_run_decides_whichever_ends_last(self):
        item = "rgw on " + DEFAULT
        for first, last in (("success", "failure"), ("failure", "success")):
            for order in ((0, 1), (1, 0)):
                with self.subTest(first=first, last=last, order=order):
                    self.github = GitHub()
                    with mock.patch.object(ci, "api", self.github), mock.patch.object(ci, "all_jobs", self.github.jobs_of):
                        self.say("/ci require rgw")
                        older = self.run_id
                        self.say("/ci retry rgw")
                        runs = ((older, first), (self.run_id, last))
                        self.finish({item: [runs[order[0]][1]]}, run=runs[order[0]][0])
                        if order[0] == 0:
                            self.assertEqual(self.github.state(), "pending", "the retry is still running")
                        self.finish({item: [runs[order[1]][1]]}, run=runs[order[1]][0])
                        self.assertEqual(self.github.state(), last)
                        self.assertEqual(self.github.state(ci.REQUIRE + item), last)

    def test_a_late_result_that_was_already_being_written_does_not_count(self):
        self.say("/ci require rgw")
        late = {"sha": OLD, "context": "ci require: rgw on " + DEFAULT, "creator": {"login": ci.BOT}, "state": "success",
                "target_url": ci.run_url()}
        self.say("/ci retry rgw")
        self.github.statuses.append(late)
        ci.publish_gate(7)
        self.assertEqual(self.github.state(), "pending")

    def test_only_success_of_every_job_opens_the_gate(self):
        for conclusions in (["success", "failure"], ["success", "cancelled"], ["success", "skipped"], ["success", None], []):
            with self.subTest(conclusions):
                self.github = GitHub()
                with mock.patch.object(ci, "api", self.github), mock.patch.object(ci, "all_jobs", self.github.jobs_of):
                    self.say("/ci require rgw on 18.2.8")
                    self.assertEqual(self.github.state(), "pending")
                    self.finish({"rgw on 18.2.8": conclusions})
                    self.assertEqual(self.github.state(), "failure")
                    self.finish({"rgw on 18.2.8": ["success", "success"]})
                    self.assertEqual(self.github.state(), "success")

    def test_a_push_keeps_the_requirement_and_drops_the_result(self):
        self.say("/ci require rgw")
        self.finish({"rgw on " + DEFAULT: ["success"]})
        self.push()
        self.assertEqual(self.github.state(), "pending")
        self.finish({"rgw on " + DEFAULT: ["success"]}, sha=OLD)
        self.assertEqual(self.github.state(), "pending", "a late result of the earlier commit")
        self.assertEqual(self.say("/ci retry"), ["ci require: rgw on " + DEFAULT])
        self.finish({"rgw on " + DEFAULT: ["success"]})
        self.assertEqual(self.github.state(), "success")

    def test_pull_requests_with_the_same_head_share_what_they_require(self):
        # A commit has one status of a name, whichever pull request it is for.
        item, other = "rgw on " + DEFAULT, "rbd on " + DEFAULT
        wants = {"id": 0, "node_id": "0", "body": "/ci require rbd", "author_association": "OWNER", "user": {"type": "User"},
                 "reactions": {"confused": 0, "eyes": 0}}
        for newest_first in (True, False):
            for same_head in (True, False):
                with self.subTest(newest_first=newest_first, same_head=same_head):
                    self.github = GitHub()
                    self.github.newest_first = newest_first
                    self.github.others = {8: (OLD, []), 9: (OLD if same_head else NEW, [wants])}
                    with mock.patch.object(ci, "api", self.github), mock.patch.object(ci, "all_jobs", self.github.jobs_of):
                        self.say("/ci require rgw")
                        ci.main(["push", "--head", "o:topic/#1"])
                        self.assertEqual(self.github.state(), "pending", "after a push")
                        ci.publish_gate(8)
                        self.assertEqual(self.github.state(), "pending", "after an event of the one that requires nothing")
                        self.finish({item: ["success"]})
                        self.assertEqual(self.github.state(), "pending" if same_head else "success")
                        self.say("/ci drop rgw")
                        self.assertEqual(self.github.state(), "pending" if same_head else "success")
                        self.finish({other: ["success"]})
                        self.assertEqual(self.github.state(), "success")

    def test_items_are_retried_and_dropped_one_by_one(self):
        self.say("/ci require rgw rbd")
        self.finish({"rgw on " + DEFAULT: ["success"], "rbd on " + DEFAULT: ["failure"]})
        self.assertEqual(self.github.state(), "failure")
        self.assertEqual(self.say("/ci retry"), ["ci require: rbd on " + DEFAULT])
        self.say("/ci drop rbd")
        self.assertEqual(self.github.state(), "success")


class Refusal(Case):
    def refused(self, body, reason, **options):
        self.assertEqual(self.say(body, **options), [])
        self.assertIn(reason, self.github.comments[-1]["body"])
        self.assertEqual(ci.required_by(7)[0], [])

    def test_a_command_is_taken_whole_or_not_at_all(self):
        self.refused("/ci require rgw\n/ci require TestNothing*", "no test matches")
        self.refused("/ci require rgw on 18.2.8 18.2.99", "no image is published for Ceph 18.2.99")

    def test_unknown_people_and_forks_get_no_run(self):
        self.refused("/ci require rgw", "only collaborators", association="CONTRIBUTOR")
        self.github.repository = "fork/r"
        self.refused("/ci require rgw", "fork")

    def test_retry_needs_a_requirement(self):
        self.refused("/ci retry rgw", "not required")

    def test_nobody_else_can_mark_a_command_as_refused(self):
        self.say("/ci require rgw")
        self.github.react(self.github.comments[0], login="someone")
        self.assertEqual(ci.required_by(7)[0], ["rgw on " + DEFAULT])

    def test_a_comment_without_a_command_changes_nothing(self):
        self.assertEqual(self.say("what does /ci do?"), [])
        self.assertEqual((len(self.github.comments), self.github.statuses), (1, []))


class FixedImage(Case):
    """Tests that always run one Ceph release, whatever the item says."""

    name = next(iter(ci.tests.FIXED))
    release = ci.tests.FIXED[name][0]

    def setUp(self):
        super().setUp()
        published = mock.patch.object(ci.tests, "published_releases", lambda: [self.release, "18.2.8", *ci.tests.RELEASES])
        published.start()
        self.addCleanup(published.stop)

    def jobs(self):
        return json.loads(self.outputs.get("jobs", "[]"))

    def test_another_release_is_refused_with_the_right_one(self):
        for command in ("/ci run %s on 19.2.8", "/ci run %s"):
            self.assertEqual(self.say(command % self.name), [])
            self.assertIn("always runs Ceph %s, so write `on %s`" % (self.release, self.release), self.github.comments[-1]["body"])

    def test_its_own_release_runs_it_with_its_image(self):
        item = "%s on %s" % (self.name, self.release)
        self.assertEqual(self.say("/ci run " + item), [ci.RUN + item])
        self.assertEqual([(job["tests"], job["release"], job["source"]) for job in self.jobs()],
                         [(self.name, *ci.tests.FIXED[self.name])])
        self.assertEqual(json.loads(self.outputs["statuses"]), {ci.RUN + item: [self.jobs()[0]["title"]]})

    def test_wider_selections_run_it_once_and_all_wait_for_it(self):
        self.assertEqual(len(self.say("/ci run cluster on %s %s %s" % (*ci.tests.RELEASES[:2], self.release))), 3)
        titles = [job["title"] for job in self.jobs()]
        self.assertEqual(len(titles), len(set(titles)))
        shared = [job["title"] for job in self.jobs() if set(job["tests"].split()) & set(ci.tests.FIXED)]
        self.assertEqual(len(shared), len(ci.tests.FIXED))
        self.assertTrue(all(title.startswith("%s %s / " % ci.tests.FIXED[self.name]) for title in shared))
        for planned in json.loads(self.outputs["statuses"]).values():
            self.assertLessEqual(set(shared), set(planned))
        self.say("/ci run rgw on " + ci.tests.RELEASES[0])
        self.assertFalse([job for job in self.jobs() if set(job["tests"].split()) & set(ci.tests.FIXED)])

    def test_a_failed_control_closes_the_gate_in_either_order(self):
        run, require = "run cluster on " + ci.tests.RELEASES[1], "require cluster on " + ci.tests.RELEASES[0]
        for lines in ((run, require), (require, run)):
            for conclusion, want in (("failure", "failure"), ("success", "success")):
                with self.subTest(lines=lines, conclusion=conclusion):
                    statuses = self.say("\n".join("/ci " + line for line in lines))
                    self.assertEqual(len(statuses), 2)
                    self.github.jobs[self.run_id] = [
                        {"name": job["title"], "conclusion": conclusion if set(job["tests"].split()) & set(ci.tests.FIXED) else "success"}
                        for job in self.jobs()]
                    ci.finish(7, self.github.sha, json.loads(self.outputs["statuses"]))
                    self.assertEqual({self.github.state(status) for status in statuses}, {want})
                    self.assertEqual(self.github.state(), want)


class TwoReleases(Case):
    """Tests that run an older and a newer release together."""

    name = "TestRGWRateLimitGatewayRelease"

    def jobs(self):
        return json.loads(self.outputs.get("jobs", "[]"))

    def test_a_pair_runs_its_tests_and_reports_under_its_own_item(self):
        pair = ci.tests.pairs_of([self.name])[0]
        item = "%s on %s" % (self.name, pair)
        self.assertEqual(self.say("/ci require " + item), [ci.REQUIRE + item])
        self.assertEqual([(job["tests"], job["release"]) for job in self.jobs()], [(self.name, pair)])
        self.assertEqual(self.github.state(), "pending")
        self.finish({item: ["success"]})
        self.assertEqual(self.github.state(), "success")

    def test_a_release_or_pair_without_the_test_is_refused_with_its_pairs(self):
        pairs = ci.tests.pairs_of([self.name])
        other = next(pair for pair in ci.tests.release_pairs() if pair not in pairs)
        for body in ("/ci run " + self.name, "/ci run %s on %s" % (self.name, other)):
            with self.subTest(body):
                self.assertEqual(self.say(body), [])
                self.assertIn("write `on` with one of: " + ", ".join(pairs), self.github.comments[-1]["body"])
        older, newer = pairs[0].split("+")
        for pair in ("%s+%s" % (newer, older), "17.2.8+20.2.6", "19.2.8+20", "19.2.8+"):
            with self.subTest(pair):
                self.assertEqual(self.say("/ci run %s on %s" % (self.name, pair)), [])
                self.assertIn("the supported pairs are", self.github.comments[-1]["body"])

    def test_both_releases_need_a_published_image(self):
        with mock.patch.object(ci.tests, "published_releases", lambda: list(ci.tests.RELEASES)):
            self.assertEqual(self.say("/ci run %s on 19.2.99+20.2.6" % self.name), [])
        self.assertIn("no image is published for Ceph 19.2.99", self.github.comments[-1]["body"])

    def finish_jobs(self, failed=""):
        """End the last run. The jobs whose title has the word fail."""
        self.github.jobs[self.run_id] = [
            {"name": job["title"], "conclusion": "failure" if failed and failed in job["title"] else "success"} for job in self.jobs()]
        ci.finish(7, self.github.sha, json.loads(self.outputs["statuses"]))

    def test_all_is_one_item_that_waits_for_every_pair(self):
        pairs = ci.tests.pairs_of([self.name])
        item = self.name + " on all"
        self.assertEqual(self.say("/ci require " + item), [ci.REQUIRE + item])
        self.assertEqual([job["release"] for job in self.jobs()], pairs)
        self.finish_jobs(failed=pairs[-1])
        self.assertEqual(self.github.state(), "failure")
        # A new commit has none of these results, and retry gives them all again.
        self.push()
        self.assertEqual(self.github.state(), "pending")
        self.assertEqual(self.say("/ci retry"), [ci.REQUIRE + item])
        self.assertEqual([job["release"] for job in self.jobs()], pairs)
        self.finish_jobs()
        self.assertEqual(self.github.state(), "success")
        self.push("c" * 40)
        self.say("/ci drop " + item)
        self.assertEqual(self.github.state(), "success")

    def test_all_plans_what_a_release_plans(self):
        """The pairs with a fixed patch too, each once."""
        tests = ci.tests.find_tests()
        for word in ("TestRollingUpgrade*", "TestRollingUpgradeTentaclePatch", "TestRollingUpgradeRefusesThreeReleases", "cephfs", "all"):
            with self.subTest(word):
                chosen = ci.tests.select([word], tests)
                planned = ci.tests.matrix(ci.tests.plan(chosen, tests, ci.tests.expand(["all"], chosen)))
                self.say("/ci require %s on all" % word)
                self.assertCountEqual([(job["tests"], job["release"], job["source"]) for job in self.jobs()],
                                      [(job["tests"], job["release"], job["source"]) for job in planned])
                self.assertEqual(json.loads(self.outputs["statuses"]),
                                 {ci.REQUIRE + word + " on all": [job["title"] for job in self.jobs()]})
                self.finish_jobs()
                self.say("/ci drop %s on all" % word)

    def test_all_shares_the_jobs_of_a_release_named_beside_it(self):
        pair = ci.tests.pairs_of([self.name])[0]
        self.assertEqual(len(self.say("/ci run %s on all\n/ci require %s on %s" % (self.name, self.name, pair))), 2)
        titles = [job["title"] for job in self.jobs()]
        self.assertEqual(len(titles), len(set(titles)))
        self.finish_jobs(failed=pair)
        self.assertEqual(self.github.state(), "failure")

    def test_a_named_pair_without_the_test_is_refused_beside_a_right_one(self):
        pairs = ci.tests.pairs_of([self.name])
        other = next(pair for pair in ci.tests.release_pairs() if pair not in pairs)
        for right in (pairs[0], "all"):
            with self.subTest(right):
                self.assertEqual(self.say("/ci require %s on %s\n/ci run %s on %s" % (self.name, other, self.name, right)), [])
                self.assertEqual(self.jobs(), [])
                self.assertIn("has no test for " + other, self.github.comments[-1]["body"])

    def test_a_required_pair_that_a_push_removes_keeps_the_gate_closed(self):
        gone, kept = ci.tests.pairs_of([self.name])
        item = "%s on %s" % (self.name, gone)
        self.say("/ci require " + item)
        self.finish_jobs()
        self.assertEqual(self.github.state(), "success")
        self.push()
        spec = next(spec for spec in ci.tests.mixed()[self.name] if ci.tests.fits(kept, spec))
        with mock.patch.object(ci.tests, "mixed", lambda: {self.name: (spec,)}):
            for body in ("/ci retry", "/ci retry\n/ci run %s on %s" % (self.name, kept)):
                with self.subTest(body):
                    self.assertEqual(self.say(body), [])
                    self.assertIn("has no test for " + gone, self.github.comments[-1]["body"])
                    self.assertEqual(self.github.state(), "pending")
            self.say("/ci drop " + item)
            self.assertEqual(self.github.state(), "success")


class Superseded(Case):
    def test_only_runs_of_earlier_commits_of_this_pull_request_are_cancelled(self):
        def run(number, title, *names):
            self.github.jobs[number] = [{"name": name} for name in names]
            return {"id": number, "display_title": title, "html_url": ""}
        self.github.runs = [run(1, "#7", "Plan", "Commit " + OLD), run(2, "#7", "Commit " + NEW),
                            run(3, "#70", "Commit " + OLD), run(4, "#7", "Plan"),
                            run(5, "#7", "Commit ${{ needs.accept.outputs.sha }}")]
        self.github.sha = NEW
        ci.main(["push", "--head", "o:topic/#1"])
        self.assertEqual(set(self.github.cancelled), {1})

    def test_a_push_while_the_runs_are_read_does_not_cancel_the_run_of_the_new_head(self):
        # The event of OLD is handled late: the pull request moves to NEW, and
        # its run is already listed, before the handler looks at that run.
        self.github.runs = [{"id": number, "display_title": "#7", "html_url": ""} for number in (1, 2)]
        self.github.jobs = {1: [{"name": "Commit " + "c" * 40}], 2: [{"name": "Commit " + NEW}]}

        def jobs_of(run):
            if run == 2:
                self.github.sha = NEW
            return self.github.jobs[run]
        with mock.patch.object(ci, "all_jobs", jobs_of):
            ci.main(["push", "--head", "o:topic/#1"])
        self.assertEqual(set(self.github.cancelled), {1})

    def test_a_push_sets_the_gate_of_the_pull_requests_of_that_branch(self):
        ci.main(["push", "--head", "o:other"])
        self.assertIsNone(self.github.state())
        ci.main(["push", "--head", "o:topic/#1"])
        self.assertEqual(self.github.state(), "success")

    def test_the_run_checks_the_head_itself(self):
        self.github.sha = NEW
        for sha, expected in ((OLD, "false"), (NEW, "true")):
            ci.main(["current", "--pull", "7", "--sha", sha])
            self.assertEqual(self.outputs["current"], expected)


class Commands(Case):
    def test_accept_reads_the_event_file(self):
        with tempfile.NamedTemporaryFile("w", suffix=".json") as event:
            json.dump({"comment": self.github.comment("/ci run TestRGWS3 on 19.2.8"), "issue": {"number": 7}}, event)
            event.flush()
            with mock.patch.dict(os.environ, {"GITHUB_EVENT_PATH": event.name}):
                ci.main(["accept", "--head-directory", str(ci.tests.ROOT)])
        self.assertEqual([(job["title"], job["tests"]) for job in json.loads(self.outputs["jobs"])],
                         [("TestRGWS3 on 19.2.8 / rgw s3", "TestRGWS3")])
        self.assertEqual(self.outputs["sha"], OLD)


if __name__ == "__main__":
    unittest.main()
