"""Controlled release-flow rehearsal with real Git history and API doubles.

This executes candidate correction, receipt verification and patch isolation.
The Actions/native records are synthetic: this is not a hosted or Ceph run.
"""
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

import promotion_reuse as reuse
from test_promotion_reuse import Facts, REPO


class ReleaseFlowTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.git('init', '-q', '-b', 'main')
        self.git('config', 'user.name', 'Release test')
        self.git('config', 'user.email', 'release@example.invalid')
        self.write('library', 'published\n')
        self.git('add', '.')
        self.git('commit', '-qm', 'published version')
        self.base = self.git('rev-parse', 'HEAD')
        self.git('tag', 'v1.2.0')
        self.git('switch', '-qc', 'develop')

    def git(self, *args):
        return subprocess.run(['git', *args], cwd=self.root, check=True,
                              capture_output=True, text=True,
                              env={**os.environ, 'GIT_CONFIG_NOSYSTEM': '1'}).stdout.strip()

    def write(self, name, content):
        (self.root / name).write_text(content)

    def commit(self, message):
        self.git('add', '.')
        self.git('commit', '-qm', message)
        return self.git('rev-parse', 'HEAD')

    def merge(self, branch):
        self.git('merge', '--no-ff', '-qm', 'reviewed correction', branch)
        return self.git('rev-parse', 'HEAD')

    def candidate(self):
        head = self.git('rev-parse', 'develop')
        tree = self.git('merge-tree', '--write-tree', self.base, head).splitlines()[0]
        # GitHub's test merge and publication merge can differ in commit
        # metadata while preserving precisely the same tree and parents.
        tested = self.git('commit-tree', tree, '-p', self.base, '-p', head, '-m', 'test merge')
        published = self.git('commit-tree', tree, '-p', self.base, '-p', head, '-m', 'production merge')
        return head, tree, tested, published

    def facts(self, identity, *, branch='main', number=40, attempt=1):
        head, tree, tested, published = identity
        facts = Facts()
        facts.pulls[0].update(merge_commit_sha=published)
        facts.pulls[0]['head'].update(ref='develop' if branch == 'main' else 'fix/patch', sha=head)
        facts.pulls[0]['base']['ref'] = branch
        run = facts.runs[0]
        run.update(id=number, run_number=number, run_attempt=attempt, head_sha=head,
                   head_branch=facts.pulls[0]['head']['ref'])
        jobs = facts.jobs.pop(40)
        for job in jobs:
            job['run_attempt'] = attempt
        jobs[-1]['name'] = reuse.gate(branch)
        facts.jobs[number] = jobs
        entries = facts.entries
        for entry in entries:
            row = entry['row']
            row['execution_key'].update(run_id=str(number), run_attempt=str(attempt))
            row['source'].update(checkout_commit=tested, checkout_tree=tree)
            row['row_sha256'] = reuse.row_digest(row)
        evidence = reuse.encode_evidence(entries)
        receipt = reuse.candidate_receipt(REPO, 7, branch, head, number, attempt,
                                         {'sha': tested, 'tree': tree, 'parents': [self.base, head]},
                                         facts.receipts[40]['coverage'], facts.receipts[40]['images'], jobs,
                                         reuse.evidence_summary(evidence))
        commits = {sha: Facts.commit(sha, tree, [self.base, head]) for sha in (tested, published)}

        def api(path, **kwargs):
            if path.startswith('git/commits/'):
                return commits[path.rsplit('/', 1)[1]]
            if '/pulls?' in path:
                return facts.pulls
            if '/jobs?' in path:
                return jobs
            if '/artifacts?' in path:
                return [{'name': reuse.artifact_name(reuse.CANDIDATE, attempt), 'expired': False}]
            if path.startswith('actions/workflows/'):
                return facts.runs
            raise AssertionError(path)

        def download(_):
            return {reuse.RECEIPT_FILE[reuse.CANDIDATE]: json.dumps(receipt).encode(),
                    reuse.EVIDENCE_FILE: evidence}

        def decide():
            return reuse.decide(api, download, REPO, branch, published, receipt['coverage']['digest'])

        return facts, receipt, decide

    def test_failed_candidate_and_two_reviewed_corrections_need_no_release_ref(self):
        self.write('feature', 'candidate\n')
        self.commit('feature')
        initial = self.candidate()
        facts, old_receipt, decide = self.facts(initial)
        facts.runs[0]['conclusion'] = 'failure'
        self.assertEqual(decide()[0]['disposition'], 'full-matrix')
        previous = initial[0]
        for round_number in (1, 2):
            self.git('switch', '-qc', f'fix/correction-{round_number}', 'develop')
            self.write('library', f'correction {round_number}\n')
            self.commit('correct blocking defect')
            self.git('switch', '-q', 'develop')
            corrected = self.merge(f'fix/correction-{round_number}')
            self.assertNotEqual(corrected, previous)
            identity = self.candidate()
            facts, receipt, decide = self.facts(identity, number=40 + round_number)
            result, reasons, evidence = decide()
            self.assertEqual(reasons, [])
            self.assertEqual(result['disposition'], 'reused')
            self.assertEqual(result['tested']['sha'], identity[2])
            self.assertEqual(result['publication']['sha'], identity[3])
            self.assertEqual(result['source']['run_id'], 40 + round_number)
            self.assertTrue(evidence)
            self.assertEqual(len(result['retried']), 1)
            saved = dict(receipt)
            receipt.update(old_receipt)
            self.assertEqual(decide()[0]['disposition'], 'full-matrix')
            receipt.clear()
            receipt.update(saved)
            facts.jobs[40 + round_number][3]['conclusion'] = 'cancelled'
            self.assertEqual(decide()[0]['disposition'], 'full-matrix')
            previous, old_receipt = corrected, saved
        self.assertNotIn('refs/heads/release/', self.git('show-ref'))

    def test_patch_excludes_unrelated_develop_features_and_reuses_its_own_receipt(self):
        self.write('next-version-feature', 'unrelated\n')
        self.commit('next feature')
        self.git('switch', '-qc', 'fix/bug', 'develop')
        self.write('library', 'fixed\n')
        correction = self.commit('fix published defect')
        self.git('switch', '-q', 'develop')
        self.merge('fix/bug')
        self.git('switch', '-qc', 'support/1.2', 'v1.2.0')
        self.git('switch', '-qc', 'fix/patch')
        self.git('cherry-pick', '-x', correction)
        patch = self.git('rev-parse', 'HEAD')
        tree = self.git('rev-parse', 'HEAD^{tree}')
        tested = self.git('commit-tree', tree, '-p', self.base, '-p', patch, '-m', 'patch test merge')
        published = self.git('commit-tree', tree, '-p', self.base, '-p', patch, '-m', 'patch merge')
        self.assertEqual(self.git('diff', '--name-only', 'v1.2.0', patch), 'library')
        self.assertNotIn('next-version-feature', self.git('ls-tree', '--name-only', published))
        _, _, decide = self.facts((patch, tree, tested, published), branch='support/1.2')
        result, reasons, _ = decide()
        self.assertEqual(reasons, [])
        self.assertEqual(result['publication'], {'branch': 'support/1.2', 'sha': published, 'tree': tree})
        self.assertEqual(self.git('rev-parse', 'v1.2.0'), self.base)


if __name__ == '__main__':
    unittest.main()
