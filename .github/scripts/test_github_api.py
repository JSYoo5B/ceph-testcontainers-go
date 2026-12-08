"""The real CLI adapter preserves paginated reads and server diagnostics."""
from contextlib import redirect_stdout, redirect_stderr
from io import StringIO
import json
import subprocess
import unittest
from unittest.mock import patch

import git_flow as flow


class APIReadTests(unittest.TestCase):
    def test_failed_read_exposes_server_diagnostic_and_never_retries(self):
        error = subprocess.CalledProcessError(1, ['gh', 'api'], stderr='gh: Server Error (HTTP 502)')
        output = StringIO()
        with patch.object(flow.subprocess, 'run', side_effect=error) as run, redirect_stderr(output):
            with self.assertRaises(subprocess.CalledProcessError):
                flow.api('actions/runs/42/attempts/2/jobs?per_page=50', pages='jobs')
        self.assertIn('HTTP 502', output.getvalue())
        self.assertIn('attempts/2/jobs', output.getvalue())
        self.assertEqual(run.call_count, 1)

    def test_paginated_jobs_keeps_every_page_including_partial_last_page(self):
        pages = [{'jobs': [{'id': i} for i in range(start, min(start + 50, 527))]}
                 for start in range(0, 527, 50)]
        with patch.object(flow.subprocess, 'run', return_value=subprocess.CompletedProcess(
                [], 0, stdout=json.dumps(pages))) as run:
            jobs = flow.api('actions/runs/42/attempts/2/jobs?per_page=50', pages='jobs')
        self.assertEqual([j['id'] for j in jobs], list(range(527)))
        args = run.call_args.args[0]
        self.assertIn('--paginate', args)
        self.assertIn('--slurp', args)
        self.assertIn('repos/' + flow.REPO + '/actions/runs/42/attempts/2/jobs?per_page=50', args)

    def test_job_page_fallback_is_bounded_and_only_for_server_errors(self):
        from promotion_reuse import attempt_jobs
        error = subprocess.CalledProcessError(1, ['gh'], stderr='gh: Server Error (HTTP 502)')
        paths = []

        def api(path, **kwargs):
            paths.append(path)
            if not path.endswith('per_page=10'):
                raise error
            return [{'id': 1}]

        with redirect_stdout(StringIO()):
            self.assertEqual(attempt_jobs(api, 42, 2), [{'id': 1}])
        self.assertEqual([p.rsplit('=', 1)[1] for p in paths], ['50', '30', '10'])
        for stderr, calls in [('HTTP 502', 3), ('HTTP 403', 1), ('connection reset', 1)]:
            with self.subTest(stderr=stderr), patch.object(flow, 'api', side_effect=subprocess.CalledProcessError(
                    1, ['gh'], stderr=stderr)) as api, redirect_stdout(StringIO()):
                with self.assertRaises(subprocess.CalledProcessError):
                    attempt_jobs(api, 42, 2)
                self.assertEqual(api.call_count, calls)



if __name__ == "__main__":
    unittest.main()
