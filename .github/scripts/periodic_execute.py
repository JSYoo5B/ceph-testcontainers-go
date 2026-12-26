#!/usr/bin/env python3
"""Execute a frozen periodic sample sequentially using existing CI receipts.

No fixture is shared across batches. Failed preparation and native execution
remain different outcomes. A dirty cleanup stops admission of further cases.
"""
import argparse
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import time
import uuid

import check_runtime_cleanup as cleanup
import in_test_images
import periodic_contracts as contracts
import periodic_selection as selection
import registry_pull
import run_image_matrix as images
import runner_stall
import runner_storage
import tag_scenarios as tags

ROOT = selection.ROOT
CLEANUP_RESERVE = 120
MIN_FREE_BYTES = 12 * (1 << 30)
SCHEDULE_HANDLER_CASES = ('empty-before', 'empty-invalid-interval', 'empty-invalid-start', 'empty-after',
                          'add', 'present-before', 'present-invalid-interval', 'present-invalid-start',
                          'present-after', 'cleanup', 'restored')
# Trash purge cases keep their bare names; mirror snapshot cases are prefixed.
SCHEDULE_CASES = {'version'} | set(SCHEDULE_HANDLER_CASES) | {'mirror-' + c for c in SCHEDULE_HANDLER_CASES}


def characterization(log):
    """Persist bounded native case outcomes, never source-derived instructions."""
    result = {}
    for line in Path(log).read_text().splitlines():
        if '{' not in line:
            continue
        try:
            row = json.loads(line[line.index('{'):])
        except ValueError:
            continue
        if (isinstance(row, dict) and row.get('case') in SCHEDULE_CASES
                and type(row.get('code')) is int and isinstance(row.get('out'), str)):
            if row['case'] in result:
                raise ValueError('duplicate characterization case cannot overwrite its first result')
            result[row['case']] = {'exit_code': row['code'],
                                  'stdout_sha256': hashlib.sha256(row['out'].encode()).hexdigest()}
            if row['case'] == 'version':
                result['version']['build'] = row['out'][:200]
    if set(result) != SCHEDULE_CASES:
        raise ValueError('characterization did not preserve every native control')
    return result


def observations(plan, item, record, log, prepared):
    rules = plan.get('contracts', {}).get(item['id'], {}).get('expectations', {})
    if contracts.SCHEDULE in item['tests']:
        record['characterization'] = characterization(log)
    for parent, rule in rules.items():
        if parent == contracts.SCHEDULE:
            cases = record['characterization']
            verdict = contracts.schedule_verdict(rule, cases, prepared.get('native_build'), cases['version']['build'])
        else:
            verdict = contracts.capability(log, parent, rule)
        record.setdefault('observations', {})[parent] = verdict
        if verdict in ('build_mismatch', 'unexpected_behavior'):
            record['classification'] = 'compatibility_difference'
        elif verdict not in ('supported', 'observed') and record['classification'] == 'passed':
            # observed means no rule exists for this build: nothing was
            # compared, so a passing entry stays passed.
            record['classification'] = 'characterized'


def stop(child):
    if child.poll() is None:
        os.killpg(child.pid, signal.SIGTERM)
        try:
            child.wait(timeout=10)
        except subprocess.TimeoutExpired:
            os.killpg(child.pid, signal.SIGKILL)
            child.wait()


def command(argv, log, seconds, env=None):
    """Bound a phase and its entire owned process group, including interruption."""
    started = time.monotonic()
    log = Path(log)
    log.parent.mkdir(parents=True, exist_ok=True)
    with log.open('w') as out:
        child = subprocess.Popen(argv, cwd=ROOT, env=env, stdout=out, stderr=subprocess.STDOUT,
                                 start_new_session=True)
        try:
            code = child.wait(timeout=max(1, seconds))
            timed_out = False
        except subprocess.TimeoutExpired:
            stop(child)
            code, timed_out = None, True
        except BaseException:
            stop(child)
            raise
    return {'exit_code': code, 'timed_out': timed_out,
            'elapsed_seconds': round(time.monotonic() - started, 3), 'passed': code == 0 and not timed_out}


# An aggregate must satisfy this compact core's tools; manifest availability
# alone is not artifact eligibility. The program runs on the python3 of the
# selected image, which is 3.6 on Reef 18.2.0 to 18.2.2: subprocess has no
# text or capture_output argument there.
AGGREGATE_PROBE = '''import shutil,subprocess,sys
try:
 import rados,cephfs
except ImportError:
 sys.exit(17)
tools=("ceph","ceph-mon","ceph-mgr","ceph-osd","rados","rbd","radosgw","radosgw-admin")
if not all(shutil.which(t) for t in tools): sys.exit(17)
print(subprocess.check_output(["ceph","--version"],universal_newlines=True).strip())
'''


def read_command(argv, seconds=60):
    return subprocess.run(argv, cwd=ROOT, capture_output=True, text=True, timeout=seconds, check=False)


def cpu_eligible(baseline, architecture, run=read_command):
    required = baseline.get(architecture)
    if not required:
        return True
    if required != 'x86-64-v3':
        return False
    result = run(['/lib64/ld-linux-x86-64.so.2', '--help'])
    return result.returncode == 0 and bool(re.search(r'x86-64-v3 \(supported, searched\)', result.stdout))


def role_environment(plan, prepared):
    """The CEPH_TEST_* variables of the prepared images. An aggregate (a
    historical patch, or the upstream image) serves the five dependency roles; the published role images
    serve the roles the plan references, which are the ones its entries
    declare, optional ones too, and SCENARIO_IMAGE_ROLES names exactly the
    roles supplied."""
    if plan['images']['layout'] == 'aggregate':
        roles = tuple(images.ROLE_ENV)
    else:
        roles = images.parse_roles(','.join(plan['images']['references']))
    environment = {images.DECLARABLE_ROLE_ENV[role]: prepared.get(role, prepared.get('all'))['reference'] for role in roles}
    environment.update(SCENARIO_IMAGE_LAYOUT='roles', SCENARIO_IMAGE_ROLES=','.join(roles))
    return environment


def prepare_images(plan, directory, deadline=None):
    directory.mkdir(parents=True, exist_ok=False)
    def remaining(limit):
        seconds = limit if deadline is None else min(limit, deadline - time.monotonic() - CLEANUP_RESERVE)
        if seconds <= 0:
            raise RuntimeError('image preparation exhausted the execution budget')
        return seconds
    def read(argv):
        return read_command(argv, remaining(60))
    info = read(['docker', 'info', '--format', '{{json .}}'])
    if info.returncode:
        raise RuntimeError('Docker engine info unavailable')
    platform = images.native_platform(json.loads(info.stdout))
    if platform != plan['platform']:
        raise RuntimeError('environment_ineligible: engine is not the planned native platform')
    if not cpu_eligible(plan['images'].get('cpu_baseline', {}), platform.split('/')[1], read):
        raise RuntimeError('environment_ineligible: image CPU baseline is unavailable')
    if plan['images']['eligibility'] != 'available':
        if plan['images'].get('unavailable_roles'):
            raise RuntimeError('artifact_unavailable: the aggregate supplies no '
                               + ','.join(plan['images']['unavailable_roles']) + ' role')
        raise RuntimeError('artifact_unavailable: catalogue has no usable image')
    if plan['images']['layout'] == 'aggregate':
        references = {'all': plan['images']['reference']}
    else:
        references = dict(plan['images']['references'])
    prepared, pulls = {}, {}
    for role, reference in references.items():
        def attempt(number, reference=reference, role=role):
            path = directory / (role + '-pull-' + str(number) + '.log')
            result = command(['docker', 'pull', '--platform', platform, reference], path, remaining(300))
            return result['exit_code'] or (1 if result['timed_out'] else 0), path.read_text()
        prepared[role] = registry_pull.resolve(role, reference, platform,
                lambda ref: read(['docker', 'image', 'inspect', ref]), attempt, pulls)
    environment = role_environment(plan, prepared)
    result = {'schema': 1, 'release': plan['release'], 'source': plan['images']['source'],
              'platform': platform, 'images': prepared,
              'pulls': pulls, 'prepared_environment': environment, 'preparation_passed': True}
    selection.write(directory / 'summary.json', result)
    # Record the native build string that the selected image reports.
    name = 'ctg-periodic-version-' + uuid.uuid4().hex
    try:
        probe = ['ceph', '--version']
        if plan['images']['layout'] == 'aggregate':
            probe = ['python3', '-c', AGGREGATE_PROBE]
        check = command(['docker', 'run', '--rm', '--name', name, '--network', 'none', '--entrypoint', probe[0],
                         environment['CEPH_TEST_ESSENTIAL_IMAGE'], *probe[1:]], directory / 'version.log', remaining(30))
        version = (directory / 'version.log').read_text().strip()
        if check['exit_code'] in (17, 127):
            raise RuntimeError('contract_inapplicable: discovery image lacks required core tools')
        if not check['passed']:
            raise RuntimeError('artifact_preflight_failure: native build query failed')
        if not re.search(r'^ceph version ' + re.escape(plan['release']) + r'(?:\s|$)', version):
            raise RuntimeError('artifact_version_mismatch: native build is not the selected release')
        result['native_build'] = version
        selection.write(directory / 'summary.json', result)
    finally:
        # Exact name owned by this invocation; never prune images or other sessions.
        read_command(['docker', 'rm', '--force', name])
    return result


def native(plan, item, directory, compiled):
    catalog = tags.load_catalog()
    selection.validate_plan(plan, catalog)
    bugs = tags.bug_selection(tags.load_bug_registry(), ','.join(plan['bug_compatibility']))
    inventory = (tags.discover_optional(catalog, bugs) if item['profile']['category'] == 'optional'
                 else tags.discover(catalog, bugs))
    p = item['profile']
    report = tags.run_profile(catalog, inventory, p['category'], p['batch'], p['package'], directory,
                             binary=compiled, selected_tests_text=','.join(item['tests']),
                             timeout_seconds=item['native_seconds'])
    return 0 if report['passed'] else 1


def persist(path, receipt):
    receipt.pop('receipt_sha256', None)
    receipt['receipt_sha256'] = selection.digest(receipt)
    selection.write(path, receipt)


def execute(plan_path, directory, trial=False, runner=command, deadline=None, binaries=None, chunk=None):
    plan_path, directory = Path(plan_path).resolve(), Path(directory).resolve()
    plan = json.loads(plan_path.read_text())
    catalog = tags.load_catalog()
    selection.validate_plan(plan, catalog)
    work_items = list(contracts.eligible(plan))
    revision = read_command(['git', 'rev-parse', 'HEAD'])
    if not trial and (revision.returncode or revision.stdout.strip() != plan['source_sha']
                      or read_command(['git', 'diff', '--quiet', 'HEAD']).returncode):
        raise ValueError('execution checkout differs from the frozen source commit')
    directory.mkdir(parents=True, exist_ok=False)
    receipt = {'schema': selection.SCHEMA, 'source_sha': plan['source_sha'],
               'source_provenance': 'working_tree_trial' if trial else 'verified_commit',
               'source_manifest': images.source_manifest(ROOT),
               'execution': os.environ.get('GITHUB_RUN_ID', '0') + '-' + os.environ.get('GITHUB_RUN_ATTEMPT', '1'),
               'mode': plan['mode'], 'cell': plan['cell'], 'reason': plan['reason'],
               'selected_at': plan['selected_at'], 'plan_sha256': plan['plan_sha256'],
               'release': plan['release'], 'source': plan['images']['source'], 'images': plan['images'],
               'bug_compatibility': plan['bug_compatibility'], 'plan': plan, 'entries': [],
               'advances': False, 'complete': False, 'classification': 'not_started'}
    if 'contracts' in plan:
        receipt['exclusions'] = [dict(row, entry=key) for key, rule in plan['contracts'].items()
                                 for row in rule['excluded']]
    if chunk is not None:
        # Chunks of one firing share the run attempt and can draw the same
        # cell: the chunk keeps their receipts apart.
        receipt['chunk'] = chunk
    result_path = directory / 'periodic-run.json'
    persist(result_path, receipt)
    started = time.monotonic()
    deadline = started + plan['budget_seconds'] if deadline is None else deadline
    environment = tags.go_environment()
    for key in images.DECLARABLE_ROLE_ENV.values():
        environment.pop(key, None)
    environment.pop('CEPH_TEST_IMAGE', None)
    # Execute independent fixtures sequentially inside this one allocation.
    environment['CEPH_TEST_PARALLEL'] = '1'
    try:
        print('Periodic cell ' + plan['cell'] + '; source ' + plan['source_sha'], flush=True)
        contracts.verify_exclusions(plan)
        if not work_items:
            receipt.update(complete=True, classification='no_eligible_work')
            return 0
        # Fresh hosted engines usually pass. Only insufficient admission permits
        # the existing standard hosted cleanup; shared hosts are never modified.
        def headroom(minimum):
            observed = runner_storage.storage_snapshot()
            selection.write(directory / 'storage-snapshot.json', observed)
            return (observed['layout']['verified'] and shutil.disk_usage(ROOT).free >= minimum
                    and all(fs['available_bytes'] >= minimum and not fs['below_mon_warn']
                            for fs in observed['filesystems']))
        if not headroom(MIN_FREE_BYTES):
            if os.environ.get('RUNNER_ENVIRONMENT') == 'github-hosted':
                runner([sys.executable, '.github/scripts/runner_storage.py', 'free', '--directory',
                        str(directory / 'runner-storage')], directory / 'storage.log', 180)
            if not headroom(MIN_FREE_BYTES):
                raise RuntimeError('environment_ineligible: insufficient runner disk headroom')
        prep_started = time.monotonic()
        modules = runner([sys.executable, '.github/scripts/tag_scenarios.py', 'modules', '--directory',
                          str(directory / 'modules')], directory / 'modules.log', 330, environment)
        if not modules['passed']:
            raise RuntimeError('module_preparation_failure')
        prepared = prepare_images(plan, directory / 'images', deadline)
        if not headroom(6 * (1 << 30)):
            raise RuntimeError('environment_ineligible: insufficient post-image headroom')
        receipt['prepared_images'] = prepared
        receipt['preparation_seconds'] = round(time.monotonic() - prep_started, 3)
        environment.update(prepared['prepared_environment'])
        # Compile receipts remain per profile; reuse only the same verified
        # binary, built with this cell's bug compatibility selection, for
        # another selection/network of that profile in this run.
        binaries = {} if binaries is None else binaries
        bugs = ','.join(plan['bug_compatibility'])
        for item in work_items:
            record = {'id': item['id'], 'profile': item['profile'], 'tests': item['tests'], 'network': item['network'],
                      'native_started': False, 'classification': 'not_started', 'phases': {}}
            receipt['entries'].append(record)
            persist(result_path, receipt)
            if deadline - time.monotonic() < item['native_seconds'] + CLEANUP_RESERVE + 240:
                record['classification'] = 'budget_not_started'
                break
            if not headroom(6 * (1 << 30)):
                record['classification'] = 'environment_ineligible'
                receipt['advances'] = True
                break
            p = item['profile']
            work = directory / item['id']
            work.mkdir()
            key = (p['id'], bugs)
            compiled = binaries.get(key, work / 'compile')
            snapshot = False
            try:
                if key not in binaries:
                    record['phases']['compile'] = runner([sys.executable, '.github/scripts/tag_scenarios.py', 'compile',
                        '--category', p['category'], '--batch', p['batch'], '--package', p['package'],
                        '--bug-compatibility', bugs, '--directory', str(compiled)], work / 'compile.log', 210, environment)
                    if not record['phases']['compile']['passed']:
                        record['classification'] = 'compile_failure'
                        receipt['advances'] = True
                        continue
                    binaries[key] = compiled
                snapshot_report = cleanup.snapshot(work / 'cleanup')
                if not snapshot_report['passed']:
                    raise RuntimeError('Docker baseline unavailable')
                snapshot = True
                args = [sys.executable, '.github/scripts/in_test_images.py', '--compile', str(compiled),
                        '--tests', ','.join(item['tests']), '--release', plan['release'],
                        '--directory', str(work / 'test-images')]
                if 'contracts' in plan:
                    args += ['--sample']
                if plan['images']['layout'] == 'aggregate':
                    # One release and source for every Ceph role; helpers
                    # and services under test are still prepared.
                    args += ['--discovery']
                record['phases']['test_images'] = runner(args, work / 'test-images.log', 300, environment)
                if not record['phases']['test_images']['passed']:
                    record['classification'] = 'image_preparation_failure'
                    report_path = work / 'test-images/summary.json'
                    if report_path.exists():
                        image_report = json.loads(report_path.read_text())
                        record['image_preparation'] = image_report
                        if image_report.get('classification') == 'contract_inapplicable':
                            record['classification'] = 'contract_inapplicable'
                    receipt['advances'] = True
                    raise RuntimeError('test image preparation failed')
                if deadline - time.monotonic() < item['native_seconds'] + CLEANUP_RESERVE:
                    record['classification'] = 'budget_not_started'
                    break
                environment['CEPH_TEST_NETWORK'] = item['network']
                record['native_admitted'] = True
                persist(result_path, receipt)  # durable checkpoint BEFORE starting native work
                record['phases']['native'] = runner([sys.executable, '.github/scripts/periodic_execute.py', 'native',
                        '--plan', str(plan_path), '--entry', item['id'], '--directory', str(work / 'native'),
                        '--compile', str(compiled)], work / 'execution.log', item['native_seconds'] + 30, environment)
                record['native_phase_finished'] = True
                native_path = work / 'native/report.json'
                report = json.loads(native_path.read_text()) if native_path.exists() else {}
                record['native'] = report
                record['classification'] = (report.get('classification', 'incomplete')
                                            if record['phases']['native']['passed'] else
                                            'timeout' if record['phases']['native']['timed_out'] else
                                            report.get('classification', 'native_failure'))
                # Only this executor can award a characterized outcome.
                if record['classification'] == 'characterized' or (
                        record['classification'] == 'passed' and
                        (not record['phases']['native']['passed'] or report.get('passed') is not True)):
                    record['classification'] = 'native_failure'
                # A stall of the runner is no result of the test. It neither
                # passes nor runs again: a sample looks for flaky tests.
                if (record['classification'] in tags.RETRYABLE
                        and (report.get('runner_stall') or {}).get('stalled') is True):
                    record['classification'] = 'runner_storage_stall'
                if record['classification'] == 'passed':
                    observations(plan, item, record, work / 'native/native.log', prepared)
            except InterruptedError:
                raise
            except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
                if record.get('native_phase_finished'):
                    record['classification'] = 'incomplete'
                elif record['classification'] == 'not_started':
                    record['classification'] = 'preparation_failure'
                record['error'] = type(error).__name__
                receipt['advances'] = True
            finally:
                marker = work / 'native/started.json'
                if marker.exists():
                    started_record = json.loads(marker.read_text())
                    if started_record.get('tests') == sorted(item['tests']):
                        record['native_started'] = True
                        receipt['advances'] = True
                if record.get('native_phase_finished') and not record['native_started']:
                    record['classification'] = 'preparation_failure'
                    receipt['advances'] = True
                if snapshot:
                    # A cleanup failure makes later native results unsafe.
                    checked = cleanup.check(work / 'cleanup', grace_seconds=30)
                    record['cleanup'] = checked
                    if not checked['passed']:
                        receipt['classification'] = 'cleanup_failure'
                persist(result_path, receipt)
            print(item['id'] + ': ' + record['classification'], flush=True)
            if receipt['classification'] == 'cleanup_failure':
                break
        receipt['complete'] = (len(receipt['entries']) == len(work_items) and
                all(r['classification'] in ('passed', 'characterized') and r['native_started'] and r.get('cleanup', {}).get('passed')
                    for r in receipt['entries']))
        if receipt['classification'] != 'cleanup_failure':
            receipt['classification'] = 'passed' if receipt['complete'] else 'incomplete_or_failed'
        if receipt['complete'] and (receipt.get('exclusions') or
                                    any(r['classification'] == 'characterized' for r in receipt['entries'])):
            receipt['classification'] = 'completed_with_differences'
    except InterruptedError:
        if receipt['classification'] != 'cleanup_failure':
            receipt['classification'] = 'interrupted'
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        receipt['error'] = str(error)[:250]
        kind = str(error).split(':', 1)[0]
        if receipt['classification'] != 'cleanup_failure':
            receipt['classification'] = 'preparation_failure'
            if kind in ('environment_ineligible', 'artifact_unavailable', 'artifact_version_mismatch',
                        'artifact_resolution_failure', 'artifact_preflight_failure', 'contract_inapplicable'):
                receipt['classification'] = kind
        receipt['advances'] = True
    finally:
        receipt['elapsed_seconds'] = round(time.monotonic() - started, 3)
        receipt['unstarted_entries'] = [e['id'] for e in work_items if e['id'] not in
                {r['id'] for r in receipt['entries'] if r['native_started']}]
        persist(result_path, receipt)
        summary = os.environ.get('GITHUB_STEP_SUMMARY')
        if summary:
            with open(summary, 'a') as out:
                out.write('### Periodic sample outcome\n\n`' + receipt['classification'] + '`; source `'
                          + plan['source_sha'] + '`; release `' + plan['release'] + '` from the `'
                          + plan['images']['source'] + '` image source; bug compatibility selection `'
                          + (','.join(plan['bug_compatibility']) or 'none') + '`.\n\n'
                          + str(len(receipt['unstarted_entries'])) + ' planned entries never started native work. '
                          'Failed/interrupted attempts remain incomplete; later passes do not erase them.\n')
                for row in receipt.get('exclusions', []):
                    out.write(f"- Excluded {row['parent']} (requires {row['required']})\n")
                for record in receipt['entries']:
                    if record['classification'] == 'runner_storage_stall':
                        out.write('\nInfrastructure stall, not a test result: `' + record['id'] + '`\n\n'
                                  + runner_stall.summary(record['native']))
                    for parent, verdict in record.get('observations', {}).items():
                        out.write(f"- {parent} — {verdict}\n")
    return 0 if receipt['complete'] else 1


def execute_bundle(plan_path, directory, trial=False, runner=command):
    """Run the random draw sequentially under one shared deadline and binary cache."""
    bundle = json.loads(Path(plan_path).read_text())
    selection.validate_bundle(bundle, tags.load_catalog())
    directory = Path(directory).resolve()
    directory.mkdir(parents=True, exist_ok=False)
    started = time.monotonic()
    deadline, binaries = started + bundle['budget_seconds'], {}
    receipt = {'schema': selection.BUNDLE_SCHEMA, 'source_sha': bundle['source_sha'],
               'execution': os.environ.get('GITHUB_RUN_ID', '0') + '-' + os.environ.get('GITHUB_RUN_ATTEMPT', '1'),
               'plan': bundle, 'versions': [], 'complete': False, 'classification': 'not_started'}
    chunk = bundle.get('chunk')
    if chunk is not None:
        receipt['chunk'] = chunk
    result_path = directory / 'periodic-bundle.json'
    persist(result_path, receipt)
    try:
        for plan in bundle['runs']:
            work_items = list(contracts.eligible(plan))
            if work_items and deadline - time.monotonic() < min(e['native_seconds'] for e in work_items) + CLEANUP_RESERVE + 570:
                receipt['classification'] = 'budget_not_started'
                break
            cell = selection.cell_name(plan)
            path = directory / (cell + '-plan.json')
            selection.write(path, plan)
            execute(path, directory / cell, trial, runner, deadline, binaries, chunk)
            outcome = json.loads((directory / cell / 'periodic-run.json').read_text())
            receipt['versions'].append({'release': plan['release'], 'source': plan['images']['source'], 'cell': cell,
                                        'bug_compatibility': plan['bug_compatibility'],
                                        'complete': outcome['complete'], 'classification': outcome['classification']})
            persist(result_path, receipt)
            if outcome['classification'] in ('cleanup_failure', 'interrupted'):
                receipt['classification'] = outcome['classification']
                break
        receipt['complete'] = (len(receipt['versions']) == len(bundle['runs'])
                               and all(row['complete'] for row in receipt['versions']))
        if receipt['classification'] == 'not_started':
            receipt['classification'] = 'passed' if receipt['complete'] else 'incomplete_or_failed'
        if receipt['complete'] and any(r['classification'] != 'passed' for r in receipt['versions']):
            receipt['classification'] = ('no_eligible_work' if all(r['classification'] == 'no_eligible_work'
                                                                  for r in receipt['versions'])
                                         else 'completed_with_differences')
    except InterruptedError:
        receipt['classification'] = 'interrupted'
    finally:
        receipt['unstarted_versions'] = [selection.cell_name(p) for p in bundle['runs']
                                         if selection.cell_name(p) not in {r['cell'] for r in receipt['versions']}]
        receipt['elapsed_seconds'] = round(time.monotonic() - started, 3)
        persist(result_path, receipt)
    return 0 if receipt['complete'] else 1


def execute_chunk(plan_path, chunk, directory, trial=False, runner=command):
    """Run one chunk of a frozen firing as a bundle with its own deadline."""
    firing = json.loads(Path(plan_path).read_text())
    selection.validate_chunked(firing, tags.load_catalog())
    if chunk is None or not 0 <= chunk < len(firing['chunks']):
        raise ValueError('the firing has no chunk ' + str(chunk))
    path = Path(plan_path).resolve().with_name('chunk-' + str(chunk) + '.json')
    selection.write(path, firing['chunks'][chunk])
    return execute_bundle(path, directory, trial, runner)


def interrupted(signum, frame):
    raise InterruptedError('periodic execution interrupted')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=('execute', 'native'))
    parser.add_argument('--plan', required=True, type=Path)
    parser.add_argument('--directory', required=True, type=Path)
    parser.add_argument('--entry')
    parser.add_argument('--compile', type=Path)
    parser.add_argument('--chunk', type=int, help='The chunk of a frozen firing that this job executes')
    parser.add_argument('--trial', action='store_true', help='Record a local working-tree trial rather than a verified Git checkout')
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGINT, interrupted)
    if args.command == 'execute':
        plan = json.loads(args.plan.read_text())
        if plan.get('schema') == selection.CHUNKED_SCHEMA:
            return execute_chunk(args.plan, args.chunk, args.directory, args.trial)
        run = execute_bundle if plan.get('schema') == selection.BUNDLE_SCHEMA else execute
        return run(args.plan, args.directory, args.trial)
    plan = json.loads(args.plan.read_text())
    item = next(e for e in contracts.eligible(plan) if e['id'] == args.entry)
    return native(plan, item, args.directory, args.compile)


if __name__ == '__main__':
    raise SystemExit(main())
