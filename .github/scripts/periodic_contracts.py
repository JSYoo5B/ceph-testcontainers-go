"""Parent-level applicability and native observations for random discovery."""
from functools import cache
import json
import re

import in_test_images as images

SCHEDULE = 'TestDiscoveryTrashScheduleBoundary'
AUTH = {'TestAuthCiphersAndTicketLifetimes', 'TestAuthCiphersWithoutKeyTypeOption'}
KEY_TYPE = 'ceph-authtool --key-type'
# The client and control images must both report the observed build. The
# empty-policy removals are the only varying cases in this experiment.
SCHEDULE_BUILDS = {
    '19.2.2': ('0eceb0defba60152a8182f7bd87d164b639885b8', 0),
    '19.2.3': ('c92aebb279828e9c3c1f5d24613efca272649e62', 22),
}


@cache
def analyze(package, tags, parents, platform):
    tests = list(parents)
    command = images.analysis_command(package, tags, tests, platform)
    result = images.run(command, images.ANALYSIS_SECONDS)
    if result.returncode:
        raise ValueError('sample image analysis failed for ' + package + ' ' + tags)
    analysis = json.loads(result.stdout)
    if analysis.get('tags') != tags:
        raise ValueError('sample image analysis used different build tags')
    return images.validate_analysis(analysis, package, tests)


def exclusions(plan, item):
    """Use the same reachability analysis as preflight, before any pulls."""
    selection = plan['images']
    if selection['eligibility'] != 'available':
        return []
    selected = ([selection['reference']] if selection['layout'] == 'aggregate'
                else sorted(selection['references'].values()))
    profile = item['profile']
    tags = ','.join([profile['tags'], *plan['bug_compatibility']])
    result = []
    for use in analyze(profile['package'], tags, tuple(item['tests']), plan['platform']):
        ref = images.sample_reference(use, plan['release'])
        if ref is None or ref in selected:
            continue
        if not use['tests'] or not set(use['tests']) <= set(item['tests']):
            raise ValueError('unattributed sample image conflict')
        for parent in use['tests']:
            result.append({'parent': parent, 'reason': 'image_conflict', 'selected': selected,
                           'required': ref, 'position': use['position']})
    return result


def expectations(plan, tests):
    rules = {name: {'capability': KEY_TYPE} for name in sorted(AUTH.intersection(tests))}
    if SCHEDULE in tests:
        rule = {'operation': 'rbd_schedule_remove'}
        if plan['release'] in SCHEDULE_BUILDS:
            build, code = SCHEDULE_BUILDS[plan['release']]
            rule.update(build=build, empty_invalid_exit=code)
        rules[SCHEDULE] = rule
    return rules


def contract(plan, item):
    excluded = exclusions(plan, item)
    omitted = {row['parent'] for row in excluded}
    tests = sorted(set(item['tests']) - omitted)
    if omitted and tests and item['profile']['checker'] != 'none':
        raise ValueError('cannot split a checked suite')
    return {'excluded': excluded, 'tests': tests, 'expectations': expectations(plan, tests)}


def freeze(plan):
    if plan['mode'] == 'sample':
        plan['contracts'] = {item['id']: contract(plan, item) for item in plan['entries']}


def eligible(plan):
    """Keep IDs tied to the original draw. Never run an empty -run filter."""
    for item in plan['entries']:
        if 'contracts' not in plan:
            yield item
            continue
        rule = plan['contracts'][item['id']]
        if rule['tests']:
            yield dict(item, tests=rule['tests'])


def validate(plan):
    if 'contracts' not in plan:
        return
    rules = plan['contracts']
    if plan['mode'] != 'sample' or set(rules) != {item['id'] for item in plan['entries']}:
        raise ValueError('sample contracts differ from the draw')
    for item in plan['entries']:
        rule = rules[item['id']]
        omitted = {e['parent'] for e in rule['excluded']}
        tests = sorted(set(item['tests']) - omitted)
        if (not omitted <= set(item['tests']) or rule['tests'] != tests
                or rule['expectations'] != expectations(plan, tests)):
            raise ValueError('sample contract changed parent coverage or native expectations')


def verify_exclusions(plan):
    # Recheck every proposed omission at execution against this checkout.
    # The normal compile-based image preflight still checks every survivor.
    for item in plan['entries']:
        rule = plan.get('contracts', {}).get(item['id'])
        if rule and rule['excluded'] and rule != contract(plan, item):
            raise ValueError('sample exclusion lacks matching source evidence')


def capability(log, parent):
    rows = []
    for line in log.read_text().splitlines():
        if '{' not in line:
            continue
        try:
            row = json.loads(line[line.index('{'):])
        except ValueError:
            continue
        if isinstance(row, dict) and row.get('parent') == parent and row.get('capability') == KEY_TYPE:
            rows.append(row)
    if len(rows) != 1 or type(rows[0].get('supported')) is not bool:
        raise ValueError('missing or ambiguous key type evidence')
    if parent == 'TestAuthCiphersWithoutKeyTypeOption' and rows[0]['supported']:
        raise ValueError('negative control gained key type support')
    return 'supported' if rows[0]['supported'] else 'unsupported_capability'


def schedule_verdict(rule, cases, native_build, client_version):
    if not native_build or client_version != native_build:
        return 'build_mismatch'
    if 'build' not in rule:
        return 'observed'
    if not re.fullmatch(r'ceph version [^ ]+ \(' + rule['build'] + r'\).*', native_build):
        return 'build_mismatch'
    for name, case in cases.items():
        expected = (rule['empty_invalid_exit'] if 'empty-invalid-' in name else
                    22 if 'present-invalid-' in name else 0)
        if case['exit_code'] != expected:
            return 'unexpected_behavior'
    return 'known_defect' if rule['empty_invalid_exit'] == 0 else 'matched_refusal'
