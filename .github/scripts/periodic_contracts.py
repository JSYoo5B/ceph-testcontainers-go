"""Parent-level applicability and native observations for Periodic runs."""
from functools import cache
import json
import re

import in_test_images as images
from run_image_matrix import QUINCY

SCHEDULE = 'TestDiscoveryTrashScheduleBoundary'
NEGATIVE_CONTROLS = {'TestAuthCiphersWithoutKeyTypeOption', 'TestMessengerClientProfileWithoutKeyTypes'}
# Only profiles requesting AES256K probe the option. The managers case of
# ModeRejection asks for AES directly and makes no capability observation.
KEY_TYPE_PARENTS = NEGATIVE_CONTROLS | {
    'TestAuthCiphersAndTicketLifetimes', 'TestRADOSMutationContracts',
    'TestMessengerClientProfileSecure', 'TestMessengerClientProfileIdleTickets',
    'TestMessengerClientProfileDelayedManagers', 'TestMessengerClientProfileUnreachableMonitor',
}
KEY_TYPE = 'ceph-authtool --key-type'
# Parents whose premise is the essential role image itself, which drops the
# optional MGR modules. An aggregate serves the essential role with every
# module, so the premise cannot hold there and a run would check nothing.
ESSENTIAL_ROLE_PARENTS = {'TestDashboardEssentialMGRRefused'}
# Batches whose premise an old patch's images cannot meet. The published clock
# helper's interposer needs glibc 2.34; these patches ship CentOS Stream 8
# with glibc 2.28, so an armed MON refuses to start on them. The old mirror
# daemon has no cephfs_mirror_peers counters, which every test of the backup and
# mirror path fault batches reads.
EARLY_REEF = ('18.2.0', '18.2.1', '18.2.2')
LEGACY_CEPHFS = QUINCY + EARLY_REEF
# The last Quincy image moved to glibc 2.34 independently of CephFS.
LEGACY_GLIBC = QUINCY[:-1] + EARLY_REEF
RELEASE_LIMITED_BATCHES = {
    'clock_offset': (LEGACY_GLIBC, 'an image with glibc 2.34'),
    **{batch: (LEGACY_CEPHFS, 'a cephfs-mirror with per-peer counters')
       for batch in ('multicluster_topology_cephfs_backup', 'cephfs_mirror_path_fault')},
}
# Parents that need two filesystems in one cluster. The MON of these patches
# has no refuse_standby_for_another_fs flag, so the fixture refuses the second.
RELEASE_LIMITED_PARENTS = {
    parent: (LEGACY_CEPHFS, 'a MON that isolates standbys between filesystems')
    for parent in ('TestCephFSMultiActiveStandbyFailoverAndFilesystems', 'TestCephFSRemovalKeepsSurvivorAffinity',
                   'TestCephFSRemovalWithDeadSurvivor')
}
# The MDS of the same patches has no mds_client_metrics counters.
RELEASE_LIMITED_PARENTS['TestCephFSClientMetrics'] = (
    LEGACY_CEPHFS, 'an MDS with per-client metric counters')
# RGW before 18.2.8 verifies a web identity token only with the first key the
# provider publishes and accepts any certificate, whatever thumbprint is
# registered. The test's provider publishes two keys and rotates them.
RELEASE_LIMITED_PARENTS['TestRGWWebIdentity'] = (
    QUINCY + ('18.2.0', '18.2.1', '18.2.2', '18.2.4', '18.2.5', '18.2.6', '18.2.7'),
    'an RGW that finds the signing key by its registered thumbprint')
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
    if selection['layout'] == 'aggregate':
        conflicting = {row['parent'] for row in result}
        for parent in sorted(ESSENTIAL_ROLE_PARENTS.intersection(item['tests']) - conflicting):
            result.append({'parent': parent, 'reason': 'role_image_required', 'selected': selected,
                           'required': 'the essential role image'})
    conflicting = {row['parent'] for row in result}
    for row in release_exclusions(plan['release'], profile['batch'], set(item['tests']) - conflicting):
        result.append({**row, 'selected': selected})
    return result


def has_release_limits(release):
    return any(release in versions for versions, _ in
               (*RELEASE_LIMITED_BATCHES.values(), *RELEASE_LIMITED_PARENTS.values()))


def release_exclusions(release, batch, parents):
    """Source-owned release limits shared by sample and full, after network selection."""
    limited = RELEASE_LIMITED_BATCHES.get(batch, ((), ''))
    result = []
    for parent in sorted(parents):
        releases, required = RELEASE_LIMITED_PARENTS.get(parent, limited)
        if release in releases:
            result.append({'parent': parent, 'reason': 'release_unsupported', 'required': required})
    return result


def expectations(plan, tests, network=''):
    cases = {name: [''] for name in KEY_TYPE_PARENTS}
    cases.update(TestMessengerClientProfileAddressFamilies=['ipv6', 'ipv4-mapped'],
                 TestMessengerClientProfileModeRejection=['monitors'],
                 TestMessengerClientProfileCRC=[network] if network else ['host', 'bridge'])
    rules = {name: {'capability': KEY_TYPE, 'subtests': cases[name]}
             for name in sorted(set(tests).intersection(cases))}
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
    return {'excluded': excluded, 'tests': tests, 'expectations': expectations(plan, tests, item['network'])}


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
                or rule['expectations'] != expectations(plan, tests, item['network'])):
            raise ValueError('sample contract changed parent coverage or native expectations')


def verify_exclusions(plan):
    # Recheck every proposed omission at execution against this checkout.
    # The normal compile-based image preflight still checks every survivor.
    for item in plan['entries']:
        rule = plan.get('contracts', {}).get(item['id'])
        if rule and rule['excluded'] and rule != contract(plan, item):
            raise ValueError('sample exclusion lacks matching source evidence')


def capability(log, parent, rule):
    rows = {}
    for line in log.read_text().splitlines():
        if '{' not in line:
            continue
        try:
            row = json.loads(line[line.index('{'):])
        except ValueError:
            continue
        if not isinstance(row, dict) or row.get('parent') != parent or row.get('capability') != rule['capability']:
            continue
        case = row.get('subtest', '')
        if (case not in rule['subtests'] or case in rows or type(row.get('supported')) is not bool):
            raise ValueError('invalid or duplicate key type evidence for ' + parent)
        rows[case] = row['supported']
    if set(rows) != set(rule['subtests']) or len(set(rows.values())) != 1:
        raise ValueError('missing or inconsistent key type evidence for ' + parent)
    supported = all(rows.values())
    if parent in NEGATIVE_CONTROLS and supported:
        raise ValueError('negative control gained key type support')
    return 'supported' if supported else 'unsupported_capability'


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
