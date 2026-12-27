#!/usr/bin/env python3
"""Freeze a random periodic sample for flaky and patch-difference discovery, not certification."""
import argparse
import datetime as dt
import hashlib
import json
import math
import os
from pathlib import Path
import random
import re
from collections import Counter
from functools import cache

import periodic_contracts as contracts
import run_image_matrix as images
import tag_scenarios as tags

ROOT = Path(__file__).resolve().parents[2]
SCHEMA = 'ceph-periodic-sample/v2'
BUNDLE_SCHEMA = SCHEMA + '/bundle'
CHUNKED_SCHEMA = SCHEMA + '/chunks'
COUNTER_SCHEMA = 'ceph-periodic-counters/v1'
# One firing a day (see "Cadence and volume" in docs/contributing/ci.md).
SCHEDULE_CRON = '41 4 * * *'
FIRINGS_PER_DAY = 1
# A sample firing draws CHUNKS bundles. Each runs in its own job, one job at
# a time, under its own BUDGET_SECONDS deadline: a firing holds one runner
# however many chunks it has, and no job comes near the six-hour limit of a
# hosted job.
CHUNKS = 6
BUDGET_SECONDS = 110 * 60
RUNNER_MINUTES = {'yield': 5, 'plan': 15, 'sample_including_upload': 120 * CHUNKS, 'history': 15}
NATIVE_SECONDS = 20 * 60
# Leave room for the executor's full native window, setup and cleanup
# reserves even when the next entry has a short observed mean.
# The widest cell check takes 31m30s. Allow another 8m30s for variation.
HEADROOM_SECONDS = 40 * 60
CELL_OVERHEAD_SECONDS = 120  # modules and images
ENTRY_OVERHEAD_SECONDS = 40  # compilation, test images and cleanup
# Measured mean native seconds of a started periodic entry, for a draw
# without any observed cost (no counters, or counters that cannot be read).
FALLBACK_NATIVE_SECONDS = 185
# Share of the observed means that the charge of a candidate without its own
# timing observation is at least: 9 of 10, the upper decile.
UNOBSERVED_QUANTILE = (9, 10)
# Cells (release and image source) a draw takes: one supported-release
# cell, the others from every cell, supported or historical.
CELLS = 3
MAX_CELLS = CELLS
# Random to balancing share of a draw: 3 of every 5 draws pick a uniform key.
RANDOM_SHARE = (3, 5)
# Optional batches that a sample draws like the release matrix's profiles.
# Each runs on one cell of a draw: it does not depend on the release or
# image source, like a profile that needs no Ceph.
ONCE_PER_DRAW = ('process_interruption',)
SHA = re.compile(r'[a-f0-9]{40}\Z')
# Catalogued patches whose official images carry a registered behavioral
# Ceph bug (docs/guides/bug-compatibility.md), with the tags that select its
# compatibility path. Every cell of such a patch compiles its binaries with
# that selection, so its entries run the path that matches the image; the
# cells of every other patch keep the ordinary build.
BUG_COMPATIBILITY = {'17.2.2': ('ceph_bug_55304',),
                     '19.2.6': ('ceph_bug_74579', 'ceph_bug_79803')}
UPSTREAM = 'quay.io/ceph/ceph'
# pruned: the ceph-testcontainers-images role or aggregate tags; upstream:
# the release tag of the official Ceph image, an aggregate.
SOURCES = ('pruned', 'upstream')
COUNTER_STATUSES = ('read', 'absent', 'unavailable', 'invalid')


_DERIVED = {}


def derived(catalog, name, compute):
    """compute(catalog), once per catalogue object: discovery takes seconds
    and a draw and its validation ask for it once per cell."""
    held = _DERIVED.get((id(catalog), name))
    if held is None or held[0] is not catalog:
        held = _DERIVED[(id(catalog), name)] = (catalog, compute(catalog))
    return held[1]

def required_profiles(catalog):
    return derived(catalog, 'required', lambda c: tags.discover(c)['include'])

def optional_profiles(catalog):
    return derived(catalog, 'optional', lambda c: tags.discover_optional(c)['include'])

def catalogue_digest(catalog):
    return derived(catalog, 'digest', digest)

def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'))

def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()

def write(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + '.tmp')
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + '\n')
    temporary.replace(path)

def source_reference(release, source):
    return (UPSTREAM + ':v' + release if source == 'upstream'
            else images.role_tag('official', release, images.AGGREGATE))

def patch_inventory():
    """Every catalogued patch with its two aggregate sources, each named by
    the release tag of that source or marked unavailable."""
    data = json.loads((ROOT / '.github/ceph-discovery-images.json').read_text())
    if data.get('schema') != 2 or data.get('scope') != 'patch_discovery_not_support':
        raise ValueError('invalid discovery image inventory')
    lines = {line.representative.rsplit('.', 1)[0]: line.codename for line in images.LINES}
    for release, row in data['releases'].items():
        if not re.fullmatch(r'\d+\.\d+\.\d+', release):
            raise ValueError('invalid discovery release')
        if not row.get('codename') or lines.get(release.rsplit('.', 1)[0]) != row['codename']:
            raise ValueError('release outside discovery policy')
        if not isinstance(row.get('cpu_baseline'), dict) or set(row.get('sources') or ()) != set(SOURCES):
            raise ValueError('a discovery row needs a CPU baseline and both image sources')
        for source, chosen in row['sources'].items():
            if chosen.get('eligibility') == 'available':
                if chosen.get('reference') != source_reference(release, source):
                    raise ValueError('a discovery image is not the release tag of its patch and source')
            elif chosen.get('eligibility') != 'artifact_unavailable' or 'reference' in chosen:
                raise ValueError('unknown image eligibility')
    return data['releases']

def bug_compatibility(release):
    """The bug compatibility selection of a patch's cells, validated
    against the registry; empty for a patch without one."""
    selected = list(BUG_COMPATIBILITY.get(release, ()))
    tags.bug_selection(tags.load_bug_registry(), ','.join(selected))
    return selected

def aggregate_plan(release, source):
    """Whether a plan runs one aggregate for every role: the upstream source
    and a release without published role images."""
    return source == 'upstream' or release not in images.qualifying_versions()

def optional_roles(item):
    return sorted(set(images.parse_roles(item['profile']['image_roles'] or 'essential')) & set(images.OPTIONAL_ROLE_ENV))

def image_selection(release, source, aggregate, entries=()):
    """The images of a plan, by tag. An aggregate (a historical patch, or the
    upstream image of any release) serves only the five dependency roles:
    whether one ships the modules of an optional role is not established, so
    a plan whose entries declare one is not eligible on it rather than run on
    a guessed image. Published role images supply the roles that the plan's
    entries declare, and no other: a role that no selected entry uses is
    neither pulled nor able to fail the sample. Essential is always one of
    them, because image preparation reads the native build from it."""
    if source not in SOURCES:
        raise ValueError('unknown image source')
    inventory = patch_inventory()
    declared = {role for item in entries if item['profile']['image_roles']
                for role in images.parse_roles(item['profile']['image_roles'])}
    if aggregate:
        if release not in inventory:
            raise ValueError('release has no catalogued aggregate')
        row, chosen = inventory[release], inventory[release]['sources'][source]
        result = {'source': source, 'layout': 'aggregate', 'eligibility': chosen['eligibility'],
                  'cpu_baseline': row['cpu_baseline']}
        if 'reference' in chosen:
            result['reference'] = chosen['reference']
        optional = sorted(declared & set(images.OPTIONAL_ROLE_ENV))
        if optional and result['eligibility'] == 'available':
            result.update(eligibility='artifact_unavailable', unavailable_roles=optional)
        return result
    if source != 'pruned':
        raise ValueError('only the pruned source publishes role images')
    roles = tuple(role for role in images.DECLARABLE_ROLE_ENV if role in declared | {'essential'})
    return {'source': 'pruned', 'eligibility': 'available', 'layout': 'roles',
            'references': images.image_references('official', 'roles', release, roles),
            'cpu_baseline': inventory.get(release, {}).get('cpu_baseline', {})}

def entry(profile, tests, network, core=False):
    tests = sorted(tests)
    identity = {'profile': profile['id'], 'tags': profile['tags'], 'tests': tests, 'network': network}
    return {'id': profile['id'] + '-' + digest(identity)[:10], 'profile': profile,
            'tests': tests, 'network': network, 'core': core,
            'native_seconds': min(600 if core else NATIVE_SECONDS, tags.duration_seconds(profile['timeout']))}

def selection_key(item):
    """What one execution counter counts: native starts of this draw
    candidate, a profile in one network mode, on any cell."""
    return item['profile']['id'] + '@' + (item['network'] or 'default')

def once_per_draw(item):
    return item['profile']['batch'] in ONCE_PER_DRAW or not item['profile']['requires_ceph']

def valid_seconds(value):
    return type(value) in (int, float) and value >= 0 and math.isfinite(value)

def directed_key(cell, entry_id):
    return '/'.join((*cell, entry_id))

def recent_means(samples):
    return {k: round(sum(v[-1] for v in values) / len(values), 3) for k, values in samples.items()}

def counter_projection(receipts):
    """Fold stored per-cell receipts into one counter row per selection key.
    Only an entry whose native start checkpoint was reached counts, whether
    it then passed, failed or timed out. A receipt counts once however often
    it is collected, because the fold reads each stored receipt file once.
    Receipts that cannot be read as whole-profile draws are skipped: the
    counters order the draw and never admit or validate a test.

    attempts stays the honest number of native starts. baseline is the
    minimum counter a new candidate was given when it was drawn, taken from
    the plan of its earliest started execution, so a candidate keeps that
    starting point once its receipts exist instead of falling back to zero.
    The counter a draw uses is baseline + attempts."""
    rows = {}
    first = {}
    recent, patch_times = {}, {}
    for receipt in receipts:
        # A rotate cell of the previous sample schema ran whole profiles like a
        # sample; discovery and targeted cells ran chosen parents.
        if not isinstance(receipt, dict) or receipt.get('mode') not in ('sample', 'rotate'):
            continue
        plan = receipt.get('plan') if isinstance(receipt.get('plan'), dict) else {}
        directed = set(plan.get('directed') or ())
        planned = {e.get('id'): e for e in plan.get('entries') or ()
                   if isinstance(e, dict)}
        for record in receipt.get('entries') or ():
            if not isinstance(record, dict) or record.get('native_started') is not True:
                continue
            try:
                key = selection_key(planned[record.get('id')])
            except (KeyError, TypeError, IndexError):
                continue
            # A partial start cannot stand in for a whole profile or supply
            # its duration estimate. The receipt retains the exact subset.
            rules = plan.get('contracts', {})
            rule = rules.get(record['id']) if isinstance(rules, dict) else None
            if 'contracts' in plan and (not isinstance(rule, dict) or rule.get('excluded') != []):
                continue
            order = execution_order(receipt.get('execution'))
            native = ((record.get('phases') or {}).get('native') or {}).get('elapsed_seconds')
            extra = record['id'] in directed
            if valid_seconds(native):
                if extra:
                    cell = (receipt.get('release', ''), (receipt.get('images') or {}).get('source', ''))
                    samples = patch_times.setdefault(directed_key(cell, record['id']), [])
                else:
                    samples = recent.setdefault(key, [])
                samples.append((order, receipt.get('chunk', 0), receipt.get('cell', ''), native))
                samples.sort(reverse=True)
                del samples[5:]
            if extra:
                continue
            row = rows.setdefault(key, {'attempts': 0, 'baseline': 0, 'timed_attempts': 0, 'native_seconds': 0})
            row['attempts'] += 1
            initialized = plan.get('initialized') if isinstance(plan.get('initialized'), dict) else {}
            baseline = initialized.get(key, 0)
            if type(baseline) is not int or baseline < 0:
                baseline = 0
            if key not in first or order < first[key]:
                first[key] = order
                row['baseline'] = baseline
            if valid_seconds(native):
                row['timed_attempts'] += 1
                row['native_seconds'] = round(row['native_seconds'] + native, 3)
    return {'schema': COUNTER_SCHEMA, 'counters': dict(sorted(rows.items())),
            'recent_seconds': recent_means(recent), 'directed_seconds': recent_means(patch_times),
            'meaning': 'native starts of a periodic draw candidate on any release and image source'}

def execution_order(execution):
    """Run and attempt of an execution id, for choosing the earliest; an
    unreadable id sorts last."""
    try:
        run, attempt = str(execution).split('-')
        return (int(run), int(attempt))
    except ValueError:
        return (float('inf'), float('inf'))

def counter_value(row):
    return row['baseline'] + row['attempts']

def validate_counters(projection):
    if not isinstance(projection, dict) or projection.get('schema') != COUNTER_SCHEMA \
            or not isinstance(projection.get('counters'), dict):
        raise ValueError('invalid counter projection')
    for key, row in projection['counters'].items():
        values = [row.get(name) for name in ('attempts', 'timed_attempts', 'baseline')] if isinstance(row, dict) else [None, None]
        if (not isinstance(key, str) or any(type(v) is not int or v < 0 for v in values)
                or values[1] > values[0] or not valid_seconds(row.get('native_seconds'))):
            raise ValueError('invalid counter row')
    return projection

def read_counters(path, status):
    """The counter projection and how it was obtained. absent is the normal
    first draw; unavailable and invalid fall back to equal counters, and the
    draw then records that its balancing share was not applied."""
    if status not in COUNTER_STATUSES:
        raise ValueError('unknown counter status')
    if status != 'read':
        return status, {}
    try:
        return 'read', validate_counters(json.loads(Path(path).read_text()))
    except (OSError, ValueError):
        return 'invalid', {}

def split(size):
    """Random and balancing chunks of a firing of size: 3/5 random, rounded
    half up, so 1 -> 1+0, 2 -> 1+1, 3 -> 2+1, 4 -> 2+2, 5 -> 3+2."""
    random_count = (2 * RANDOM_SHARE[0] * size + RANDOM_SHARE[1]) // (2 * RANDOM_SHARE[1])
    return random_count, size - random_count

def expected_seconds(candidates, rows):
    """Expected native seconds of each candidate: its observed mean, else the
    UNOBSERVED_QUANTILE of the observed means of the other candidates, else
    FALLBACK_NATIVE_SECONDS; never more than its native bound.

    An unobserved candidate's cost is unknown, not typical. Charging it the
    median let first fit decreasing pack every unobserved candidate, all at
    one equal cost, into groups of their own, so their errors added up on
    each of the three cells. The upper quantile of the observed means bounds
    the charge so that most measured candidates cost no more."""
    observed = {key: rows[key]['native_seconds'] / rows[key]['timed_attempts']
                for key in candidates if key in rows and rows[key]['timed_attempts']}
    means = sorted(observed.values())
    numerator, denominator = UNOBSERVED_QUANTILE
    # Nearest rank: the smallest observed mean that at least this share of
    # the observed means does not exceed.
    fallback = (means[-(-len(means) * numerator // denominator) - 1] if means
                else FALLBACK_NATIVE_SECONDS)
    return {key: round(min(item['native_seconds'], observed.get(key, fallback)), 3)
            for key, item in candidates.items()}

def group_order(rng, by_key, counters, component, eligible=None):
    """Pick a profile/network first. Check its whole group at most once."""
    keys = sorted(counters)
    rng.shuffle(keys)
    if component == 'balancing':
        keys.sort(key=counters.get)
    seen = set()
    for key in keys:
        index = by_key[key]
        if index not in seen and (eligible is None or eligible(key, index)):
            seen.add(index)
            yield key, index

def group_schedule(rng):
    random_count, balancing_count = split(CHUNKS)
    schedule = ['random'] * random_count + ['balancing'] * balancing_count
    rng.shuffle(schedule)
    return schedule

def initialize(keys, rows):
    """Counters of the active candidates: a candidate without a row starts at
    the minimum of those that have one (zero when none has), taken once
    before any candidate is initialized."""
    known = {key: counter_value(rows[key]) for key in keys if key in rows}
    baseline = min(known.values()) if known else 0
    return {key: known.get(key, baseline) for key in keys}, baseline, sorted(set(keys) - set(known))

def validate_receipt(receipt):
    if (receipt.get('schema') != SCHEMA or not SHA.fullmatch(receipt.get('source_sha', ''))
            or receipt.get('receipt_sha256') != digest({k: v for k, v in receipt.items() if k != 'receipt_sha256'})
            or not isinstance(receipt.get('entries'), list)
            or receipt.get('mode') not in ('sample', 'targeted')
            or not re.fullmatch(r'\d+-\d+', receipt.get('execution', ''))
            or not re.fullmatch(r'\d+\.\d+\.\d+', receipt.get('release', ''))
            or (receipt.get('images') or {}).get('source') not in SOURCES):
        raise ValueError('invalid periodic sample receipt')
    dt.datetime.fromisoformat(receipt['selected_at'])
    if not isinstance(receipt.get('advances'), bool) or not isinstance(receipt.get('complete'), bool):
        raise ValueError('receipt lacks attempt/completion state')
    validate_chunk_number(receipt)
    return receipt

def validate_chunk_number(receipt):
    """A chunk names a receipt's history file, so it is a small index."""
    if 'chunk' in receipt and (type(receipt['chunk']) is not int or not 0 <= receipt['chunk'] < CHUNKS):
        raise ValueError('invalid periodic chunk')

def cell_name(plan):
    """The file and directory name of one cell: release and image source, so
    both sources of one release never collide in a bundle or in history."""
    return plan['release'] + '-' + plan['images']['source']

def validate_plan(plan, catalog):
    if (plan.get('schema') != SCHEMA or not SHA.fullmatch(plan.get('source_sha', ''))
            or plan.get('plan_sha256') != digest({k: v for k, v in plan.items() if k != 'plan_sha256'})
            or plan.get('catalogue_sha256') != catalogue_digest(catalog)
            or plan.get('maximum_runner_minutes') != sum(RUNNER_MINUTES.values())
            or plan.get('budget_seconds') != BUDGET_SECONDS or not plan.get('entries')):
        raise ValueError('invalid, stale or unbounded periodic plan')
    source = (plan.get('images') or {}).get('source')
    if source not in SOURCES or plan.get('source') != source:
        raise ValueError('planned image source is missing or differs from its images')
    aggregate = aggregate_plan(plan['release'], source)
    expected_images = image_selection(plan['release'], source, aggregate, plan['entries'])
    if plan['images'] != expected_images:
        raise ValueError('planned images differ from the source-declared references')
    if plan.get('bug_compatibility') != bug_compatibility(plan['release']):
        raise ValueError('planned bug compatibility selection differs from the patch catalogue')
    contracts.validate(plan)
    profiles = {p['id']: p for p in required_profiles(catalog) + optional_profiles(catalog)}
    if len({e['id'] for e in plan['entries']}) != len(plan['entries']):
        raise ValueError('duplicate planned entry')
    if not set(plan.get('directed', [])) <= {e['id'] for e in plan['entries']}:
        raise ValueError('a directed entry is not planned')
    if 'initialized' in plan:
        drawn = {selection_key(e) for e in plan['entries'] if e['id'] not in set(plan.get('directed', []))}
        values = plan['initialized'].values() if isinstance(plan['initialized'], dict) else [None]
        if plan['mode'] != 'sample' or not set(plan['initialized']) <= drawn \
                or any(type(v) is not int or v < 0 for v in values):
            raise ValueError('an initialized counter is not a drawn candidate of this sample')
    for item in plan.get('ineligible', []):
        if not aggregate or plan['mode'] == 'targeted' or item.get('roles') != optional_roles(item.get('entry') or {'profile': {'image_roles': ''}}) \
                or not item['roles'] or item.get('reason') != 'optional_role_unavailable':
            raise ValueError('an entry was left out of an aggregate plan without an optional role')
    for item in plan['entries']:
        profile = profiles.get(item['profile']['id'])
        if profile != item['profile'] or not item['tests']:
            raise ValueError('planned profile differs from source inventory')
        full = tags.selected_tests(catalog, profile['package'], profile['tags'])
        if (not set(item['tests']) <= set(full) or len(set(item['tests'])) != len(item['tests'])
                or (profile['checker'] != 'none' and set(item['tests']) != set(full))
                or item != entry(profile, item['tests'], item['network'], item['core'])):
            raise ValueError('planned selection violates the source contract')
        if item['network'] and item['network'] not in profile.get('networks', []):
            raise ValueError('planned network is not declared')
        modes = set(profile.get('network_tests', []))
        if (set(item['tests']) & modes and not item['network']
                or item['network'] and item['network'] != (profile.get('networks') or [''])[0]
                and not set(item['tests']) <= modes):
            raise ValueError('planned selection changes the declared network scope')

def selected_entry(catalog, profile, chosen=None, network='', core=False):
    full = tags.selected_tests(catalog, profile['package'], profile['tags'])
    chosen = full if chosen is None else sorted(chosen)
    modes = profile.get('networks') or ['']
    if network and network not in modes:
        raise ValueError('network is not declared by this profile')
    if network and network != modes[0]:
        chosen = sorted(set(chosen) & set(profile.get('network_tests', [])))
    if not chosen:
        raise ValueError('empty sampled parent selection')
    if not network and set(chosen) & set(profile.get('network_tests', [])):
        network = modes[0]
    return entry(profile, chosen, network, core)

def candidates(catalog):
    """The draw candidates by selection key: every required profile of the
    release matrix in each network mode it declares, plus ONCE_PER_DRAW. The
    source catalogue alone decides what exists: counters cannot add or
    revive a candidate."""
    def compute(catalog):
        profiles = [p for p in required_profiles(catalog) if p['category'] in tags.RUNTIME_CATEGORIES]
        profiles += [p for p in optional_profiles(catalog) if p['batch'] in ONCE_PER_DRAW]
        items = [selected_entry(catalog, p, network=network) for p in profiles for network in p.get('networks') or ['']]
        return {selection_key(item): item for item in items}
    return dict(derived(catalog, 'candidates', compute))

def cell_pools():
    """The (release, image source) cells: supported releases from their role
    images or the upstream image, and every other catalogued patch from
    either aggregate it has, or its unavailable row when it has none, which
    then stays a visible outcome."""
    inventory = patch_inventory()
    current = images.qualifying_versions()
    supported = [(release, 'pruned') for release in current]
    supported += [(release, 'upstream') for release in current if release in inventory
                  and inventory[release]['sources']['upstream']['eligibility'] == 'available']
    historical = []
    for release, row in inventory.items():
        if release in current:
            continue
        available = [s for s in SOURCES if row['sources'][s]['eligibility'] == 'available']
        historical += [(release, source) for source in available or ['pruned']]
    return sorted(supported), sorted(historical)

def comment_patches(catalog, profiles):
    """The catalogued patches that are no supported release, for a pull request
    comment command (tag_scenarios.py vocabulary), oldest first. Each has the
    image source that a targeted run uses, empty when it has none, and refused:
    the given profiles that cannot run there completely, each with the reason.
    A test that needs an image of another release is not known without
    compiling, so it fails the run instead."""
    tests = {p['id']: tags.selected_tests(catalog, p['package'], p['tags']) for p in profiles}
    fixed = {}
    for p in profiles:
        optional = optional_roles({'profile': p})
        parents = sorted(contracts.ESSENTIAL_ROLE_PARENTS.intersection(tests[p['id']]))
        if p.get('kernel_clients') or p['batch'] == 'block_io':
            fixed[p['id']] = 'needs the kernel preparation of a supported release run'
        elif optional:
            fixed[p['id']] = 'no aggregate image supplies the ' + ', '.join(optional) + ' role'
        elif parents:
            fixed[p['id']] = ', '.join(parents) + ' needs the essential role image'
    patches = []
    for release, row in sorted(patch_inventory().items(), key=lambda item: tuple(map(int, item[0].split('.')))):
        if release in images.qualifying_versions():
            continue
        source = next((s for s in SOURCES if row['sources'][s]['eligibility'] == 'available'), '')
        refused = dict(fixed)
        for p in profiles:
            limits = contracts.release_exclusions(release, p['batch'], tests[p['id']])
            if limits:
                refused.setdefault(p['id'], ', '.join(limit['parent'] for limit in limits) + ' needs ' + limits[0]['required'])
        patches.append({'release': release, 'codename': row['codename'], 'source': source, 'refused': refused})
    return patches

def draw_cells(rng):
    supported, historical = cell_pools()
    first = rng.choice(supported)
    rest = [cell for cell in supported + historical if cell != first]
    return [first] + rng.sample(rest, min(len(rest), CELLS - 1))


def patch_entries(catalog, version):
    # Both image sources and multiple chunks can need the same lookup.
    return derived(catalog, ('patch', version), lambda c: directed_entries(c, version))

def directed_entries(catalog, version):
    required = required_profiles(catalog)
    if version in ('19.2.5', '19.2.6', '19.2.7', '19.2.8'):
        name = 'TestMultiClusterRGWMultisite'
        profile = next(p for p in required if name in tags.selected_tests(catalog, p['package'], p['tags']))
        return [selected_entry(catalog, profile, [name])]
    return []

def expand_sample(cells, patches, entries):
    """Use exactly the same cell expansion for admission and the frozen plan."""
    for index, cell in enumerate(cells):
        chosen = [e for e in entries if not index or not once_per_draw(e)]
        if not chosen:
            continue
        ids = {e['id'] for e in chosen}
        directed = [e for e in patches[cell] if e['id'] not in ids]
        chosen += directed
        ineligible = []
        if aggregate_plan(*cell) and not all(optional_roles(e) for e in chosen):
            ineligible = [{'id': e['id'], 'entry': e, 'roles': optional_roles(e),
                           'reason': 'optional_role_unavailable'} for e in chosen if optional_roles(e)]
            chosen = [e for e in chosen if not optional_roles(e)]
        yield cell, chosen, [e['id'] for e in directed], ineligible

def estimated_seconds(expanded, costs, patch_costs):
    total = 0
    for cell, entries, _, _ in expanded:
        total += CELL_OVERHEAD_SECONDS
        for entry in entries:
            # The directed marker controls counter credit. An exact timing
            # still applies when the ordinary draw supplies the same entry.
            key = directed_key(cell, entry['id'])
            seconds = patch_costs[key] if key in patch_costs else costs[selection_key(entry)]
            total += ENTRY_OVERHEAD_SECONDS + seconds
    return round(total, 3)

def pack_groups(items, costs, reserve):
    """First fit decreasing. A long profile can occupy its own group and
    run on cells whose actual patch surcharge leaves enough room."""
    capacity = BUDGET_SECONDS - HEADROOM_SECONDS - CELLS * CELL_OVERHEAD_SECONDS - reserve
    charges = {k: (costs[k] + ENTRY_OVERHEAD_SECONDS) * (1 if once_per_draw(e) else CELLS)
               for k, e in items.items()}
    groups, remaining = [], []
    for key in sorted(items, key=lambda k: (-charges[k], k)):
        for index, space in enumerate(remaining):
            if charges[key] <= space:
                groups[index].append(key)
                remaining[index] -= charges[key]
                break
        else:
            groups.append([key])
            remaining.append(capacity - charges[key])
    return groups

def group_inputs(catalog, projection):
    items = candidates(catalog)
    rows = projection.get('counters', {})
    recent = projection.get('recent_seconds')
    if isinstance(recent, dict):
        rows = {k: {'timed_attempts': 1, 'native_seconds': v} for k, v in recent.items()
                if valid_seconds(v)}
    costs = expected_seconds(items, rows)
    # Any of the three cells can carry one directed entry.
    observed = projection.get('directed_seconds')
    patch_costs = {}
    for version in patch_inventory():
        for entry in patch_entries(catalog, version):
            fallback = costs.get(selection_key(entry), entry['native_seconds'])
            for source in SOURCES:
                key = directed_key((version, source), entry['id'])
                value = observed.get(key) if isinstance(observed, dict) else None
                patch_costs[key] = min(value, entry['native_seconds']) if valid_seconds(value) else fallback
    largest = max(patch_costs.values(), default=0) + ENTRY_OVERHEAD_SECONDS
    reserve = round(CELLS * largest, 3)
    signature = digest([catalogue_digest(catalog), costs, patch_costs, reserve, CELLS, BUDGET_SECONDS,
                        HEADROOM_SECONDS, CELL_OVERHEAD_SECONDS, ENTRY_OVERHEAD_SECONDS])
    return items, costs, reserve, signature, patch_costs

def group_projection(items, costs, reserve, signature, patch_costs):
    groups = pack_groups(items, costs, reserve)
    by_key = {key: i for i, group in enumerate(groups) for key in group}
    return {'inputs_sha256': signature, 'groups': groups, 'by_key': by_key,
            'expected_seconds': costs, 'directed_seconds': patch_costs, 'patch_reserve_seconds': reserve}

def saved_groups(path, items, signature):
    """Accept a complete partition with an exact reverse index."""
    try:
        saved = json.loads(Path(path).with_name('groups.json').read_text())
        if saved['inputs_sha256'] != signature:
            return None
        groups, by_key = saved['groups'], saved['by_key']
        if (isinstance(groups, list) and isinstance(by_key, dict) and by_key.keys() == items.keys()
                and all(isinstance(group, list) and group for group in groups)
                and sum(map(len, groups)) == len(items)
                and all(type(by_key[key]) is int and by_key[key] == i
                        for i, group in enumerate(groups) for key in group)
                and all(len(set(group)) == len(group) for group in groups)):
            return saved
    except (OSError, ValueError, TypeError, KeyError):
        pass
    return None

def sample_pool(catalog, path, status):
    status, projection = read_counters(path, status)
    items, costs, reserve, signature, patch_costs = group_inputs(catalog, projection)
    saved = saved_groups(path, items, signature) if status == 'read' and path else None
    index = saved or group_projection(items, costs, reserve, signature, patch_costs)
    return status, projection.get('counters', {}), items, costs, patch_costs, index, bool(saved)

def default_seed(source_sha):
    return source_sha + ':' + os.environ.get('GITHUB_RUN_ID', 'local') + ':' + os.environ.get('GITHUB_RUN_ATTEMPT', '1')

def sample_plan(catalog, source_sha, mode, now, release='', profiles='', tests='', network='', seed='',
                counters_path=None, counters_status='absent', source='pruned', rng=None, planned=None, pool=None, component=None):
    """One bundle: the cells of one job. rng and planned carry a firing's
    random state and the starts its earlier chunks planned, so the balancing
    share of a later chunk sees them."""
    if not SHA.fullmatch(source_sha):
        raise ValueError('source must be an exact commit SHA')
    if mode not in ('sample', 'targeted'):
        raise ValueError('unknown sample mode')
    seed = seed or default_seed(source_sha)
    rng = random.Random(seed) if rng is None else rng
    planned = Counter() if planned is None else planned
    required = required_profiles(catalog)
    optional = optional_profiles(catalog)
    selection = None
    if mode == 'targeted':
        if release not in patch_inventory() or not profiles:
            raise ValueError('targeted requires a catalogued patch and profile IDs')
        if source not in SOURCES:
            raise ValueError('unknown image source')
        identifiers = profiles.split(',')
        available = {p['id']:p for p in required + optional}
        if len(set(identifiers)) != len(identifiers) or set(identifiers) - set(available):
            raise ValueError('unknown or duplicate profile IDs')
        entries = []
        for identifier in identifiers:
            profile = available[identifier]
            full = tags.selected_tests(catalog, profile['package'], profile['tags'])
            chosen = sorted(set(tests.split(',')) & set(full)) if tests else full
            if network and not set(chosen) <= set(profile.get('network_tests', [])):
                raise ValueError('explicit network requires mode-declaring tests')
            entries.append(selected_entry(catalog, profile, chosen, network))
        if tests and set(tests.split(',')) != {t for e in entries for t in e['tests']}:
            raise ValueError('targeted test selection names unknown parents')
        expanded = [((release, source), entries, [], [])]
    else:
        cells = draw_cells(rng)
        status, rows, items, costs, patch_costs, lookup, reuse = pool or sample_pool(catalog, counters_path, counters_status)
        counters, baseline, initialized = initialize(items, rows)
        counters = {key: value + planned[key] for key, value in counters.items()}
        patches = {cell: patch_entries(catalog, cell[0]) for cell in cells}
        component = component or group_schedule(rng)[0]
        if status in ('unavailable', 'invalid'):
            component = 'random'
        @cache
        def trial_for(index):
            entries = [items[k] for k in lookup['groups'][index]]
            rng.shuffle(entries)
            return entries, list(expand_sample(cells, patches, entries))

        def eligible(key, index):
            # An excluded key cannot spend its group's turn. Keep the
            # expansion for a later member in its own counter order.
            _, trial = trial_for(index)
            entry_id = items[key]['id']
            return any(entry_id not in directed and any(e['id'] == entry_id for e in chosen)
                       and image_selection(*cell, aggregate_plan(*cell), chosen)['eligibility'] == 'available'
                       for cell, chosen, directed, _ in trial)

        for anchor, index in group_order(rng, lookup['by_key'], counters, component, eligible):
            group = lookup['groups'][index]
            entries, expanded = trial_for(index)
            estimate = estimated_seconds(expanded, costs, patch_costs)
            if estimate + HEADROOM_SECONDS <= BUDGET_SECONDS:
                break
        else:
            raise ValueError('no periodic group fits the selected cells')
        drawn = [{'key': selection_key(e), 'component': component} for e in entries]
        selection = {'counters': status, 'balancing_applied': status in ('read', 'absent'),
                     'baseline': baseline, 'initialized': initialized, 'snapshot': counters,
                     'expected_seconds': costs, 'size': len(drawn), 'component': component,
                     'anchor': anchor, 'group_index': index, 'group': group, 'group_source': 'history' if reuse else 'rebuilt',
                     'cells': len(cells), 'drawn': drawn,
                     'planned_earlier': dict(sorted((k, v) for k, v in planned.items() if v)),
                     'estimated_seconds': estimate, 'directed_seconds': patch_costs,
                     'headroom_seconds': HEADROOM_SECONDS,
                     'entry_overhead_seconds': ENTRY_OVERHEAD_SECONDS,
                     'cell_overhead_seconds': CELL_OVERHEAD_SECONDS}
    runs = []
    for (version, chosen_source), chosen, directed, ineligible in expanded:
        aggregate = aggregate_plan(version, chosen_source)
        plan = {'schema':SCHEMA,'mode':mode,'source_sha':source_sha,'selected_at':now.isoformat(),
                'cell':version+'/'+chosen_source+'/'+digest([e['id'] for e in chosen])[:12],
                'reason':'explicit_target' if mode == 'targeted' else 'random_sample',
                'release':version,'source':chosen_source,
                'images':image_selection(version,chosen_source,aggregate,chosen),
                'bug_compatibility':bug_compatibility(version),
                'platform':'linux/amd64','entries':chosen,'catalogue_sha256':catalogue_digest(catalog),
                'budget_seconds':BUDGET_SECONDS,'maximum_runner_minutes':sum(RUNNER_MINUTES.values()),
                'scope':'flaky_discovery_sample_not_support'}
        directed = [i for i in directed if i in {e['id'] for e in chosen}]
        if directed:
            plan['directed'] = directed
        if selection is not None:
            # The starting counter of each new candidate of this cell, kept
            # with the receipt so the projection preserves it.
            fresh = {selection_key(e): baseline for e in chosen
                     if e['id'] not in directed and selection_key(e) in set(initialized)}
            if fresh:
                plan['initialized'] = dict(sorted(fresh.items()))
        if ineligible:
            plan['ineligible'] = ineligible
        plan['plan_sha256'] = digest(plan)
        runs.append(plan)
    bundle = {'schema':BUNDLE_SCHEMA,'source_sha':source_sha,'mode':mode,'seed':seed,
              'budget_seconds':BUDGET_SECONDS,'maximum_runner_minutes':sum(RUNNER_MINUTES.values()),
              'selected_at':now.isoformat(),'runs':runs,'scope':'flaky_discovery_sample_not_support'}
    if selection is not None:
        bundle['selection'] = selection
    bundle['plan_sha256'] = digest(bundle)
    return bundle


def chunked_plan(catalog, source_sha, mode, now, release='', profiles='', tests='', network='', seed='',
                 counters_path=None, counters_status='absent', source='pruned'):
    """A firing: CHUNKS bundles drawn in turn from one random state, each
    seeing the starts that the chunks before it planned; a targeted run is
    one chunk."""
    seed = seed or default_seed(source_sha)
    rng, planned, chunks = random.Random(seed), Counter(), []
    pool = sample_pool(catalog, counters_path, counters_status) if mode == 'sample' else None
    schedule = group_schedule(rng) if pool else [None]
    for index, component in enumerate(schedule):
        bundle = sample_plan(catalog, source_sha, mode, now, release, profiles, tests, network, seed,
                             counters_path, counters_status, source, rng, planned, pool, component)
        for cell in bundle['runs']:
            cell.pop('plan_sha256')
            contracts.freeze(cell)
            cell['plan_sha256'] = digest(cell)
        bundle.pop('plan_sha256')
        bundle['chunk'] = index
        bundle['plan_sha256'] = digest(bundle)
        chunks.append(bundle)
        for plan in bundle['runs']:
            planned.update(selection_key(e) for e in contracts.eligible(plan)
                           if e['id'] not in plan.get('directed', [])
                           and not plan.get('contracts', {}).get(e['id'], {}).get('excluded'))
    result = {'schema': CHUNKED_SCHEMA, 'source_sha': source_sha, 'mode': mode, 'seed': seed,
              'selected_at': now.isoformat(), 'maximum_runner_minutes': sum(RUNNER_MINUTES.values()),
              'chunks': chunks, 'scope': 'flaky_discovery_sample_not_support'}
    result['plan_sha256'] = digest(result)
    return result


def validate_chunked(plan, catalog):
    chunks = plan.get('chunks') if isinstance(plan.get('chunks'), list) else []
    if (plan.get('schema') != CHUNKED_SCHEMA or not SHA.fullmatch(plan.get('source_sha', ''))
            or plan.get('plan_sha256') != digest({k: v for k, v in plan.items() if k != 'plan_sha256'})
            or plan.get('maximum_runner_minutes') != sum(RUNNER_MINUTES.values())
            or not 1 <= len(chunks) <= (CHUNKS if plan.get('mode') == 'sample' else 1)):
        raise ValueError('invalid frozen periodic firing')
    for index, bundle in enumerate(chunks):
        if (bundle.get('chunk') != index or bundle.get('source_sha') != plan['source_sha']
                or bundle.get('mode') != plan['mode'] or bundle.get('seed') != plan['seed']):
            raise ValueError('a chunk differs from its firing')
        validate_bundle(bundle, catalog)
        if plan['mode'] == 'sample' and any('contracts' not in cell for cell in bundle['runs']):
            raise ValueError('frozen sample lacks parent contracts')


def validate_bundle(bundle,catalog):
    if (bundle.get('schema') != BUNDLE_SCHEMA or not SHA.fullmatch(bundle.get('source_sha',''))
            or bundle.get('plan_sha256') != digest({k:v for k,v in bundle.items() if k != 'plan_sha256'})
            or bundle.get('budget_seconds') != BUDGET_SECONDS or not 1 <= len(bundle.get('runs',[])) <= MAX_CELLS
            or len({cell_name(p) for p in bundle['runs']}) != len(bundle['runs'])):
        raise ValueError('invalid frozen periodic sample')
    for plan in bundle['runs']:
        if plan['source_sha'] != bundle['source_sha'] or plan['mode'] != bundle['mode']:
            raise ValueError('sample source/mode differs between versions')
        validate_plan(plan,catalog)


def validate_bundle_receipt(receipt):
    if (receipt.get('schema') != BUNDLE_SCHEMA or not SHA.fullmatch(receipt.get('source_sha',''))
            or not re.fullmatch(r'\d+-\d+',receipt.get('execution',''))
            or receipt.get('receipt_sha256') != digest({k:v for k,v in receipt.items() if k != 'receipt_sha256'})
            or not isinstance(receipt.get('complete'),bool) or not isinstance(receipt.get('versions'),list)):
        raise ValueError('invalid periodic bundle receipt')
    validate_chunk_number(receipt)
    return receipt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--mode',choices=('sample','targeted'),default='sample')
    parser.add_argument('--source',required=True)
    parser.add_argument('--release',default='')
    parser.add_argument('--profiles',default='')
    parser.add_argument('--tests',default='')
    parser.add_argument('--network',choices=('','default','host','bridge'),default='')
    parser.add_argument('--seed',default='',help='Recorded reproducible random draw; normally derived from run identity')
    parser.add_argument('--image-source',choices=SOURCES,default='pruned',help='Image source of a targeted run')
    parser.add_argument('--counters',type=Path,help='Counter projection read from the scenario-history branch')
    parser.add_argument('--counters-status',choices=COUNTER_STATUSES,default='absent',
                        help='read when --counters was fetched, absent when the branch has none, unavailable when it could not be read')
    parser.add_argument('--output',required=True,type=Path)
    args = parser.parse_args()
    catalog = tags.load_catalog()
    firing = chunked_plan(catalog,args.source,args.mode,dt.datetime.now(dt.timezone.utc),args.release,
                          args.profiles,args.tests,'' if args.network == 'default' else args.network,args.seed,
                          args.counters,args.counters_status,args.image_source)
    validate_chunked(firing,catalog)
    write(args.output,firing)
    print(canonical({'mode':firing['mode'],'seed':firing['seed'],
                     'chunks':[[cell_name(p) for p in b['runs']] for b in firing['chunks']],
                     'counters':firing['chunks'][0].get('selection',{}).get('counters')}))
    output = os.environ.get('GITHUB_OUTPUT')
    if output:
        with open(output,'a') as out:
            out.write('chunks='+canonical(list(range(len(firing['chunks']))))+'\n')
    summary = os.environ.get('GITHUB_STEP_SUMMARY')
    if summary:
        with open(summary,'a') as out:
            out.write('### Frozen flaky/discovery sample\n\nSource `'+firing['source_sha']+'`; seed `'+firing['seed']
                      +'`; '+str(len(firing['chunks']))+' chunks, one job each, run one at a time. '
                      'This random sample does not certify complete coverage or release support.\n\n')
        for bundle in firing['chunks']:
            write_summary(summary, bundle)


def write_summary(summary, bundle):
    selection = bundle.get('selection')
    with open(summary,'a') as out:
        out.write('#### Chunk '+str(bundle['chunk'])+'\n\n')
        if selection:
            out.write('Counters: `'+selection['counters']+'`; balancing '
                      +('applied' if selection['balancing_applied'] else '**not applied**')
                      +'; '+selection['component']+' group ('+selection['group_source']+'), '
                      +str(selection['size'])+' entries on '+str(selection['cells'])+' cells.\n\n')
        components = {d['key']: d['component'] for d in (selection or {}).get('drawn', [])}
        out.write('| Release | Source | Bug compatibility | Profile | Tests | Network | Share |\n'
                  '| --- | --- | --- | --- | --- | --- | --- |\n')
        for plan in bundle['runs']:
            bugs = ', '.join(plan['bug_compatibility']) or 'none'
            for rule in plan.get('contracts', {}).values():
                for row in rule['excluded']:
                    out.write(f"| {plan['release']} | {plan['source']} | {bugs} | {row['reason'].replace('_', ' ')} | "
                              f"{row['parent']} requires {row['required']} | | excluded |\n")
            for e in contracts.eligible(plan):
                share = components.get(selection_key(e), 'directed') if selection else 'explicit'
                out.write('| '+plan['release']+' | '+plan['source']+' | '+bugs+' | '+e['profile']['id']+' | '+', '.join(e['tests'])
                          +' | '+(e['network'] or 'default')+' | '+share+' |\n')
        out.write('\n')


if __name__ == '__main__':
    main()
