"""Selection/failure controls for sampled periodic work; no native success claims."""
import copy
import datetime as dt
import io
import json
import os
import random
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import periodic_contracts as contracts
import periodic_execute as executor
import periodic_selection as sample
import scenario_history
import tag_scenarios as tags

NOW = dt.datetime(2026, 11, 4, tzinfo=dt.timezone.utc)
SHA = 'a' * 40


def history(cell, mode='sample', date='2026-11-01T00:00:00+00:00', advances=True,
            complete=False, reason='random_sample', source='pruned'):
    row = {'schema': sample.SCHEMA, 'source_sha': SHA, 'execution': '1-1',
           'mode': mode, 'cell': cell, 'release': '20.2.4', 'selected_at': date, 'advances': advances,
           'complete': complete, 'reason': reason, 'entries': [], 'images': {'source': source}}
    row['receipt_sha256'] = sample.digest(row)
    return row


class SelectionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.catalog = tags.load_catalog()

    def bundle(self, mode='sample', seed='control', **kwargs):
        return sample.sample_plan(self.catalog, SHA, mode, NOW, seed=seed, **kwargs)

    def plan(self, mode='targeted', **kwargs):
        if mode == 'targeted' and 'release' not in kwargs:
            return self.roles_plan()
        return self.bundle(mode, **kwargs)['runs'][0]

    def drawn_cell(self, accept):
        for number in range(200):
            for plan in self.bundle(seed='cell-' + str(number))['runs']:
                if accept(plan):
                    return plan
        raise AssertionError('no seeded draw produced the wanted cell')

    def roles_plan(self):
        return self.drawn_cell(lambda plan: plan['images']['layout'] == 'roles')

    def historical_plan(self, source):
        return self.drawn_cell(lambda plan: plan['release'] not in sample.images.RELEASES
                               and plan['source'] == source and plan['images']['eligibility'] == 'available')

    def test_published_role_plans_supply_exactly_the_declared_roles(self):
        order = list(executor.images.DECLARABLE_ROLE_ENV)

        def declared(plan):
            roles = {'essential'} | {role for e in plan['entries'] for role in e['profile']['image_roles'].split(',') if role}
            return [role for role in order if role in roles]

        def environment(plan):
            # What the engine reported for a prepared tag is recorded, with
            # no registry digest here, and the tests are given the tag.
            prepared = {role: {'reference': reference, 'image_id': 'sha256:' + str(number) * 64, 'repo_digests': []}
                        for number, (role, reference) in enumerate(plan['images']['references'].items(), 1)}
            return executor.role_environment(plan, prepared), prepared

        # A plan whose entries need no optional role references none: its
        # tag is neither pulled nor able to fail the sample.
        plan = self.drawn_cell(lambda plan: plan['images']['layout'] == 'roles'
                               and not any(sample.optional_roles(e) for e in plan['entries']))
        self.assertEqual(list(plan['images']['references']), declared(plan))
        self.assertNotIn('mgr-modules', plan['images']['references'])
        self.assertEqual(plan['images']['references'],
                         {role: executor.images.role_tag('official', plan['release'], role) for role in declared(plan)})
        env, _ = environment(plan)
        self.assertEqual(env['SCENARIO_IMAGE_ROLES'], ','.join(declared(plan)))
        self.assertNotIn('CEPH_TEST_MGR_MODULES_IMAGE', env)
        # A plan with an entry that declares the optional role gets it.
        mgr = next(p for p in tags.discover(self.catalog)['include'] if p['batch'] == 'mgr_image')
        plan = self.plan('targeted', release='20.2.6', profiles=mgr['id'], tests='TestManagerMetrics')
        self.assertEqual(list(plan['images']['references']), mgr['image_roles'].split(','))
        env, prepared = environment(plan)
        self.assertEqual(env['SCENARIO_IMAGE_ROLES'], mgr['image_roles'])
        self.assertEqual(env['CEPH_TEST_MGR_MODULES_IMAGE'], executor.images.role_tag('official', '20.2.6', 'mgr-modules'))
        self.assertEqual(env['CEPH_TEST_ESSENTIAL_IMAGE'], prepared['essential']['reference'])
        sample.validate_plan(plan, self.catalog)
        # The references follow the entries: a plan edited to reference
        # another role set is refused.
        widened = json.loads(json.dumps(plan))
        widened['images']['references']['rgw'] = executor.images.role_tag('official', '20.2.6', 'rgw')
        widened['plan_sha256'] = sample.digest({k: v for k, v in widened.items() if k != 'plan_sha256'})
        with self.assertRaisesRegex(ValueError, 'planned images differ'):
            sample.validate_plan(widened, self.catalog)
        # A historical aggregate serves the five dependency roles and declares
        # no optional role, so a test that needs one fails instead of falling
        # back to the aggregate.
        tag = executor.images.role_tag('official', '19.2.2', 'all')
        aggregate = {'images': {'layout': 'aggregate', 'reference': tag}}
        environment = executor.role_environment(aggregate, {'all': {'reference': tag, 'image_id': 'sha256:' + 'f' * 64}})
        self.assertEqual(environment['SCENARIO_IMAGE_ROLES'], 'essential,client,cephfs,rbd-aux,rgw')
        self.assertEqual({environment[name] for name in executor.images.ROLE_ENV.values()}, {tag})
        self.assertNotIn('CEPH_TEST_MGR_MODULES_IMAGE', environment)

    def test_draw_is_distinct_reproducible_and_starts_on_a_supported_release(self):
        first = self.bundle()
        self.assertEqual(first, self.bundle())
        self.assertEqual(len(first['runs']), sample.CELLS)
        self.assertEqual(len({sample.cell_name(r) for r in first['runs']}), len(first['runs']))
        self.assertIn(first['runs'][0]['release'], sample.images.RELEASES)
        sample.validate_bundle(first, self.catalog)
        other = self.bundle(seed='another draw')
        self.assertNotEqual(first['plan_sha256'], other['plan_sha256'])
        # The frozen selection explains the draw: its seed, the counter
        # snapshot of every candidate and which share each entry came from.
        selection = first['selection']
        self.assertEqual(set(selection['snapshot']), set(sample.candidates(self.catalog)))
        drawn = {d['key'] for d in selection['drawn']}
        self.assertEqual(len(drawn), selection['size'])
        planned = {sample.selection_key(e) for plan in first['runs'] for e in plan['entries']
                   if e['id'] not in plan.get('directed', [])}
        self.assertEqual(planned, drawn - {d['key'] for d in selection['drawn']
                                           if sample.candidates(self.catalog)[d['key']]['id']
                                           in {i['id'] for plan in first['runs'] for i in plan.get('ineligible', [])}})

    def test_every_firing_draws_the_same_way_whatever_the_date(self):
        # No weekday picks a mode or a pool: a draw differs only by its seed.
        days = [sample.sample_plan(self.catalog, SHA, 'sample', NOW + dt.timedelta(days=d), seed='control')
                for d in range(7)]
        def strip(value):
            if isinstance(value, dict):
                return {k: strip(v) for k, v in value.items() if k not in ('selected_at', 'plan_sha256')}
            return [strip(v) for v in value] if isinstance(value, list) else value
        self.assertTrue(all(strip(day) == strip(days[0]) for day in days))
        self.assertEqual({day['mode'] for day in days}, {'sample'})
        minute, hour, *rest = sample.SCHEDULE_CRON.split()
        self.assertTrue(minute.isdigit() and hour.isdigit(), sample.SCHEDULE_CRON)
        self.assertEqual((rest, sample.FIRINGS_PER_DAY), (['*', '*', '*'], 1))
        with self.assertRaisesRegex(ValueError, 'unknown sample mode'):
            sample.sample_plan(self.catalog, SHA, 'rotate', NOW, seed='control')

    def test_candidates_are_every_release_matrix_profile_in_each_network(self):
        # The release matrix runs every required runtime profile in each
        # declared network mode; the sample draws from exactly those, plus
        # the declared once-per-draw optional batches.
        expected = {p['id'] + '@' + (network or 'default')
                    for p in tags.discover(self.catalog)['include'] if p['category'] in tags.RUNTIME_CATEGORIES
                    for network in p.get('networks') or ['']}
        optional = {p['id'] + '@default' for p in tags.discover_optional(self.catalog)['include']
                    if p['batch'] in sample.ONCE_PER_DRAW}
        self.assertEqual(len(optional), len(sample.ONCE_PER_DRAW))
        items = sample.candidates(self.catalog)
        self.assertEqual(set(items), expected | optional)
        self.assertTrue(all(e['core'] is False for e in items.values()))
        for item in items.values():
            full = tags.selected_tests(self.catalog, item['profile']['package'], item['profile']['tags'])
            networks = item['profile'].get('networks') or ['']
            if item['network'] in ('', networks[0]):
                self.assertEqual(item['tests'], sorted(full))

    def test_chunk_budget_tracks_the_actual_mix_and_directed_work(self):
        cells = [('20.2.6', 'pruned'), ('19.2.6', 'pruned'), ('19.2.5', 'upstream')]
        items = sample.candidates(self.catalog)
        patch = sample.patch_entries(self.catalog, '19.2.6')[0]
        patch_key = sample.selection_key(patch)
        long = next(k for k, e in items.items() if e['native_seconds'] == 1200
                    and not sample.once_per_draw(e) and not sample.optional_roles(e) and k != patch_key)
        once = next(k for k, e in items.items() if sample.once_per_draw(e))
        short = sorted(k for k, e in items.items() if not sample.once_per_draw(e)
                       and not sample.optional_roles(e) and k not in (long, patch_key))[:15]
        items = {k: items[k] for k in [once, long, patch_key, *short]}
        costs = {k: min(60, e['native_seconds']) for k, e in items.items()}
        costs.update({long: 950, patch_key: 300})
        rows = {k: {'baseline': 0, 'attempts': 1, 'timed_attempts': 1, 'native_seconds': cost}
                for k, cost in costs.items()}
        sizes = {True: [], False: []}
        saw_once = saw_directed = saw_overlap = False
        with mock.patch.object(sample, 'candidates', return_value=items), \
                mock.patch.object(sample, 'draw_cells', return_value=cells), \
                mock.patch.object(sample, 'read_counters', return_value=('read', {'counters': rows})):
            for seed in range(30):
                bundle = self.bundle(seed=f'mix-{seed}')
                selection = bundle['selection']
                keys = {d['key'] for d in selection['drawn']}
                sizes[long in keys].append(len(keys))
                entries = [e for run in bundle['runs'] for e in run['entries']]
                saw_once |= any(sample.once_per_draw(e) for e in entries)
                for run in bundle['runs'][1:]:
                    self.assertEqual(sum(e['id'] == patch['id'] for e in run['entries']), 1)
                    self.assertEqual(patch['id'] in run.get('directed', []), patch_key not in keys)
                saw_directed |= patch_key not in keys
                saw_overlap |= patch_key in keys
                total = 120 * len(bundle['runs']) + sum(40 + costs[sample.selection_key(e)] for e in entries)
                self.assertEqual(selection['estimated_seconds'], total)
                self.assertEqual(selection['headroom_seconds'], 40 * 60)
                self.assertLessEqual(total + selection['headroom_seconds'], 110 * 60)
        self.assertTrue(saw_once)
        self.assertTrue(saw_directed)
        self.assertTrue(saw_overlap)
        self.assertTrue(sizes[True] and sizes[False])
        self.assertLess(max(sizes[True]), min(sizes[False]))

    def test_balancing_skips_a_whole_group_only_when_its_cells_exceed_budget(self):
        items = sample.candidates(self.catalog)
        patch = sample.selection_key(sample.patch_entries(self.catalog, '19.2.6')[0])
        long = next(k for k, e in items.items() if e['native_seconds'] == 1200
                    and not sample.once_per_draw(e) and not sample.optional_roles(e) and k != patch)
        # The long entry fits alone. Two extra 340-second executions would
        # push the same group past the deadline on the second set of cells.
        rows = {k: {'attempts': 1, 'baseline': 1, 'timed_attempts': 1, 'native_seconds': 60}
                for k in items}
        rows[long].update(baseline=0, native_seconds=1200)
        rows[patch]['native_seconds'] = 300
        plain = [('20.2.6', 'pruned'), ('20.2.6', 'upstream'), ('21.2.0', 'pruned')]
        directed = [plain[0], ('19.2.6', 'pruned'), ('19.2.5', 'upstream')]
        with mock.patch.object(sample, 'read_counters', return_value=('read', {'counters': rows})), \
                mock.patch.object(sample, 'draw_cells', side_effect=[plain, directed]):
            first = self.bundle(component='balancing')['selection']
            second = self.bundle(component='balancing')['selection']
        self.assertEqual(first['anchor'], long)
        self.assertEqual(first['group'], [long])
        self.assertNotIn(long, second['group'])
        self.assertLessEqual(second['estimated_seconds'], 4200)

    def test_release_independent_entries_run_on_one_cell(self):
        for number in range(40):
            bundle = self.bundle(seed='once-' + str(number))
            for index, plan in enumerate(bundle['runs']):
                once = [e for e in plan['entries'] if sample.once_per_draw(e)]
                if index:
                    self.assertEqual(once, [])
        environment = [k for k, e in sample.candidates(self.catalog).items() if not e['profile']['requires_ceph']]
        self.assertTrue(environment)

    def test_bundle_rejects_mixed_sources_duplicate_versions_and_budgets(self):
        original = self.bundle()
        for kind in ('source','duplicate','budget','cells'):
            bad = copy.deepcopy(original)
            if kind == 'source':
                bad['source_sha'] = 'b'*40
            elif kind == 'duplicate':
                bad['runs'][1] = bad['runs'][0]
            elif kind == 'cells':
                bad['runs'] = bad['runs'] + [bad['runs'][0]] * sample.MAX_CELLS
            else:
                bad['budget_seconds'] += 1
            bad['plan_sha256'] = sample.digest({k:v for k,v in bad.items() if k != 'plan_sha256'})
            with self.subTest(kind=kind),self.assertRaises(ValueError):
                sample.validate_bundle(bad,self.catalog)

    def test_historical_cells_do_not_expand_ordinary_supported_releases(self):
        supported = tuple(sample.images.RELEASES)
        inventory = sample.patch_inventory()
        self.assertEqual(len(inventory), 36)
        self.assertNotIn('19.2.2', supported)
        # An earlier patch of a supported line stays a discovery cell of both
        # sources once a later patch replaces it as the supported row.
        self.assertNotIn('20.2.4', supported)
        self.assertEqual(inventory['20.2.4']['sources']['pruned']['eligibility'], 'available')
        self.assertEqual(inventory['20.2.4']['sources']['upstream']['reference'], 'quay.io/ceph/ceph:v20.2.4')
        plan = self.historical_plan('pruned')
        self.assertEqual(plan['images']['layout'], 'aggregate')
        self.assertEqual(tuple(sample.images.RELEASES), supported)
        self.assertEqual(plan['scope'], 'flaky_discovery_sample_not_support')
        supported_cells, historical = sample.cell_pools()
        self.assertEqual({release for release, _ in supported_cells}, set(supported))
        for source in ('pruned', 'upstream'):
            self.assertIn(('21.2.0', source), historical)
            for release in ('19.2.7', '20.2.5', '21.2.1'):
                self.assertIn((release, source), historical)
            for release in ('19.2.8', '20.2.6', '21.2.2'):
                self.assertIn((release, source), supported_cells)
                self.assertEqual(inventory[release]['sources'][source]['eligibility'], 'available')
        self.assertEqual(sample.patch_entries(self.catalog, '19.2.8')[0]['tests'], ['TestMultiClusterRGWMultisite'])
        self.assertEqual(inventory['21.2.2']['cpu_baseline'], {'amd64': 'x86-64-v3'})
        self.assertIn(('20.2.4', 'pruned'), historical)
        self.assertIn(('20.2.4', 'upstream'), historical)
        self.assertNotIn(('20.2.6', 'pruned'), historical)

    def test_stable_quincy_and_reef_sources_in_targeted_and_sample_plans(self):
        supported, historical = sample.cell_pools()
        self.assertEqual((len(supported), len(historical)), (6, 66))
        profile = next(p for p in sample.required_profiles(self.catalog) if p['batch'] == 'discovery_schedule')
        releases = ['17.2.' + str(p) for p in range(9)]
        releases.extend('18.2.' + str(p) for p in (0, 1, 2, 4, 5, 6, 7, 8))
        for release in releases:
            for source in sample.SOURCES:
                self.assertIn((release, source), historical)
                plan = self.plan(release=release, source=source, profiles=profile['id'])
                sample.validate_plan(plan, self.catalog)
                self.assertEqual(plan['images']['eligibility'], 'available')
                self.assertEqual(plan['bug_compatibility'], ['ceph_bug_55304'] if release == '17.2.2' else [])
                ref = sample.source_reference(release, source)
                env = executor.role_environment(plan, {'all': {'reference': ref}})
                self.assertEqual({env[name] for name in executor.images.ROLE_ENV.values()}, {ref})
                self.assertEqual(plan['images']['reference'], ref)
                self.assertEqual(sample.patch_entries(self.catalog, release), [])
        for release in ('18.2.3', '18.2.9', '17.2.9', '16.2.15', '15.2.17'):
            with self.assertRaisesRegex(ValueError, 'catalogued patch'):
                self.plan(release=release, profiles=profile['id'])
        drawn = {cell for seed in range(100) for cell in sample.draw_cells(random.Random(seed))}
        self.assertTrue(drawn <= set(supported + historical))
        self.assertIn(('17.2.0', 'upstream'), drawn)
        self.assertIn(('17.2.8', 'pruned'), drawn)
        self.assertIn(('18.2.1', 'pruned'), drawn)
        self.assertIn(('18.2.0', 'upstream'), drawn)

    def test_missing_pruned_publication_preserves_only_the_upstream_draw(self):
        inventory = sample.patch_inventory()
        inventory['18.2.2']['sources']['pruned'] = {'eligibility': 'artifact_unavailable'}
        with mock.patch.object(sample, 'patch_inventory', return_value=inventory):
            _, historical = sample.cell_pools()
            self.assertNotIn(('18.2.2', 'pruned'), historical)
            self.assertIn(('18.2.2', 'upstream'), historical)
            profile = next(p for p in sample.required_profiles(self.catalog) if p['batch'] == 'discovery_schedule')
            plan = self.plan(release='18.2.2', source='pruned', profiles=profile['id'])
            self.assertEqual(plan['images']['eligibility'], 'artifact_unavailable')
            self.assertNotIn('reference', plan['images'])

    def test_targeted_requires_an_explicit_patch(self):
        workflow = (Path(__file__).parents[1] / 'workflows/periodic.yml').read_text()
        self.assertIn('SAMPLE_RELEASE: ${{ inputs.patch }}\n', workflow)
        with self.assertRaisesRegex(ValueError, 'catalogued patch'):
            self.plan(release='', profiles='example')

    def test_targeted_same_sha_keeps_requested_patch_and_tests(self):
        first = self.roles_plan()
        e = next(e for e in first['entries'] if e['profile']['checker'] == 'none' and e['profile']['requires_ceph'])
        plan = self.plan('targeted', release='19.2.2', profiles=e['profile']['id'], tests=e['tests'][0])
        self.assertEqual((plan['release'], plan['source_sha'], len(plan['entries'])), ('19.2.2', SHA, 1))
        self.assertEqual(plan['entries'][0]['tests'], [e['tests'][0]])
        sample.validate_plan(plan, self.catalog)
        for changed in ('TestAbsent', e['tests'][0] + ',TestAbsent'):
            with self.assertRaises(ValueError):
                self.plan('targeted', release='19.2.2', profiles=e['profile']['id'], tests=changed)

    def test_a_historical_aggregate_is_ineligible_for_an_optional_role(self):
        mgr = next(p for p in tags.discover(self.catalog)['include'] if p['batch'] == 'mgr_image')
        self.assertIn('mgr-modules', mgr['image_roles'].split(','))
        plan = self.plan('targeted', release='19.2.2', profiles=mgr['id'], tests='TestManagerMetrics,TestManagerPrometheusExporter')
        self.assertEqual(plan['images']['eligibility'], 'artifact_unavailable')
        self.assertEqual(plan['images']['unavailable_roles'], ['mgr-modules'])
        self.assertIn('reference', plan['images'])
        sample.validate_plan(plan, self.catalog)
        # The executor stops on the planned ineligibility before it prepares
        # any image or exports a role environment.
        info = mock.Mock(returncode=0, stdout=json.dumps({'OSType': 'linux', 'Architecture': 'x86_64'}))
        with tempfile.TemporaryDirectory() as directory, \
                mock.patch.object(executor, 'read_command', return_value=info), \
                mock.patch.object(executor, 'cpu_eligible', return_value=True), \
                mock.patch.object(executor, 'role_environment') as environment, \
                self.assertRaisesRegex(RuntimeError, 'artifact_unavailable: the aggregate supplies no mgr-modules role'):
            executor.prepare_images(plan, Path(directory) / 'images')
        environment.assert_not_called()
        # The same profile on a published release keeps its role images, and
        # a profile without an optional role stays eligible on the aggregate.
        published = self.plan('targeted', release='20.2.6', profiles=mgr['id'], tests='TestManagerMetrics')
        self.assertEqual(published['images']['eligibility'], 'available')
        self.assertIn('mgr-modules', published['images']['references'])
        other = next(e for e in self.roles_plan()['entries'] if e['profile']['checker'] == 'none'
                     and e['profile']['requires_ceph'] and 'mgr-modules' not in e['profile']['image_roles'])
        historical = self.plan('targeted', release='19.2.2', profiles=other['profile']['id'], tests=other['tests'][0])
        self.assertEqual(historical['images']['eligibility'], 'available')
        self.assertNotIn('unavailable_roles', historical['images'])

    def test_plan_rejects_changed_source_images_selection_and_native_budget(self):
        original = self.roles_plan()
        sample.validate_plan(original, self.catalog)
        for change in ('digest', 'selection', 'native_budget', 'images', 'total_budget'):
            bad = copy.deepcopy(original)
            if change == 'digest':
                bad['source_sha'] = 'main'
            elif change == 'selection':
                bad['entries'][0]['tests'] = ['TestAbsent']
            elif change == 'native_budget':
                bad['entries'][0]['native_seconds'] = 100000
            elif change == 'images':
                bad['images']['references'][next(iter(bad['images']['references']))] = 'moving:tag'
            else:
                bad['budget_seconds'] = 1000000
            bad['plan_sha256'] = sample.digest({k:v for k,v in bad.items() if k != 'plan_sha256'})
            with self.subTest(change=change), self.assertRaises(ValueError):
                sample.validate_plan(bad, self.catalog)
        with self.assertRaises(ValueError):
            sample.validate_plan(original, [])

    def test_only_an_affected_patch_selects_its_bug_compatibility_path(self):
        # Every cell of a patch that carries a registered bug is built with
        # its tag, the multisite control included; other cells keep the
        # ordinary build.
        for number in range(40):
            for plan in self.bundle(seed='bugs-' + str(number))['runs']:
                expected = {'17.2.2': ['ceph_bug_55304'], '19.2.6': ['ceph_bug_74579', 'ceph_bug_79803']}
                self.assertEqual(plan['bug_compatibility'], expected.get(plan['release'], []))
        multisite = next(p for p in tags.discover(self.catalog)['include']
                         if 'TestMultiClusterRGWMultisite' in tags.selected_tests(self.catalog, p['package'], p['tags']))
        plan = self.plan('targeted', release='19.2.6', profiles=multisite['id'], tests='TestMultiClusterRGWMultisite')
        self.assertEqual(plan['bug_compatibility'], ['ceph_bug_74579', 'ceph_bug_79803'])
        sample.validate_plan(plan, self.catalog)
        for selection in ([], ['ceph_bug_79803'], ['ceph_bug_74579'], ['ceph_bug_synthetic_a'], ['ceph_bug_79803', 'ceph_bug_79803']):
            bad = copy.deepcopy(plan)
            bad['bug_compatibility'] = selection
            bad['plan_sha256'] = sample.digest({k: v for k, v in bad.items() if k != 'plan_sha256'})
            with self.subTest(selection=selection), self.assertRaises(ValueError):
                sample.validate_plan(bad, self.catalog)
        with mock.patch.dict(sample.BUG_COMPATIBILITY, {'19.2.6': ('ceph_bug_synthetic_a',)}), \
                self.assertRaisesRegex(ValueError, 'unregistered bug compatibility tag'):
            self.plan('targeted', release='19.2.6', profiles=multisite['id'], tests='TestMultiClusterRGWMultisite')

    def test_a_plan_names_images_by_tag_and_needs_no_registry_digest(self):
        # Every mode: the plan holds tags only, validates as it is, and
        # nothing in it waits for a digest that a registry would supply.
        for number in range(20):
            for plan in self.bundle(seed='tags-' + str(number))['runs']:
                if plan['images']['eligibility'] != 'available':
                    continue
                with self.subTest(cell=sample.cell_name(plan)):
                    self.assertNotIn('test_images', plan)
                    self.assertNotIn('test_images_error', plan)
                    references = ([plan['images']['reference']] if 'reference' in plan['images']
                                  else list(plan['images']['references'].values()))
                    self.assertTrue(references)
                    for reference in references:
                        self.assertNotIn('@', reference)
                        self.assertRegex(reference, r':(?:official-|v)\d+\.\d+\.\d+\Z')
                    self.assertNotIn('sha256:', json.dumps(plan['images']))
                    sample.validate_plan(plan, self.catalog)

    def test_images_without_a_registry_digest_are_prepared_and_run_by_tag(self):
        # An engine that holds an image with no RepoDigests (a tag pulled
        # from a mirror, a local build) prepares it like any other: the
        # tests get the tags, the summary records what the engine reported.
        cases = {'published roles': self.roles_plan(), 'historical aggregate': self.historical_plan('pruned'),
                 'upstream aggregate': self.drawn_cell(lambda plan: plan['source'] == 'upstream')}
        self.assertIn('references', cases['published roles']['images'])
        self.assertIn('reference', cases['historical aggregate']['images'])
        for name, plan in cases.items():
            pulled, absent = [], set()
            references = ({'all': plan['images']['reference']} if 'reference' in plan['images']
                          else dict(plan['images']['references']))
            absent.update(references.values())

            def read(argv, seconds=60):
                if argv[:2] == ['docker', 'info']:
                    return mock.Mock(returncode=0, stdout=json.dumps({'OSType': 'linux', 'Architecture': 'x86_64'}), stderr='')
                if argv[:3] == ['docker', 'image', 'inspect']:
                    if argv[3] in absent:
                        return mock.Mock(returncode=1, stdout='[]', stderr='Error response from daemon: No such image: ' + argv[3])
                    return mock.Mock(returncode=0, stderr='', stdout=json.dumps(
                        [{'Id': 'sha256:' + '%064x' % (len(argv[3]) + 1), 'Os': 'linux', 'Architecture': 'amd64'}]))
                return mock.Mock(returncode=0, stdout='', stderr='')

            def run(argv, log, seconds, env=None):
                Path(log).parent.mkdir(parents=True, exist_ok=True)
                if argv[:2] == ['docker', 'pull']:
                    pulled.append(argv[-1])
                    absent.discard(argv[-1])
                    Path(log).write_text('pulled\n')
                else:
                    Path(log).write_text('ceph version ' + plan['release'] + ' (0000) test (stable)\n')
                return {'exit_code': 0, 'timed_out': False, 'elapsed_seconds': 0.0, 'passed': True}

            with self.subTest(name=name), tempfile.TemporaryDirectory() as directory, \
                    mock.patch.object(executor, 'read_command', side_effect=read), \
                    mock.patch.object(executor, 'command', side_effect=run), \
                    mock.patch.object(executor, 'cpu_eligible', return_value=True):
                result = executor.prepare_images(plan, Path(directory) / 'images')
                self.assertTrue(result['preparation_passed'])
                self.assertEqual(sorted(pulled), sorted(references.values()))
                self.assertEqual({role: image['reference'] for role, image in result['images'].items()}, references)
                self.assertTrue(all(image['repo_digests'] == [] for image in result['images'].values()))
                environment = result['prepared_environment']
                images = {key: value for key, value in environment.items() if key.startswith('CEPH_TEST_')}
                self.assertTrue(images)
                self.assertTrue(set(images.values()) <= set(references.values()))
                self.assertEqual(environment['CEPH_TEST_ESSENTIAL_IMAGE'], references.get('essential', references.get('all')))
                self.assertEqual(result['native_build'], 'ceph version ' + plan['release'] + ' (0000) test (stable)')
                self.assertEqual(json.loads((Path(directory) / 'images/summary.json').read_text()), result)

    def test_aggregate_probe_runs_on_python_3_6(self):
        # The probe runs for real against stand-in modules and tools. The
        # wrapper refuses the Popen arguments that Python 3.6 does not have.
        plan = self.historical_plan('upstream')
        python36 = ('import subprocess\n'
                    'class Popen(subprocess.Popen):\n'
                    ' def __init__(self,*args,**kwargs):\n'
                    '  if {"text","capture_output"} & set(kwargs): raise TypeError("not in Python 3.6")\n'
                    '  super().__init__(*args,**kwargs)\n'
                    'subprocess.Popen=Popen\n')
        version = 'ceph version ' + plan['release'] + ' (0000) test (stable)'
        tools = ('ceph', 'ceph-mon', 'ceph-mgr', 'ceph-osd', 'rados', 'rbd', 'radosgw', 'radosgw-admin')
        read = mock.Mock(returncode=0, stderr='', stdout=json.dumps({'OSType': 'linux', 'Architecture': 'x86_64'}))
        cases = {
            'success': (tools, ('rados', 'cephfs'), 'echo "' + version + '"', None),
            'missing tool': (tools[:-1], ('rados', 'cephfs'), 'echo "' + version + '"', 'contract_inapplicable'),
            'missing module': (tools, ('rados',), 'echo "' + version + '"', 'contract_inapplicable'),
            'failed query': (tools, ('rados', 'cephfs'), 'exit 1', 'artifact_preflight_failure'),
            'other release': (tools, ('rados', 'cephfs'), 'echo "ceph version 1.2.3 (0000)"', 'artifact_version_mismatch'),
        }
        for name, (present, modules, body, refusal) in cases.items():
            with self.subTest(name=name), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                for tool in present:
                    (root / tool).write_text('#!/bin/sh\n' + body + '\n')
                    (root / tool).chmod(0o755)
                for module in modules:
                    (root / (module + '.py')).write_text('')

                def run(argv, log, seconds, env=None):
                    program = argv[argv.index('-c') + 1]
                    # Only the stand-ins may be importable: -c searches the
                    # working directory, and the repository has a cephfs one.
                    done = subprocess.run([sys.executable, '-S', '-c', python36 + program], stdout=subprocess.PIPE,
                                          stderr=subprocess.STDOUT, timeout=seconds, check=False, cwd=directory,
                                          env={'PATH': directory, 'PYTHONPATH': directory})
                    Path(log).write_bytes(done.stdout)
                    return {'exit_code': done.returncode, 'timed_out': False, 'passed': done.returncode == 0}

                with mock.patch.object(executor, 'read_command', return_value=read), \
                        mock.patch.object(executor, 'command', side_effect=run), \
                        mock.patch.object(executor, 'cpu_eligible', return_value=True), \
                        mock.patch.object(executor.registry_pull, 'resolve', return_value={
                            'reference': plan['images']['reference']}):
                    if refusal is None:
                        result = executor.prepare_images(plan, root / 'images')
                        self.assertEqual(result['native_build'], version)
                    else:
                        with self.assertRaisesRegex(RuntimeError, refusal):
                            executor.prepare_images(plan, root / 'images')

    def test_the_discovery_inventory_holds_release_tags_only(self):
        inventory = sample.patch_inventory()
        for release, row in inventory.items():
            with self.subTest(release=release):
                self.assertEqual(set(row) - {'release_notes'}, {'codename', 'cpu_baseline', 'sources'})
                self.assertEqual(set(row['sources']), set(sample.SOURCES))
                for source, chosen in row['sources'].items():
                    if chosen['eligibility'] == 'available':
                        expected = ('quay.io/ceph/ceph:v' + release if source == 'upstream'
                                    else sample.images.role_tag('official', release, 'all'))
                        self.assertEqual(chosen['reference'], expected)
                    else:
                        self.assertNotIn('reference', chosen)
        document = json.loads((sample.ROOT / '.github/ceph-discovery-images.json').read_text())

        def load(change):
            changed = copy.deepcopy(document)
            change(changed['releases'])
            with tempfile.TemporaryDirectory() as directory:
                (Path(directory) / '.github').mkdir()
                (Path(directory) / '.github/ceph-discovery-images.json').write_text(json.dumps(changed))
                with mock.patch.object(sample, 'ROOT', Path(directory)):
                    return sample.patch_inventory()

        self.assertEqual(load(lambda rows: None), inventory)
        digest = 'sha256:' + 'a' * 64
        pruned = lambda rows, release='19.2.2': rows[release]['sources']['pruned']
        upstream = lambda rows, release='19.2.2': rows[release]['sources']['upstream']
        for name, change in {
                'older line': lambda rows: rows.update({'16.2.8': rows['18.2.8']}),
                'digest reference': lambda rows: pruned(rows).update(reference=sample.images.role_repository('all') + '@' + digest),
                'tag with digest': lambda rows: pruned(rows).update(reference=pruned(rows)['reference'] + '@' + digest),
                'upstream digest': lambda rows: upstream(rows).update(reference='quay.io/ceph/ceph@' + digest),
                'upstream of another patch': lambda rows: upstream(rows).update(reference='quay.io/ceph/ceph:v19.2.3'),
                'sources swapped': lambda rows: rows['19.2.2'].update(sources={'pruned': upstream(rows), 'upstream': pruned(rows)}),
                'tag of another patch': lambda rows: pruned(rows).update(reference=pruned(rows, '19.2.3')['reference']),
                'role of the same patch': lambda rows: pruned(rows).update(
                    reference=sample.images.role_tag('official', '19.2.2', 'essential')),
                'absent reference': lambda rows: pruned(rows).pop('reference'),
                'null reference': lambda rows: pruned(rows).update(reference=None),
                'absent eligibility': lambda rows: pruned(rows).pop('eligibility'),
                'unavailable with a reference': lambda rows: pruned(rows).update(eligibility='artifact_unavailable'),
                'one source only': lambda rows: rows['19.2.2']['sources'].pop('upstream'),
                'unknown source': lambda rows: rows['19.2.2']['sources'].update(mirror=pruned(rows)),
        }.items():
            with self.subTest(name=name), self.assertRaises(ValueError):
                load(change)
        # A source without an artifact needs no reference at all.
        unavailable = load(lambda rows: rows['19.2.2']['sources'].update(pruned={'eligibility': 'artifact_unavailable'}))
        self.assertEqual(unavailable['19.2.2']['sources']['pruned']['eligibility'], 'artifact_unavailable')

    def test_sample_selection_is_refused_before_native_on_unknown_tests_or_expanded_budget(self):
        item = next(e for e in self.roles_plan()['entries'] if e['profile']['requires_ceph'])
        profile = item['profile']
        for selection, timeout in [('TestAbsent', 1), (item['tests'][0], 1000000)]:
            with mock.patch.object(tags.subprocess, 'Popen') as popen, self.assertRaises(ValueError):
                tags.run_profile(self.catalog, tags.discover(self.catalog), profile['category'], profile['batch'],
                                 profile['package'], Path('/never/create'), selected_tests_text=selection,
                                 timeout_seconds=timeout)
            popen.assert_not_called()

    def test_packed_measurement_does_not_invent_runner_wait_or_full_acceptance(self):
        import ci_measurements
        row = history('cell')
        row['elapsed_seconds'] = 10
        row['entries'] = [{'native_started': True, 'phases': {'native': {'elapsed_seconds': 3}}}]
        row['receipt_sha256'] = sample.digest({k:v for k,v in row.items() if k != 'receipt_sha256'})
        with tempfile.TemporaryDirectory() as directory:
            sample.write(Path(directory)/'periodic-run.json', row)
            report = ci_measurements.periodic_samples(directory)
        observed, = report['samples']
        self.assertEqual(report['skipped'], [])
        self.assertIsNone(observed['runner_seconds'])
        self.assertIsNone(observed['runner_queue_seconds'])
        self.assertFalse(observed['complete'])
        self.assertEqual(observed['phases']['native'], 3)

    def test_measurement_skips_earlier_schema_receipts_and_refuses_corrupt_current_ones(self):
        import ci_measurements
        current = history('cell')
        earlier = {k: v for k, v in current.items() if k not in ('images', 'receipt_sha256')}
        earlier.update(schema='ceph-periodic-sample/v1', mode='rotate')
        earlier['receipt_sha256'] = sample.digest(earlier)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sample.write(root/'a/periodic-run.json', earlier)
            sample.write(root/'b/periodic-run.json', current)
            with mock.patch('sys.stderr', new=io.StringIO()) as note:
                report = ci_measurements.periodic_samples(directory)
            self.assertEqual(len(report['samples']), 1)
            self.assertEqual(report['skipped'], [str(root/'a/periodic-run.json')])
            self.assertIn('skipped ' + str(root/'a/periodic-run.json'), note.getvalue())
            current['release'] = 'x'
            sample.write(root/'b/periodic-run.json', current)
            with self.assertRaises(ValueError):
                ci_measurements.periodic_samples(directory)

    def test_history_rejects_corruption_and_conflicting_ingestion(self):
        row = history('cell')
        sample.validate_receipt(row)
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            incoming = root/'incoming'
            incoming.mkdir()
            sample.write(incoming/'periodic-run.json', row)
            scenario_history.collect(root/'history', incoming)
            scenario_history.collect(root/'history', incoming)
            saved = json.loads((root/'history/summary.json').read_text())
            self.assertEqual(saved['rows'], 0)  # never full-profile acceptance evidence
            row['complete'] = True
            with self.assertRaises(ValueError):
                sample.validate_receipt(row)
            row['receipt_sha256'] = sample.digest({k:v for k,v in row.items() if k != 'receipt_sha256'})
            sample.write(incoming/'periodic-run.json', row)
            with self.assertRaises(ValueError):
                scenario_history.collect(root/'history', incoming)

    def test_versions_share_one_deadline_and_stop_after_dirty_cleanup(self):
        # This explicit leaf substitute checks coordinator admission only,
        # not Ceph, Docker cleanup, or native test success.
        for dirty in (False,True):
            bundle = self.bundle()
            calls = []
            def leaf(path,directory,trial,runner,deadline,binaries,chunk=None):
                plan = json.loads(Path(path).read_text())
                calls.append((deadline,id(binaries)))
                sample.write(Path(directory)/'periodic-run.json',{
                    'release':plan['release'],'complete':not dirty,
                    'classification':'cleanup_failure' if dirty else 'passed'})
                return int(dirty)
            with tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                sample.write(root/'plan.json',bundle)
                with mock.patch.object(tags,'load_catalog',return_value=self.catalog), \
                        mock.patch.object(executor,'execute',side_effect=leaf):
                    code = executor.execute_bundle(root/'plan.json',root/'out',trial=True)
                receipt = json.loads((root/'out/periodic-bundle.json').read_text())
                sample.validate_bundle_receipt(receipt)
            self.assertEqual(code,int(dirty))
            self.assertEqual(len(set(calls)),1)
            self.assertEqual(len(calls),1 if dirty else len(bundle['runs']))
            self.assertEqual(len(receipt['unstarted_versions']),len(bundle['runs'])-len(calls))


    def firing(self, mode='sample', seed='control', **kwargs):
        # Exercise the draw and sealing with fully eligible images.
        with mock.patch.object(contracts, 'analyze', return_value=[]):
            return sample.chunked_plan(self.catalog, SHA, mode, NOW, seed=seed, **kwargs)

    def test_a_firing_draws_its_chunks_in_turn_from_one_random_state(self):
        first = self.firing()
        self.assertEqual(first, self.firing())
        sample.validate_chunked(first, self.catalog)
        chunks = first['chunks']
        self.assertEqual([b['chunk'] for b in chunks], list(range(sample.CHUNKS)))
        self.assertEqual({b['seed'] for b in chunks}, {first['seed']})
        # The chunks draw on, not again: each sees the starts that the
        # chunks before it planned.
        self.assertGreater(len({sample.canonical(b['runs']) for b in chunks}), 1)
        earlier = {}
        for bundle in chunks:
            sample.validate_bundle(bundle, self.catalog)
            selection = bundle['selection']
            self.assertEqual(selection['planned_earlier'], dict(sorted(earlier.items())))
            for key, value in earlier.items():
                self.assertEqual(selection['snapshot'][key], chunks[0]['selection']['snapshot'][key] + value)
            for plan in bundle['runs']:
                for e in plan['entries']:
                    if e['id'] not in plan.get('directed', []):
                        key = sample.selection_key(e)
                        earlier[key] = earlier.get(key, 0) + 1
        self.assertEqual(first['maximum_runner_minutes'], 5 + 15 + 120 * sample.CHUNKS + 15)

    def test_a_targeted_run_is_one_chunk(self):
        firing = self.firing('targeted', release='20.2.6', profiles=self.roles_plan()['entries'][0]['profile']['id'])
        sample.validate_chunked(firing, self.catalog)
        self.assertEqual(len(firing['chunks']), 1)

    def test_a_firing_rejects_changed_or_reordered_chunks(self):
        firing = self.firing()
        def sealed(change):
            bad = copy.deepcopy(firing)
            change(bad)
            bad.pop('plan_sha256')
            bad['plan_sha256'] = sample.digest(bad)
            return bad
        for change in (lambda f: f['chunks'].reverse(),
                       lambda f: f['chunks'].append(f['chunks'][0]),
                       lambda f: f.update(chunks=[]),
                       lambda f: f['chunks'][1].update(seed='other'),
                       lambda f: f.update(maximum_runner_minutes=150)):
            with self.assertRaises(ValueError):
                sample.validate_chunked(sealed(change), self.catalog)
        unsealed = copy.deepcopy(firing)
        unsealed['chunks'] = unsealed['chunks'][:1]
        with self.assertRaises(ValueError):
            sample.validate_chunked(unsealed, self.catalog)

    def test_a_job_executes_only_its_chunk_and_its_receipts_name_it(self):
        # This explicit leaf substitute checks which chunk is executed and
        # how its receipts are named; it runs no Ceph.
        firing = self.firing()
        executed = []
        def leaf(path,directory,trial,runner,deadline,binaries,chunk=None):
            plan = json.loads(Path(path).read_text())
            executed.append((plan['cell'], chunk))
            sample.write(Path(directory)/'periodic-run.json',{
                'release':plan['release'],'complete':True,'classification':'passed'})
            return 0
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sample.write(root/'plan/periodic-plan.json',firing)
            with mock.patch.object(tags,'load_catalog',return_value=self.catalog), \
                    mock.patch.object(executor,'execute',side_effect=leaf):
                self.assertEqual(executor.execute_chunk(root/'plan/periodic-plan.json',2,root/'out',trial=True),0)
                for chunk in (None, -1, len(firing['chunks'])):
                    with self.assertRaises(ValueError):
                        executor.execute_chunk(root/'plan/periodic-plan.json',chunk,root/'other',trial=True)
            receipt = sample.validate_bundle_receipt(json.loads((root/'out/periodic-bundle.json').read_text()))
        self.assertEqual(executed, [(plan['cell'], 2) for plan in firing['chunks'][2]['runs']])
        self.assertEqual(receipt['chunk'], 2)


class ExecutionControls(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.catalog = tags.load_catalog()
        cls.plan = next(plan for number in range(200)
                        for plan in sample.sample_plan(cls.catalog, SHA, 'sample', NOW, seed='cell-' + str(number))['runs']
                        if plan['images']['layout'] == 'roles')
        cls.aggregate = next(plan for number in range(200)
                             for plan in sample.sample_plan(cls.catalog, SHA, 'sample', NOW, seed='cell-' + str(number))['runs']
                             if plan['images']['layout'] == 'aggregate')

    def run_control(self, failure='', cleanup_pass=True, exhaust_after_images=False, plan=None, test_images=None,
                    native_log=None, native_build=None, native_report=None):
        """Fake commands test admission/checkpoints only; they run no Ceph.
        test_images, when given, is the summary the fake preparation writes;
        native_build, when given, is the build the fake preparation reports;
        native_report, when given, replaces the passing native report."""
        plan = self.plan if plan is None else plan
        calls, clock, arguments = [], [0.0], []
        commands = []
        def fake(argv, log, seconds, env=None):
            phase = 'native' if 'native' in argv else 'test_images' if any('in_test_images.py' in s for s in argv) else 'compile' if 'compile' in argv else 'modules'
            calls.append(phase)
            commands.append(argv)
            if phase == 'test_images':
                arguments.append(argv)
                if test_images is not None:
                    sample.write(Path(argv[argv.index('--directory') + 1])/'summary.json', test_images)
                    if not test_images['passed']:
                        return {'passed': False, 'exit_code': 1, 'timed_out': False, 'elapsed_seconds': 1}
            if phase == 'test_images' and exhaust_after_images:
                clock[0] = (plan['budget_seconds'] - plan['entries'][0]['native_seconds']
                            - executor.CLEANUP_RESERVE + 1)
            if phase == 'native' and failure == 'interrupt_before_native':
                raise InterruptedError()
            if phase == 'native':
                path = Path(argv[argv.index('--directory') + 1])
                item = next(e for e in plan['entries'] if e['id'] == argv[argv.index('--entry') + 1])
                selected = plan.get('contracts', {}).get(item['id'], item)['tests']
                sample.write(path/'started.json', {'tests': sorted(selected)})
                sample.write(path/'report.json', native_report or {'passed': True, 'classification': 'passed'})
                if native_log is not None:
                    (path/'native.log').write_text(native_log)
            if failure == 'interrupt_' + phase:
                raise InterruptedError()
            return {'passed': phase != failure, 'exit_code': int(phase == failure), 'timed_out': False, 'elapsed_seconds': 1}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sample.write(root/'plan.json', plan)
            with mock.patch.object(tags, 'load_catalog', return_value=self.catalog), \
                    mock.patch.object(executor.time, 'monotonic', side_effect=lambda: clock[0]), \
                    mock.patch.object(executor.images, 'source_manifest', return_value={}), \
                    mock.patch.object(executor, 'read_command', return_value=mock.Mock(returncode=0, stdout=SHA)), \
                    mock.patch.object(executor.shutil, 'disk_usage', return_value=mock.Mock(free=30 << 30)), \
                    mock.patch.object(executor.runner_storage, 'storage_snapshot', return_value={
                        'layout': {'verified': True}, 'filesystems': [{'available_bytes': 30 << 30, 'below_mon_warn': False}]}), \
                    mock.patch.object(executor, 'prepare_images', return_value={
                        'prepared_environment': {}, **({'native_build': native_build} if native_build else {})}), \
                    mock.patch.object(executor.cleanup, 'snapshot', return_value={'passed': True}), \
                    mock.patch.object(executor.cleanup, 'check', return_value={'passed': cleanup_pass}), \
                    mock.patch.dict(os.environ, {'GITHUB_RUN_ID':'42', 'GITHUB_RUN_ATTEMPT':'1'}):
                code = executor.execute(root/'plan.json', root/'results', trial=True, runner=fake)
            result = json.loads((root/'results/periodic-run.json').read_text())
        sample.validate_receipt(result)
        self.arguments, self.commands = arguments, commands
        return code, result, calls

    def test_aggregate_cell_runs_entries_whose_helper_images_were_prepared(self):
        prepared = {'passed': True, 'images': [{'reference': 'hashicorp/vault:1.21.4'}], 'skipped': []}
        code, result, calls = self.run_control(plan=self.aggregate, test_images=prepared)
        self.assertEqual(code, 0)
        self.assertTrue(all('--discovery' in argv for argv in self.arguments))
        self.assertEqual(calls.count('native'), len(self.aggregate['entries']))
        self.assertTrue(all(e['native_started'] and e['classification'] == 'passed' for e in result['entries']))
        self.assertEqual(result['unstarted_entries'], [])

    def test_aggregate_preparation_outcomes_never_become_native_credit(self):
        # A refused Ceph image and an unavailable helper each stop the entry
        # before native work, with the preparation receipt retained; the
        # entry's own cleanup check is recorded separately.
        outcomes = {'contract_inapplicable': {'passed': False, 'classification': 'contract_inapplicable',
                                              'error': 'discovery contract needs a Ceph image outside its '
                                                       'single-release aggregate: quay.io/ceph/ceph:v19.2.2 (x)'},
                    'image_preparation_failure': {'passed': False, 'error': 'image-1 image pull failed (exit 1)',
                                                  'commands': [{'argv': ['docker', 'pull', 'hashicorp/vault:1.21.4'],
                                                                'exit_code': 1}]}}
        for classification, summary in outcomes.items():
            for clean in (True, False):
                with self.subTest(classification=classification, clean=clean):
                    code, result, calls = self.run_control(plan=self.aggregate, test_images=summary,
                                                           cleanup_pass=clean)
                    self.assertEqual(code, 1)
                    self.assertNotIn('native', calls)
                    entry = result['entries'][0]
                    self.assertEqual(entry['classification'], classification)
                    self.assertEqual(entry['image_preparation'], summary)
                    self.assertFalse(entry['native_started'])
                    self.assertEqual(entry['cleanup']['passed'], clean)
                    self.assertFalse(result['complete'])
                    self.assertIn(entry['id'], result['unstarted_entries'])
                    self.assertEqual(result['classification'], 'incomplete_or_failed' if clean else 'cleanup_failure')

    def test_failed_preparation_has_no_native_credit_but_advances_attempt(self):
        code, result, calls = self.run_control('modules')
        self.assertEqual(code, 1)
        self.assertNotIn('native', calls)
        self.assertTrue(result['advances'])
        self.assertFalse(result['complete'])

    def test_interrupted_before_native_does_not_advance(self):
        _, result, _ = self.run_control('interrupt_modules')
        self.assertFalse(result['advances'])
        self.assertEqual(result['classification'], 'interrupted')

    def test_interruption_after_admission_before_native_has_no_turn_credit(self):
        _, result, _ = self.run_control('interrupt_before_native')
        self.assertFalse(result['advances'])
        self.assertFalse(result['entries'][0]['native_started'])
        self.assertFalse(result['complete'])

    def test_interrupted_native_retains_started_checkpoint_and_missing_cases(self):
        _, result, _ = self.run_control('interrupt_native')
        self.assertTrue(result['advances'])
        self.assertTrue(result['entries'][0]['native_started'])
        self.assertFalse(result['complete'])
        self.assertTrue(result['unstarted_entries'])

    def test_cleanup_failure_stops_admission_even_after_image_preparation_failure(self):
        for phase in ('', 'test_images', 'interrupt_test_images', 'interrupt_native'):
            with self.subTest(phase=phase):
                _, result, calls = self.run_control(phase, cleanup_pass=False)
                self.assertEqual(len(result['entries']), 1)
                self.assertEqual(result['classification'], 'cleanup_failure')
                self.assertLessEqual(calls.count('native'), 1)

    def test_budget_exit_preserves_cleanup_failure_before_native(self):
        # The fake clock advances during image preparation; fake cleanup
        # observations exercise stop propagation only, without running Docker.
        for clean in (True, False):
            with self.subTest(clean=clean):
                code, result, calls = self.run_control(cleanup_pass=clean, exhaust_after_images=True)
                self.assertEqual(code, 1)
                self.assertEqual(len(result['entries']), 1)
                entry = result['entries'][0]
                self.assertEqual(entry['classification'], 'budget_not_started')
                self.assertEqual(entry['cleanup']['passed'], clean)
                self.assertFalse(entry['native_started'])
                self.assertNotIn('native', calls)
                self.assertFalse(result['complete'])
                self.assertEqual(result['classification'], 'incomplete_or_failed' if clean else 'cleanup_failure')

    def test_an_affected_patch_compiles_and_records_its_bug_compatibility_selection(self):
        multisite = next(p for p in tags.discover(self.catalog)['include']
                         if 'TestMultiClusterRGWMultisite' in tags.selected_tests(self.catalog, p['package'], p['tags']))
        for release, selected in (('17.2.2', ['ceph_bug_55304']), ('19.2.6', ['ceph_bug_74579', 'ceph_bug_79803']), ('19.2.5', []), ('19.2.7', []), ('19.2.8', [])):
            with self.subTest(release=release):
                bundle = sample.sample_plan(self.catalog, SHA, 'targeted', NOW, release=release,
                                            profiles=multisite['id'], tests='TestMultiClusterRGWMultisite')
                code, result, _ = self.run_control(plan=bundle['runs'][0])
                self.assertEqual(code, 0)
                self.assertEqual(result['bug_compatibility'], selected)
                compiles = [argv for argv in self.commands if 'compile' in argv and 'native' not in argv]
                self.assertEqual(len(compiles), 1)
                self.assertEqual(compiles[0][compiles[0].index('--bug-compatibility') + 1], ','.join(selected))

    def test_nonzero_native_exit_cannot_become_a_pass_from_a_stale_report(self):
        _, result, _ = self.run_control('native')
        self.assertFalse(result['complete'])
        self.assertTrue(all(e['classification'] != 'passed' for e in result['entries']))

    def test_a_failure_during_a_runner_stall_is_no_test_result_and_never_runs_again(self):
        sample_row = {'at': '2026-12-25T12:54:59.000+00:00', 'offset': 5, 'seconds': 15.5}
        for stalled, expected in ((True, 'runner_storage_stall'), (False, 'native-test-failure')):
            with self.subTest(stalled=stalled), tempfile.TemporaryDirectory() as directory:
                summary = Path(directory)/'summary.md'
                report = {'passed': False, 'classification': 'native-test-failure', 'runner_stall': {
                    'stalled': stalled, 'reason': None if stalled else 'no stall during TestA',
                    'tests': {'TestA': [sample_row]} if stalled else {}}}
                with mock.patch.dict(os.environ, {'GITHUB_STEP_SUMMARY': str(summary)}):
                    code, result, calls = self.run_control('native', native_report=report)
                self.assertEqual(code, 1)
                self.assertFalse(result['complete'])
                self.assertEqual({e['classification'] for e in result['entries']}, {expected})
                self.assertEqual(calls.count('native'), len(result['entries']))
                self.assertEqual('Infrastructure stall' in summary.read_text(), stalled)
                self.assertEqual(result['entries'][0]['native']['runner_stall'], report['runner_stall'])

    def test_successful_control_keeps_its_sample_scope_and_all_started_entries(self):
        code, result, _ = self.run_control()
        self.assertEqual(code, 0)
        self.assertTrue(result['complete'])
        self.assertTrue(all(e['native_started'] for e in result['entries']))
        self.assertEqual(result['plan']['scope'], 'flaky_discovery_sample_not_support')

    def test_characterization_preserves_first_observation_and_requires_all_controls(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/'native.log'
            cases = sorted(executor.SCHEDULE_CASES)
            text = ''.join(json.dumps({'case':c,'code':0,'out':'[]'}) + '\n' for c in cases)
            path.write_text(text)
            self.assertEqual(set(executor.characterization(path)), set(cases))
            path.write_text(text + json.dumps({'case':cases[0],'code':22,'out':'[]'}))
            with self.assertRaises(ValueError):
                executor.characterization(path)
            path.write_text('\n'.join(text.splitlines()[1:]))
            with self.assertRaises(ValueError):
                executor.characterization(path)

    def frozen(self, batch, release='19.2.8', source='upstream', network=None, parent=None):
        item = next(e for e in sample.candidates(self.catalog).values()
                    if e['profile']['batch'] == batch and (parent is None or parent in e['tests']) and
                    (e['network'] == network if network is not None else e['network'] != 'bridge'))
        plan = sample.sample_plan(self.catalog, SHA, 'targeted', NOW, release=release, source=source,
                                  profiles=item['profile']['id'])['runs'][0]
        plan.update(mode='sample', reason='random_sample')
        contracts.freeze(plan)
        plan.pop('plan_sha256')
        plan['plan_sha256'] = sample.digest(plan)
        sample.validate_plan(plan, self.catalog)
        return plan

    @staticmethod
    def messenger_rows(supported):
        return [json.dumps({'parent': 'TestMessengerClientProfile' + name, 'subtest': subtest,
                            'capability': contracts.KEY_TYPE, 'supported': supported})
                for name, subtest in [('CRC', 'host'), ('AddressFamilies', 'ipv6'),
                                      ('AddressFamilies', 'ipv4-mapped'), ('WithoutKeyTypes', '')]]

    def test_matching_messenger_control_requires_native_evidence(self):
        plan = self.frozen('messenger_client_cohorts', '20.2.3')
        rule, = plan['contracts'].values()
        self.assertEqual(rule['excluded'], [])
        rows = self.messenger_rows(False)
        code, result, _ = self.run_control(plan=plan, native_log='\n'.join(rows))
        self.assertEqual((code, result['classification']), (0, 'completed_with_differences'))
        record, = result['entries']
        self.assertEqual(record['observations'], {
            'TestMessengerClientProfileWithoutKeyTypes': 'unsupported_capability',
            'TestMessengerClientProfileAddressFamilies': 'unsupported_capability',
            'TestMessengerClientProfileCRC': 'unsupported_capability',
        })
        for invalid in [[], rows[:-1], rows[1:], rows[:2] + rows[3:], rows + rows[:1],
                        rows[:-1] + self.messenger_rows(True)[-1:],
                        rows[:2] + self.messenger_rows(True)[2:3] + rows[3:]]:
            with self.subTest(rows=invalid):
                self.assertNotEqual(self.run_control(plan=plan, native_log='\n'.join(invalid))[0], 0)
        self.assertNotEqual(self.run_control('native', plan=plan, native_log='\n'.join(rows))[0], 0)

    def test_other_profile_auth_cases_are_bound_to_the_selected_subtests(self):
        profiles = self.frozen('messenger_client_profiles')
        rule, = profiles['contracts'].values()
        self.assertEqual({name: item['subtests'] for name, item in rule['expectations'].items()}, {
            'TestMessengerClientProfileSecure': [''],
            'TestMessengerClientProfileIdleTickets': [''],
            'TestMessengerClientProfileDelayedManagers': [''],
            'TestMessengerClientProfileUnreachableMonitor': [''],
            'TestMessengerClientProfileModeRejection': ['monitors'],
        })
        cases = contracts.expectations({}, ['TestRADOSMutationContracts', 'TestMessengerClientProfileCRC'], 'bridge')
        self.assertEqual(cases['TestRADOSMutationContracts']['subtests'], [''])
        self.assertEqual(cases['TestMessengerClientProfileCRC']['subtests'], ['bridge'])

    def test_image_conflicts_use_real_parent_reachability(self):
        for batch, excluded in [('messenger_client_cohorts', 'TestMessengerClientProfileWithoutKeyTypes'),
                                ('daemon_basics', 'TestAuthCiphersWithoutKeyTypeOption')]:
            plan = self.frozen(batch)
            rule, = plan['contracts'].values()
            self.assertEqual({e['parent'] for e in rule['excluded']}, {excluded})
            self.assertEqual(rule['excluded'][0]['required'], 'quay.io/ceph/ceph:v20.2.3')
            self.assertEqual(rule['excluded'][0]['selected'], ['quay.io/ceph/ceph:v19.2.8'])
            self.assertEqual(set(rule['tests']), set(plan['entries'][0]['tests']) - {excluded})
            self.assertTrue(rule['tests'])
            if batch == 'messenger_client_cohorts':
                log = '\n'.join(self.messenger_rows(True)[:-1])
                code, result, calls = self.run_control(plan=plan, native_log=log)
                self.assertEqual((code, result['classification']), (0, 'completed_with_differences'))
                self.assertEqual(result['entries'][0]['tests'], rule['tests'])
                self.assertIn(','.join(rule['tests']), self.arguments[0])
                self.assertIn('--sample', self.arguments[0])
                self.assertEqual(calls.count('native'), 1)
                self.assertFalse(sample.counter_projection([result])['counters'])
                self.assertNotEqual(self.run_control('native', plan=plan)[0], 0)
                self.assertNotEqual(self.run_control(plan=plan, cleanup_pass=False, native_log=log)[0], 0)
                rule['excluded'][0]['required'] = 'other'
                with self.assertRaises(ValueError):
                    contracts.verify_exclusions(plan)

    def test_an_aggregate_cell_excludes_a_parent_that_needs_the_essential_role_image(self):
        parent = 'TestDashboardEssentialMGRRefused'
        roles = self.frozen('mgr_dashboard', '20.2.6', 'pruned', 'bridge')
        self.assertEqual(roles['images']['layout'], 'roles')
        rule, = roles['contracts'].values()
        self.assertNotIn('role_image_required', {e['reason'] for e in rule['excluded']})
        self.assertIn(parent, rule['tests'])
        for release, source in (('19.2.3', 'pruned'), ('20.2.6', 'upstream'), ('20.2.0', 'upstream')):
            with self.subTest(release=release, source=source):
                plan = self.frozen('mgr_dashboard', release, source, 'bridge')
                self.assertEqual(plan['images']['layout'], 'aggregate')
                rule, = plan['contracts'].values()
                self.assertIn((parent, 'role_image_required'), [(e['parent'], e['reason']) for e in rule['excluded']])
                self.assertNotIn(parent, rule['tests'])
                contracts.verify_exclusions(plan)
        self.assertEqual([e['parent'] for e in rule['excluded']], [parent])
        self.assertEqual(rule['tests'], sorted(set(plan['entries'][0]['tests']) - {parent}))
        # The exclusion is a recorded difference, never a pass of the refusal.
        code, result, calls = self.run_control(plan=plan)
        self.assertEqual((code, result['classification']), (0, 'completed_with_differences'))
        self.assertEqual(result['exclusions'][0]['parent'], parent)
        self.assertNotIn(parent, result['entries'][0]['tests'])
        self.assertFalse(sample.counter_projection([result])['counters'])

    def test_a_batch_is_not_run_on_patches_that_cannot_meet_its_premise(self):
        for batch, network in (('clock_offset', None), ('multicluster_topology_cephfs_backup', None),
                               ('cephfs_mirror_path_fault', 'bridge')):
            quincy = ('17.2.0', '17.2.7') if batch == 'clock_offset' else ('17.2.0', '17.2.8')
            for release in quincy + ('18.2.0', '18.2.1', '18.2.2'):
                for source in sample.SOURCES:
                    with self.subTest(batch=batch, release=release, source=source):
                        plan = self.frozen(batch, release, source, network)
                        rule, = plan['contracts'].values()
                        self.assertEqual({e['reason'] for e in rule['excluded']}, {'release_unsupported'})
                        self.assertEqual([e['parent'] for e in rule['excluded']], plan['entries'][0]['tests'])
                        self.assertEqual(list(contracts.eligible(plan)), [])
                        contracts.verify_exclusions(plan)
            eligible = ('17.2.8',) if batch == 'clock_offset' else ()
            for release in eligible + ('18.2.4', '19.2.0'):
                with self.subTest(batch=batch, release=release):
                    plan = self.frozen(batch, release, network=network)
                    self.assertEqual(len(list(contracts.eligible(plan))), 1)

    def test_a_parent_is_not_run_on_patches_that_cannot_meet_its_premise(self):
        # The limited parents of one batch are excluded together.
        for parents, last, first in (
                (['TestCephFSMultiActiveStandbyFailoverAndFilesystems'], '18.2.2', '18.2.4'),
                (['TestCephFSRemovalKeepsSurvivorAffinity', 'TestCephFSRemovalWithDeadSurvivor'], '18.2.2', '18.2.4'),
                (['TestCephFSClientMetrics'], '18.2.2', '18.2.4'),
                (['TestRGWWebIdentity'], '18.2.7', '18.2.8')):
            parent = parents[0]
            batch = next(e['profile']['batch'] for e in sample.candidates(self.catalog).values() if parent in e['tests'])
            for release, limited in (('17.2.0', True), ('17.2.8', True), ('18.2.0', True), (last, True), (first, False)):
                with self.subTest(parent=parent, release=release):
                    plan = self.frozen(batch, release, parent=parent)
                    excluded = [e for rule in plan['contracts'].values() for e in rule['excluded']
                                if e['reason'] == 'release_unsupported']
                    self.assertEqual(sorted(e['parent'] for e in excluded), parents if limited else [])
                    contracts.verify_exclusions(plan)
                    # The siblings in its batch still run.
                    self.assertEqual(len(list(contracts.eligible(plan))), 1)

    def test_no_eligible_work_has_no_native_credit_and_no_pulls(self):
        plan = self.frozen('cephfs_authorization_isolation', '19.2.3', 'pruned')
        code, result, calls = self.run_control(plan=plan)
        self.assertEqual((code, calls, result['classification']), (0, [], 'no_eligible_work'))
        self.assertFalse(result['advances'])
        self.assertEqual(result['exclusions'][0]['parent'], 'TestCephFSAuthorizationIsolation')
        matched = self.frozen('cephfs_authorization_isolation', '19.2.2', 'pruned')
        self.assertEqual(len(list(contracts.eligible(matched))), 1)
        plan['mode'] = 'targeted'
        with self.assertRaises(ValueError):
            contracts.validate(plan)

    def test_only_structured_capability_evidence_after_native_pass_counts(self):
        plan = self.frozen('daemon_basics')
        parent = 'TestAuthCiphersAndTicketLifetimes'
        row = json.dumps({'parent': parent, 'capability': contracts.KEY_TYPE, 'supported': False})
        code, result, _ = self.run_control(plan=plan, native_log=row)
        record, = result['entries']
        self.assertEqual((code, record['classification']), (0, 'characterized'))
        self.assertEqual(record['observations'], {parent: 'unsupported_capability'})
        for log in ('unsupported', row + '\n' + row, row.replace('false', '0')):
            self.assertNotEqual(self.run_control(plan=plan, native_log=log)[0], 0)
        self.assertNotEqual(self.run_control('native', plan=plan, native_log=row)[0], 0)

    def test_schedule_match_is_bound_to_build_and_all_controls(self):
        for version, (build, empty) in contracts.SCHEDULE_BUILDS.items():
            rule = contracts.expectations({'release': version}, [contracts.SCHEDULE])[contracts.SCHEDULE]
            identity = 'ceph version ' + version + ' (' + build + ') squid (stable)'
            cases = {name: {'exit_code': empty if 'empty-invalid' in name else
                            22 if 'present-invalid' in name else 0} for name in executor.SCHEDULE_CASES}
            self.assertEqual(contracts.schedule_verdict(rule, cases, identity, identity),
                             'known_defect' if empty == 0 else 'matched_refusal')
            self.assertEqual(contracts.schedule_verdict(rule, cases, identity, 'other'), 'build_mismatch')
            for name in cases:
                wrong = cases | {name: {'exit_code': 13}}
                self.assertEqual(contracts.schedule_verdict(rule, wrong, identity, identity), 'unexpected_behavior')

    def test_a_passing_schedule_entry_without_a_build_rule_stays_passed(self):
        # observed records that no rule exists for the build; it compares
        # nothing, so it is neither a characterization nor a difference.
        plan = self.frozen('discovery_schedule', '20.2.5')
        rule, = plan['contracts'].values()
        self.assertEqual(rule['expectations'], {contracts.SCHEDULE: {'operation': 'rbd_schedule_remove'}})
        identity = 'ceph version 20.2.5 (' + '0' * 40 + ') tentacle (stable)'
        log = '\n'.join(json.dumps({'case': c, 'code': 22 if 'invalid' in c else 0,
                                    'out': identity if c == 'version' else '[]'})
                        for c in sorted(executor.SCHEDULE_CASES))
        code, result, _ = self.run_control(plan=plan, native_log=log, native_build=identity)
        record, = result['entries']
        self.assertEqual((code, result['classification']), (0, 'passed'))
        self.assertEqual(record['classification'], 'passed')
        self.assertEqual(record['observations'], {contracts.SCHEDULE: 'observed'})
        # A matched rule on its own build is still a characterization.
        matched = self.frozen('discovery_schedule', '19.2.3')
        identity = 'ceph version 19.2.3 (' + contracts.SCHEDULE_BUILDS['19.2.3'][0] + ') squid (stable)'
        log = log.replace('20.2.5 (' + '0' * 40 + ') tentacle', '19.2.3 (' + contracts.SCHEDULE_BUILDS['19.2.3'][0] + ') squid')
        code, result, _ = self.run_control(plan=matched, native_log=log, native_build=identity)
        self.assertEqual((code, result['classification']), (0, 'completed_with_differences'))
        self.assertEqual(result['entries'][0]['observations'], {contracts.SCHEDULE: 'matched_refusal'})

    def test_cpu_baseline_requires_actual_loader_evidence(self):
        for text, want in [('x86-64-v3 (supported, searched)', True), ('x86-64-v2 (supported, searched)', False)]:
            result = mock.Mock(returncode=0, stdout=text)
            self.assertEqual(executor.cpu_eligible({'amd64':'x86-64-v3'}, 'amd64', lambda argv: result), want)

    def test_owned_command_timeout_is_not_a_success(self):
        with tempfile.TemporaryDirectory() as directory:
            result = executor.command([sys.executable, '-c', 'import time; time.sleep(30)'], Path(directory)/'log', 0.02)
        self.assertTrue(result['timed_out'])
        self.assertFalse(result['passed'])


def started(entry, seconds=None, native_started=True):
    record = {'id': entry['id'], 'native_started': native_started, 'phases': {}}
    if seconds is not None:
        record['phases']['native'] = {'elapsed_seconds': seconds}
    return record


class HybridDrawTests(unittest.TestCase):
    """The draw's arithmetic on plain counters; no Ceph or Docker."""

    def test_split_keeps_three_random_to_two_balancing(self):
        self.assertEqual([sample.split(n) for n in range(1, 11)],
                         [(1, 0), (1, 1), (2, 1), (2, 2), (3, 2), (4, 2), (4, 3), (5, 3), (5, 4), (6, 4)])

    def test_anchor_selects_its_whole_group_only_once(self):
        counters = {'high': 1000, 'low': 0, 'middle': 2, 'other': 3}
        by_key = {'high': 0, 'low': 0, 'middle': 1, 'other': 1}
        firsts = set()
        for seed in range(50):
            order = list(sample.group_order(random.Random(seed), by_key, counters, 'random'))
            self.assertEqual(order, list(sample.group_order(random.Random(seed), by_key, counters, 'random')))
            self.assertEqual(sorted(i for _, i in order), [0, 1])
            firsts.add(order[0][0])
            self.assertEqual(list(sample.group_order(random.Random(seed), by_key, counters, 'balancing')),
                             [('low', 0), ('middle', 1)])
        self.assertEqual(firsts, set(counters))

    def test_shuffled_schedule_and_random_ties(self):
        firsts, positions = set(), set()
        for seed in range(50):
            rng = random.Random(seed)
            schedule = sample.group_schedule(rng)
            self.assertEqual((schedule.count('random'), schedule.count('balancing')), sample.split(sample.CHUNKS))
            positions.add(schedule.index('balancing'))
            firsts.add(next(sample.group_order(rng, {'a': 0, 'b': 1}, {'a': 2, 'b': 2}, 'balancing'))[0])
        self.assertEqual(firsts, {'a', 'b'})
        self.assertIn(0, positions)
        self.assertGreater(len(positions), 1)

    def test_new_candidates_start_at_the_active_minimum(self):
        rows = {'old': {'attempts': 7, 'baseline': 0}, 'older': {'attempts': 1, 'baseline': 3},
                'gone': {'attempts': 1, 'baseline': 0}}
        counters, baseline, initialized = sample.initialize(['old', 'older', 'new1', 'new2'], rows)
        # gone is not a current candidate, so its count is not the minimum.
        self.assertEqual(baseline, 4)
        self.assertEqual(counters, {'old': 7, 'older': 4, 'new1': 4, 'new2': 4})
        self.assertEqual(initialized, ['new1', 'new2'])
        self.assertEqual(sample.initialize(['a', 'b'], {}), ({'a': 0, 'b': 0}, 0, ['a', 'b']))
    def test_costs_follow_observations_and_native_bounds(self):
        bound = {'native_seconds': 1200}
        # An unobserved candidate costs the upper decile (nearest rank) of
        # the observed means, not their median, and nothing more than its
        # native bound; with no observation at all, the measured fallback.
        seen = {f'seen{n}': bound for n in range(1, 11)}
        rows = {f'seen{n}': {'attempts': n, 'timed_attempts': n, 'native_seconds': 100 * n * n}
                for n in range(1, 11)}
        mixed = sample.expected_seconds({**seen, 'new': bound, 'short': {'native_seconds': 60}}, rows)
        self.assertEqual(mixed, {**{f'seen{n}': 100 * n for n in range(1, 11)}, 'new': 900, 'short': 60})
        self.assertEqual(sample.expected_seconds({'seen1': bound, 'new': bound}, rows)['new'], 100)
        self.assertEqual(sample.expected_seconds({'a': bound}, {}), {'a': sample.FALLBACK_NATIVE_SECONDS})

    def test_unobserved_profiles_of_one_draw_are_not_packed_together(self):
        # The timing snapshot that the scheduled Periodic run 50279290153
        # attempt 1 planned from. Its chunk 0 packed four multicluster
        # profiles without timing observations into one group, each charged
        # the 201.134-second median: estimated 3273 seconds, after 5155
        # seconds two entries of the last cell stayed unstarted.
        data = json.loads((Path(__file__).resolve().parent / 'testdata' / 'periodic_selection'
                           / 'run-50279290153-1-timings.json').read_text())
        items = {key: {'profile': {'batch': row['batch'], 'requires_ceph': row['requires_ceph']},
                       'native_seconds': row['native_seconds']} for key, row in data['candidates'].items()}
        recent = data['recent_seconds']
        rows = {key: {'timed_attempts': 1, 'native_seconds': value} for key, value in recent.items()}
        costs = sample.expected_seconds(items, rows)
        unobserved = data['unobserved_group']
        self.assertEqual(len(unobserved), 4)
        self.assertTrue(set(unobserved) <= set(items) - set(recent))
        # Measured profiles keep their own estimates.
        self.assertEqual({k: costs[k] for k in recent},
                         {k: round(min(v, items[k]['native_seconds']), 3) for k, v in recent.items()})
        reserve = data['patch_reserve_seconds']
        groups = sample.pack_groups(items, costs, reserve)
        self.assertEqual(sorted(k for group in groups for k in group), sorted(items))
        capacity = (sample.BUDGET_SECONDS - sample.HEADROOM_SECONDS
                    - sample.CELLS * sample.CELL_OVERHEAD_SECONDS - reserve)
        for key in unobserved:
            group = next(group for group in groups if key in group)
            self.assertEqual(set(group) & set(unobserved), {key})
            # Each stays drawable: its group fits the three cells with the
            # widest patch reserve.
            charge = sum((costs[k] + sample.ENTRY_OVERHEAD_SECONDS)
                         * (1 if sample.once_per_draw(items[k]) else sample.CELLS) for k in group)
            self.assertLessEqual(charge, capacity)
        # The upper decile of the 137 observed means.
        self.assertEqual({costs[k] for k in unobserved}, {469.833})


class CounterTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.catalog = tags.load_catalog()
        cls.items = sample.candidates(cls.catalog)

    def receipt(self, entries, records, mode='sample', execution='1-1', release='20.2.4', source='pruned', **plan):
        row = history('cell', mode=mode, source=source)
        row.update(execution=execution, release=release, entries=records,
                   plan={'entries': entries, **plan})
        row['receipt_sha256'] = sample.digest({k: v for k, v in row.items() if k != 'receipt_sha256'})
        return row

    def test_only_started_whole_profile_draws_count(self):
        a, b, c = list(self.items.values())[:3]
        receipts = [
            self.receipt([a, b, c], [started(a, 30), started(b, None), started(c, native_started=False)]),
            # A failed or timed-out native attempt still started.
            self.receipt([a], [dict(started(a, 50), classification='native-test-failure')], execution='2-1'),
            # A directed characterization, a targeted reproduction and a
            # parent-only discovery cell of the earlier schema add nothing.
            self.receipt([a], [started(a, 5)], execution='3-1', directed=[a['id']]),
            self.receipt([a], [started(a, 5)], mode='targeted', execution='4-1'),
            self.receipt([a], [started(a, 5)], mode='discovery', execution='5-1'),
            'not a receipt', {'mode': 'sample', 'entries': [{'id': 'x', 'native_started': True}], 'plan': {}},
        ]
        counters = sample.validate_counters(sample.counter_projection(receipts))['counters']
        key = sample.selection_key
        self.assertEqual(counters, {
            key(a): {'attempts': 2, 'baseline': 0, 'timed_attempts': 2, 'native_seconds': 80},
            key(b): {'attempts': 1, 'baseline': 0, 'timed_attempts': 0, 'native_seconds': 0}})

    def test_review_timeout_observation_is_capped_after_averaging(self):
        key = next(k for k, e in self.items.items() if e['native_seconds'] == 1200)
        item = self.items[key]
        receipts = [self.receipt([item], [started(item, 1230.01)])]
        projection = sample.counter_projection(receipts)
        self.assertEqual(sample.group_inputs(self.catalog, projection)[1][key], 1200)
        receipts.append(self.receipt([item], [started(item, 100)], execution='2-1'))
        projection = sample.counter_projection(receipts)
        self.assertEqual(sample.group_inputs(self.catalog, projection)[1][key], 665.005)

    def test_review_directed_time_belongs_to_exact_cell_without_a_counter(self):
        item = sample.patch_entries(self.catalog, '19.2.7')[0]
        key = sample.selection_key(item)
        receipt = self.receipt([item], [started(item, 243.57)], release='19.2.7',
                               source='upstream', directed=[item['id']])
        projection = sample.counter_projection([receipt])
        self.assertEqual(projection['counters'], {})
        self.assertEqual(projection['recent_seconds'], {})
        cells = [('19.2.7', 'upstream'), ('19.2.7', 'pruned'), ('19.2.6', 'upstream')]
        other = next(k for k, e in self.items.items() if k != key and not sample.optional_roles(e)
                     and not sample.once_per_draw(e) and e['native_seconds'] >= 185)
        with mock.patch.object(sample, 'read_counters', return_value=('read', projection)), \
                mock.patch.object(sample, 'draw_cells', return_value=cells), \
                mock.patch.object(sample, 'pack_groups', return_value=[[other], [key]]), \
                mock.patch.object(sample, 'group_order', side_effect=[[(other, 0)], [(key, 1)]]):
            extra = sample.sample_plan(self.catalog, SHA, 'sample', NOW, seed='extra')
            overlap = sample.sample_plan(self.catalog, SHA, 'sample', NOW, seed='overlap')
        self.assertEqual(extra['selection']['estimated_seconds'], 3 * 120 + 6 * 40 + 5 * 185 + 243.57)
        self.assertEqual(overlap['selection']['estimated_seconds'], 3 * (120 + 40) + 2 * 185 + 243.57)
        run = overlap['runs'][0]
        self.assertEqual(run['entries'], [item])
        counted = self.receipt(run['entries'], [started(item, 250)], directed=run.get('directed', []))
        self.assertEqual(sample.counter_projection([counted])['counters'][key]['attempts'], 1)
        self.assertEqual(sample.group_inputs(self.catalog, projection)[2], 3 * (243.57 + 40))

    def test_review_overlap_can_put_a_group_over_budget(self):
        cells = [('20.2.5', 'pruned'), ('19.2.7', 'upstream'), ('19.2.2', 'upstream')]
        rgw = sample.patch_entries(self.catalog, '19.2.7')[0]
        discovery = sample.patch_entries(self.catalog, '19.2.2')[0]
        key = sample.selection_key(rgw)
        rows = {k: {'baseline': int(k != key), 'attempts': 1, 'timed_attempts': 1,
                    'native_seconds': 1150 if k == key else 60} for k in self.items}
        exact = {'19.2.7/upstream/' + rgw['id']: 1180, '19.2.2/upstream/' + discovery['id']: 200}
        projection = {'counters': rows, 'directed_seconds': exact}
        with mock.patch.object(sample, 'read_counters', return_value=('read', projection)), \
                mock.patch.object(sample, 'draw_cells', return_value=cells):
            def draw():
                return sample.sample_plan(self.catalog, SHA, 'sample', NOW, seed='boundary',
                                          component='balancing')['selection']
            # 360 cell setup + 160 execution overhead + 2*1150 + 1180 + 200.
            at_limit = draw()
            self.assertEqual(at_limit['anchor'], key)
            self.assertEqual(at_limit['estimated_seconds'], 4200)
            exact['19.2.7/upstream/' + rgw['id']] = 1200
            self.assertNotIn(key, draw()['group'])

    def test_review_excluded_anchor_does_not_consume_its_group(self):
        mgr = next(k for k, e in self.items.items() if sample.optional_roles(e))
        a, b = [k for k, e in self.items.items() if not sample.optional_roles(e)
                and not sample.once_per_draw(e)][:2]
        groups = [[mgr, a], [b]]
        rows = {k: {'attempts': 0, 'baseline': n, 'timed_attempts': 0, 'native_seconds': 0}
                for n, k in enumerate([mgr, b, a])}
        cells = [('20.2.5', 'upstream'), ('21.2.0', 'upstream'), ('19.2.4', 'upstream')]
        with mock.patch.object(sample, 'candidates', return_value={k: self.items[k] for k in rows}), \
                mock.patch.object(sample, 'read_counters', return_value=('read', {'counters': rows})), \
                mock.patch.object(sample, 'draw_cells', return_value=cells), \
                mock.patch.object(sample, 'pack_groups', return_value=groups):
            def pick():
                return sample.sample_plan(self.catalog, SHA, 'sample', NOW, seed='mgr',
                                          component='balancing')['selection']['anchor']
            self.assertEqual(pick(), b)
            rows[b]['baseline'] = 3
            self.assertEqual(pick(), a)
            groups[:] = [[mgr], [a, b]]
            self.assertEqual(pick(), a)

    def test_collection_is_idempotent_and_keeps_concurrent_runs(self):
        a, b = list(self.items.values())[:2]
        first = self.receipt([a], [started(a, 10)], execution='10-1')
        second = self.receipt([b], [started(b, 20)], execution='11-1', release='21.2.0', source='upstream')
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name, receipt in (('one', first), ('two', second)):
                sample.write(root / name / 'periodic-run.json', receipt)
            # Two history jobs: each starts from the branch it fetched. The
            # second lost the push race, fetched the first's result and
            # recomputes the counters from both runs' stored receipts.
            scenario_history.collect(root / 'history', root / 'one')
            scenario_history.collect(root / 'history', root / 'one')
            scenario_history.collect(root / 'history', root / 'two')
            scenario_history.collect(root / 'history', root / 'two')
            saved = json.loads((root / 'history' / scenario_history.PERIODIC_COUNTERS).read_text())
            names = sorted(p.name for p in (root / 'history/periodic').iterdir())
            index = json.loads((root / 'history' / scenario_history.PERIODIC_GROUPS).read_text())
        self.assertEqual(sorted(k for group in index['groups'] for k in group), sorted(self.items))
        self.assertEqual(saved['counters'], {
            sample.selection_key(a): {'attempts': 1, 'baseline': 0, 'timed_attempts': 1, 'native_seconds': 10},
            sample.selection_key(b): {'attempts': 1, 'baseline': 0, 'timed_attempts': 1, 'native_seconds': 20}})
        self.assertEqual(names, ['10-1-20.2.4-pruned.json', '11-1-21.2.0-upstream.json', 'counters.json', 'groups.json'])

    def test_history_groups_are_reused_and_catalogue_drift_rebuilds_once(self):
        key = next(iter(self.items))
        receipts = [self.receipt([self.items[key]], [started(self.items[key], seconds)], execution=f'{n}-1')
                    for n, seconds in enumerate([900, 10, 20, 30, 40, 50], 1)]
        projection = sample.counter_projection(reversed(receipts))
        self.assertEqual(projection['recent_seconds'][key], 30)
        index = sample.group_projection(*sample.group_inputs(self.catalog, projection))
        groups = index['groups']
        self.assertEqual(sorted(k for group in groups for k in group), sorted(self.items))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'counters.json'
            def firing():
                sample.write(path, projection)
                sample.write(path.with_name('groups.json'), index)
                with mock.patch.object(contracts, 'analyze', return_value=[]):
                    return sample.chunked_plan(self.catalog, SHA, 'sample', NOW, seed='groups',
                                               counters_path=path, counters_status='read')
            with mock.patch.object(sample, 'pack_groups', side_effect=AssertionError('repacked saved groups')):
                for bundle in firing()['chunks']:
                    selection = bundle['selection']
                    self.assertEqual(selection['group_source'], 'history')
                    self.assertIn(selection['group'], groups)
                    self.assertIn(selection['anchor'], selection['group'])
                    self.assertCountEqual(selection['group'], [d['key'] for d in selection['drawn']])
            for change in ('missing', 'duplicate', 'stale', 'reversed'):
                index = sample.group_projection(*sample.group_inputs(self.catalog, projection))
                index['groups'] = copy.deepcopy(groups)
                if change == 'missing':
                    index['groups'][0].pop()
                elif change == 'duplicate':
                    index['groups'][0].append(key)
                elif change == 'reversed':
                    index['by_key'][key] = -1
                else:
                    index['inputs_sha256'] = 'old catalogue'
                with mock.patch.object(sample, 'pack_groups', wraps=sample.pack_groups) as pack:
                    self.assertTrue(all(b['selection']['group_source'] == 'rebuilt' for b in firing()['chunks']))
                    pack.assert_called_once()

    def test_chunks_of_one_firing_keep_their_receipts_apart(self):
        # Two chunks of one run attempt that drew the same cell.
        a, b = list(self.items.values())[:2]
        def chunked(entry, seconds, chunk):
            row = self.receipt([entry], [started(entry, seconds)], execution='12-1')
            row['chunk'] = chunk
            row['receipt_sha256'] = sample.digest({k: v for k, v in row.items() if k != 'receipt_sha256'})
            return row
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sample.write(root / 'rows/0/periodic-run.json', chunked(a, 10, 0))
            sample.write(root / 'rows/1/periodic-run.json', chunked(b, 20, 1))
            scenario_history.collect(root / 'history', root / 'rows')
            names = sorted(p.name for p in (root / 'history/periodic').iterdir())
            saved = json.loads((root / 'history' / scenario_history.PERIODIC_COUNTERS).read_text())
            for bad in ('../x', -1, sample.CHUNKS, True):
                with self.assertRaises(ValueError):
                    sample.validate_receipt(chunked(a, 10, bad))
        self.assertEqual(names, ['12-1-c0-20.2.4-pruned.json', '12-1-c1-20.2.4-pruned.json', 'counters.json', 'groups.json'])
        self.assertEqual({key: row['attempts'] for key, row in saved['counters'].items()},
                         {sample.selection_key(a): 1, sample.selection_key(b): 1})

    def test_a_new_candidate_keeps_its_starting_counter_across_draws(self):
        # Draw, start, collect, recompute, draw again: a candidate introduced
        # next to one with 100 starts must not drop to 1 after its first run.
        keys = list(self.items)
        old, new = keys[0], keys[1]
        others = {k: {'attempts': 100, 'baseline': 0, 'timed_attempts': 0, 'native_seconds': 0} for k in keys[2:]}
        receipts = []
        rows = {old: {'attempts': 100, 'baseline': 0, 'timed_attempts': 0, 'native_seconds': 0}, **others}
        with tempfile.TemporaryDirectory() as directory:
            counters = Path(directory) / 'counters.json'
            for draw in range(1, 4):
                sample.write(counters, {'schema': sample.COUNTER_SCHEMA, 'counters': rows})
                bundle = None
                for seed in range(400):
                    candidate = sample.sample_plan(self.catalog, SHA, 'sample', NOW, seed=f'{draw}-{seed}',
                                                   counters_path=counters, counters_status='read')
                    plans = [p for p in candidate['runs']
                             if any(sample.selection_key(e) == new for e in p['entries'])]
                    if plans:
                        bundle = candidate
                        break
                self.assertIsNotNone(bundle, 'no draw took the new candidate')
                sample.validate_bundle(bundle, self.catalog)
                self.assertEqual(bundle['selection']['snapshot'][new], 100 + draw - 1)
                plan = plans[0]
                if draw == 1:
                    self.assertEqual(plan['initialized'], {new: 100})
                else:
                    self.assertNotIn('initialized', plan)
                entry = next(e for e in plan['entries'] if sample.selection_key(e) == new)
                receipts.append(self.receipt(plan['entries'], [started(entry, 10)], execution=f'{draw + 1}-1',
                                             initialized=plan.get('initialized', {})))
                rows = {**others, old: rows[old],
                        **sample.counter_projection(reversed(receipts))['counters']}
        self.assertEqual(rows[new], {'attempts': 3, 'baseline': 100, 'timed_attempts': 3, 'native_seconds': 30})
        # A plan cannot claim a starting counter for an entry it did not draw.
        plan = dict(plans[0], initialized={'not-drawn@host': 1})
        plan['plan_sha256'] = sample.digest({k: v for k, v in plan.items() if k != 'plan_sha256'})
        with self.assertRaises(ValueError):
            sample.validate_plan(plan, self.catalog)

    def test_counter_problems_never_fail_planning(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            stale = {'schema': sample.COUNTER_SCHEMA, 'counters': {
                'deleted-profile@host': {'attempts': 99, 'baseline': 0, 'timed_attempts': 1, 'native_seconds': 3},
                next(iter(self.items)): {'attempts': 5, 'baseline': 0, 'timed_attempts': 5, 'native_seconds': 500}}}
            documents = {'stale': json.dumps(stale), 'garbage': '{"schema": 1', 'wrong': json.dumps({'schema': 'x'}),
                         'negative': json.dumps({'schema': sample.COUNTER_SCHEMA,
                                                 'counters': {'a': {'attempts': -1, 'baseline': 0, 'timed_attempts': 0, 'native_seconds': 0}}}),
                         'no-baseline': json.dumps({'schema': sample.COUNTER_SCHEMA,
                                                    'counters': {'a': {'attempts': 1, 'timed_attempts': 0, 'native_seconds': 0}}})}
            for name, text in documents.items():
                (root / name).write_text(text)
            outcomes = {}
            for name in documents:
                bundle = sample.sample_plan(self.catalog, SHA, 'sample', NOW, seed='drift',
                                            counters_path=root / name, counters_status='read')
                sample.validate_bundle(bundle, self.catalog)
                outcomes[name] = bundle['selection']
            for status in ('absent', 'unavailable'):
                bundle = sample.sample_plan(self.catalog, SHA, 'sample', NOW, seed='drift', counters_status=status)
                sample.validate_bundle(bundle, self.catalog)
                outcomes[status] = bundle['selection']
        self.assertEqual(outcomes['stale']['counters'], 'read')
        # A deleted key is ignored and cannot be drawn; current candidates
        # without a row start at the minimum of those that have one.
        self.assertNotIn('deleted-profile@host', outcomes['stale']['snapshot'])
        self.assertEqual(outcomes['stale']['baseline'], 5)
        self.assertEqual(set(outcomes['stale']['snapshot'].values()), {5})
        for name in ('garbage', 'wrong', 'negative', 'no-baseline'):
            self.assertEqual(outcomes[name]['counters'], 'invalid')
            self.assertFalse(outcomes[name]['balancing_applied'])
        self.assertTrue(outcomes['absent']['balancing_applied'])
        self.assertFalse(outcomes['unavailable']['balancing_applied'])
        with self.assertRaises(ValueError):
            sample.read_counters(None, 'guessed')


class ImageSourceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.catalog = tags.load_catalog()
        cls.bundles = [sample.sample_plan(cls.catalog, SHA, 'sample', NOW, seed='source-' + str(n)) for n in range(60)]

    def test_both_sources_are_drawn_for_supported_and_historical_releases(self):
        cells = {(p['release'], p['source']) for b in self.bundles for p in b['runs']}
        supported = [(r, s) for r, s in cells if r in sample.images.RELEASES]
        historical = [(r, s) for r, s in cells if r not in sample.images.RELEASES]
        self.assertEqual({s for _, s in supported}, set(sample.SOURCES))
        self.assertEqual({s for _, s in historical}, set(sample.SOURCES))
        # Quay is a candidate for releases that also have GHCR images.
        both = {r for r, s in cells if s == 'upstream'} & {r for r, s in cells if s == 'pruned'}
        self.assertTrue(both)
        for plan in (p for b in self.bundles for p in b['runs'] if p['source'] == 'upstream'):
            self.assertEqual(plan['images']['reference'], 'quay.io/ceph/ceph:v' + plan['release'])
            self.assertEqual(plan['images']['layout'], 'aggregate')

    def test_validation_rejects_a_changed_source_or_reference(self):
        plan = next(p for b in self.bundles for p in b['runs']
                    if p['source'] == 'upstream' and p['release'] in sample.images.RELEASES)
        sample.validate_plan(plan, self.catalog)
        for change in ('source', 'images source', 'reference', 'both sources'):
            bad = copy.deepcopy(plan)
            if change == 'source':
                bad['source'] = 'pruned'
            elif change == 'images source':
                bad['images']['source'] = 'pruned'
            elif change == 'reference':
                bad['images']['reference'] = sample.images.role_tag('official', plan['release'], 'all')
            else:
                bad['source'] = bad['images']['source'] = 'pruned'
            bad['plan_sha256'] = sample.digest({k: v for k, v in bad.items() if k != 'plan_sha256'})
            with self.subTest(change=change), self.assertRaises(ValueError):
                sample.validate_plan(bad, self.catalog)

    def test_targeted_replay_keeps_the_upstream_image_and_cells_stay_apart(self):
        item = next(e for e in sample.candidates(self.catalog).values()
                    if e['profile']['requires_ceph'] and not sample.optional_roles(e))
        runs = []
        for source in sample.SOURCES:
            bundle = sample.sample_plan(self.catalog, SHA, 'targeted', NOW, release='20.2.6',
                                        profiles=item['profile']['id'], source=source)
            sample.validate_bundle(bundle, self.catalog)
            runs.append(bundle['runs'][0])
        self.assertEqual([r['images']['layout'] for r in runs], ['roles', 'aggregate'])
        self.assertEqual(runs[1]['images']['reference'], 'quay.io/ceph/ceph:v20.2.6')
        self.assertNotEqual(runs[0]['cell'], runs[1]['cell'])
        self.assertEqual([sample.cell_name(r) for r in runs], ['20.2.6-pruned', '20.2.6-upstream'])
        # One bundle may hold both sources of a release: distinct cells.
        both = dict(self.bundles[0], runs=runs, mode='targeted')
        both['plan_sha256'] = sample.digest({k: v for k, v in both.items() if k != 'plan_sha256'})
        sample.validate_bundle(both, self.catalog)
        with self.assertRaises(ValueError):
            sample.sample_plan(self.catalog, SHA, 'targeted', NOW, release='20.2.6',
                               profiles=item['profile']['id'], source='mirror')

    def test_an_aggregate_cell_leaves_out_only_optional_role_entries(self):
        mgr = next(k for k, e in sample.candidates(self.catalog).items() if sample.optional_roles(e))
        plain = [k for k, e in sample.candidates(self.catalog).items()
                 if not sample.optional_roles(e) and e['profile']['requires_ceph']][:3]
        counters = {mgr: 0, **{k: 0 for k in plain}}
        with mock.patch.object(sample, 'pack_groups', return_value=[list(counters)]), \
                mock.patch.object(sample, 'group_order', return_value=[(mgr, 0)]), \
                mock.patch.object(sample, 'draw_cells', return_value=[('20.2.6', 'pruned'), ('20.2.6', 'upstream'), ('19.2.2', 'pruned')]):
            bundle = sample.sample_plan(self.catalog, SHA, 'sample', NOW, seed='mgr')
        sample.validate_bundle(bundle, self.catalog)
        roles, upstream, historical = bundle['runs']
        self.assertIn('mgr-modules', roles['images']['references'])
        for plan in (upstream, historical):
            self.assertEqual(plan['images']['eligibility'], 'available')
            self.assertEqual([i['roles'] for i in plan['ineligible']], [['mgr-modules']])
            self.assertEqual(len([e for e in plan['entries'] if e['id'] not in plan.get('directed', [])]), len(plain))
            tampered = copy.deepcopy(plan)
            tampered['ineligible'][0]['roles'] = []
            tampered['plan_sha256'] = sample.digest({k: v for k, v in tampered.items() if k != 'plan_sha256'})
            with self.assertRaises(ValueError):
                sample.validate_plan(tampered, self.catalog)
        # A missing upstream artifact stays a visible outcome: the executor
        # refuses it before any pull, with no fallback to another source.
        unavailable = copy.deepcopy(upstream)
        unavailable['images'] = {'source': 'upstream', 'layout': 'aggregate', 'eligibility': 'artifact_unavailable',
                                 'cpu_baseline': {}}
        info = mock.Mock(returncode=0, stdout=json.dumps({'OSType': 'linux', 'Architecture': 'x86_64'}))
        with tempfile.TemporaryDirectory() as directory, \
                mock.patch.object(executor, 'read_command', return_value=info), \
                mock.patch.object(executor, 'command') as command, \
                self.assertRaisesRegex(RuntimeError, 'artifact_unavailable: catalogue has no usable image'):
            executor.prepare_images(unavailable, Path(directory) / 'images')
        command.assert_not_called()


if __name__ == '__main__':
    unittest.main()
