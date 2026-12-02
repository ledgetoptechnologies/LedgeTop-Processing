import json
import math
import unittest

from processing import gcp_roles
from processing.gcp_roles import RoleError

IMAGES = {'a.jpg': (4000, 3000), 'b.jpg': (4000, 3000), 'c.jpg': (4000, 3000)}


def point(pid, role, x, marks=('a.jpg', 'b.jpg')):
    return {'id': pid, 'role': role, 'x': x, 'y': 4000000.5, 'z': 250.25,
            'marks': [{'image': name, 'px': 100.0 + i, 'py': 200.0} for i, name in enumerate(marks)]}


def roster(*points):
    return {'crs': 'WGS84 UTM 15N', 'points': list(points)}


def frozen(*points):
    return gcp_roles.freeze(roster(*points), IMAGES)


def stats_row(engine_id, role, error):
    return {'id': engine_id, 'role': role, 'coordinates': [0, 0, 0], 'observations': [],
            'error': None if error is None else dict(zip('xyz', error)), 'n_inliers': 2, 'n_total': 2}


def aggregate(errors):
    if not errors:
        return {}
    n = len(errors)
    axes = list(zip(*errors))
    mean = [sum(a) / n for a in axes]
    return {'mean': dict(zip('xyz', mean)),
            'std': dict(zip('xyz', (math.sqrt(sum((v - m) ** 2 for v in a) / n) for a, m in zip(axes, mean)))),
            'error': dict(zip('xyz', (math.sqrt(sum(v * v for v in a) / n) for a in axes))),
            'average_error': sum(math.sqrt(sum(v * v for v in e)) for e in errors) / n}


class FreezeTests(unittest.TestCase):
    def test_roles_sha_is_order_independent_and_role_sensitive(self):
        a = frozen(point('G1', 'control', 500000.0), point('K1', 'checkpoint', 500010.0))
        b = frozen(point('K1', 'checkpoint', 500010.0), point('G1', 'control', 500000.0))
        c = frozen(point('G1', 'control', 500000.0), point('K1', 'control', 500010.0))
        self.assertEqual(a['rolesSha256'], b['rolesSha256'])
        self.assertNotEqual(a['rolesSha256'], c['rolesSha256'])

    def test_rejects_ambiguous_rosters(self):
        bad = [
            roster(point('G1', 'control', 1.0), point('G1', 'checkpoint', 2.0)),       # duplicate id
            roster(point('G1', 'control', 1.0), point('g1', 'checkpoint', 2.0)),       # case-only duplicate
            roster(point('G1', 'control', 1.0), point('G2', 'checkpoint', 1.0)),       # same XYZ
            roster(point('chk-7', 'control', 1.0)),          # ODX would infer checkpoint
            roster(point('G1', 'gcp', 1.0)),                   # untyped role
            roster(point('G1', 'control', float('nan'))),
            roster(point('G1', 'control', True)),
            roster(point('G1', 'control', 1.0, marks=())),     # control must be measurable
            roster(point('G1', 'control', 1.0, marks=('zzz.jpg',))),  # not an admitted image
            roster(point('G1', 'control', 1.0, marks=('a.jpg', 'a.jpg'))),
            roster(point('G 1', 'control', 1.0)),
            {'crs': 'WGS84\nEPSG:4326', 'points': [point('G1', 'control', 1.0)]},
            {'crs': 'WGS84 UTM 15N', 'points': []},
        ]
        for value in bad:
            with self.subTest(value=value), self.assertRaises(RoleError):
                gcp_roles.freeze(value, IMAGES)

    def test_mark_outside_image_is_rejected(self):
        p = point('G1', 'control', 1.0)
        p['marks'][0]['px'] = 4000.0
        with self.assertRaises(RoleError):
            gcp_roles.freeze(roster(p), IMAGES)

    def test_unmeasured_checkpoint_is_admitted(self):
        f = frozen(point('G1', 'control', 1.0), point('K1', 'checkpoint', 2.0, marks=()))
        self.assertEqual([p['id'] for p in f['points']], ['G1', 'K1'])


class EngineInputTests(unittest.TestCase):
    def setUp(self):
        self.f = frozen(point('G1', 'control', 500000.0), point('G2', 'control', 500020.0),
                        point('K1', 'checkpoint', 500010.0), point('K2', 'checkpoint', 500030.0, marks=()))

    def test_fit_list_has_control_rows_only(self):
        text = gcp_roles.fit_gcp_list(self.f).decode('utf-8')
        lines = text.splitlines()
        self.assertEqual(lines[0], 'WGS84 UTM 15N')
        self.assertEqual(len(lines), 1 + 4)  # two control points x two marks
        names = {line.split()[-1] for line in lines[1:]}
        self.assertEqual(names, {'G1', 'G2'})
        self.assertNotIn('K1', text)
        self.assertNotIn('CHK', text)
        cols = lines[1].split()
        self.assertEqual(len(cols), 7)
        self.assertEqual(float(cols[0]), 500000.0)

    def test_fit_list_needs_control(self):
        with self.assertRaises(RoleError):
            gcp_roles.fit_gcp_list(frozen(point('K1', 'checkpoint', 1.0)))

    def test_checkpoint_json_is_role_typed_prefixed_and_normalized(self):
        doc = json.loads(gcp_roles.checkpoint_json(self.f))
        self.assertEqual(doc['crs'], 'WGS84 UTM 15N')
        self.assertEqual([p['id'] for p in doc['points']], ['CHK-K1', 'CHK-K2'])
        self.assertTrue(all(p['role'] == 'checkpoint' for p in doc['points']))
        k1 = doc['points'][0]
        self.assertEqual(k1['position'], {'easting': 500010.0, 'northing': 4000000.5, 'altitude': 250.25})
        # (px + 0.5 - w/2) / max(w, h), mirrors the pinned reader's normalizePixel
        self.assertEqual(k1['observations'][0], {'shot_id': 'a.jpg',
                                                 'projection': [(100.0 + 0.5 - 2000) / 4000, (200.0 + 0.5 - 1500) / 4000]})
        self.assertEqual(doc['points'][1]['observations'], [])

    def test_no_checkpoints_means_no_json(self):
        self.assertIsNone(gcp_roles.checkpoint_json(frozen(point('G1', 'control', 1.0))))

    def test_outputs_are_deterministic(self):
        again = frozen(*reversed([point('G1', 'control', 500000.0), point('G2', 'control', 500020.0),
                                  point('K1', 'checkpoint', 500010.0), point('K2', 'checkpoint', 500030.0, marks=())]))
        self.assertEqual(gcp_roles.fit_gcp_list(again), gcp_roles.fit_gcp_list(self.f))
        self.assertEqual(gcp_roles.checkpoint_json(again), gcp_roles.checkpoint_json(self.f))


class StatsMappingTests(unittest.TestCase):
    def setUp(self):
        self.f = frozen(point('G1', 'control', 1.0), point('G2', 'control', 2.0),
                        point('K1', 'checkpoint', 3.0), point('K2', 'checkpoint', 4.0, marks=()))
        self.g = [(0.01, -0.02, 0.03), (-0.01, 0.0, 0.05)]
        self.k = [(0.1, 0.2, -0.3)]
        self.details = [stats_row('G1', 'gcp', self.g[0]), stats_row('G2', 'gcp', self.g[1]),
                        stats_row('CHK-K1', 'checkpoint', self.k[0]), stats_row('CHK-K2', 'checkpoint', None)]

    def stats(self, details=None, gcp_only=None, cp_only=None):
        return {'gcp_errors': {'details': self.details if details is None else details,
                               'gcp_only': aggregate(self.g) if gcp_only is None else gcp_only,
                               'cp_only': aggregate(self.k) if cp_only is None else cp_only}}

    def test_complete_rows_map_one_to_one_with_null_kept(self):
        result = gcp_roles.map_stats(self.f, self.stats())
        self.assertTrue(result['control']['available'])
        self.assertTrue(result['checkpoint']['available'])
        rows = {r['id']: r for r in result['checkpoint']['rows']}
        self.assertEqual(rows['K1']['error'], {'x': 0.1, 'y': 0.2, 'z': -0.3})
        self.assertIsNone(rows['K2']['error'])
        self.assertEqual(result['checkpoint']['measured'], 1)
        self.assertEqual(result['control']['measured'], 2)

    def test_missing_unexpected_duplicate_or_wrong_role_rows_withhold_only_that_role(self):
        cases = {
            'missing': [d for d in self.details if d['id'] != 'CHK-K2'],
            'duplicate': self.details + [stats_row('CHK-K1', 'checkpoint', self.k[0])],
            'unexpected': self.details + [stats_row('CHK-K9', 'checkpoint', None)],
            'wrong role': self.details[:2] + [stats_row('CHK-K1', 'gcp', self.k[0]), self.details[3]],
            'unprefixed': self.details[:2] + [stats_row('K1', 'checkpoint', self.k[0]), self.details[3]],
            'non-finite': self.details[:2] + [stats_row('CHK-K1', 'checkpoint', (0.1, float('inf'), 0))],
        }
        for name, details in cases.items():
            with self.subTest(name):
                result = gcp_roles.map_stats(self.f, self.stats(details))
                self.assertFalse(result['checkpoint']['available'])
                if name != 'wrong role':
                    self.assertTrue(result['control']['available'])
                # Individually valid rows stay visible.
                self.assertIn('G1', [r['id'] for r in result['control']['rows']])

    def test_malformed_row_withholds_both_roles(self):
        result = gcp_roles.map_stats(self.f, self.stats(self.details + [{'id': 'X'}]))
        self.assertFalse(result['control']['available'])
        self.assertFalse(result['checkpoint']['available'])

    def test_aggregates_only_corroborate_measured_subset(self):
        wrong = aggregate(self.k)
        wrong['error']['z'] += 0.01
        result = gcp_roles.map_stats(self.f, self.stats(cp_only=wrong))
        self.assertFalse(result['checkpoint']['available'])
        self.assertTrue(result['control']['available'])
        # Aggregates that include the unmeasured point as zero must not corroborate.
        padded = aggregate(self.k + [(0.0, 0.0, 0.0)])
        self.assertFalse(gcp_roles.map_stats(self.f, self.stats(cp_only=padded))['checkpoint']['available'])

    def test_empty_measured_subset_has_no_aggregate(self):
        f = frozen(point('G1', 'control', 1.0), point('K2', 'checkpoint', 4.0, marks=()))
        stats = {'gcp_errors': {'details': [stats_row('G1', 'gcp', self.g[0]), stats_row('CHK-K2', 'checkpoint', None)],
                                'gcp_only': aggregate(self.g[:1]), 'cp_only': {}}}
        result = gcp_roles.map_stats(f, stats)
        self.assertTrue(result['checkpoint']['available'])
        self.assertIsNone(result['checkpoint']['aggregate'])
        stats['gcp_errors']['cp_only'] = aggregate([(0.0, 0.0, 0.0)])
        self.assertFalse(gcp_roles.map_stats(f, stats)['checkpoint']['available'])

    def test_missing_gcp_errors_is_unavailable(self):
        for stats in ({}, {'gcp_errors': {}}, {'gcp_errors': {'details': 'x'}}, None):
            with self.subTest(stats=stats):
                result = gcp_roles.map_stats(self.f, stats)
                self.assertFalse(result['control']['available'])
                self.assertFalse(result['checkpoint']['available'])


if __name__ == '__main__':
    unittest.main()
