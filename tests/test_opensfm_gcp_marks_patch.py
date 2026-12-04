"""opensfm-gcp-marks.patch: GCP marks on photos outside the reconstruction (Hub ce964bbf).

The patch's single hunk carries the original and patched `bundle()` from the ODX
3.8.7 image (WebODM/OpenSfM c303f195 reconstruction.py). Both are rebuilt from
the patch itself and run against a fake C++ bundle that, like BundleStochastic's
GCP seeding, throws "Accessing invalid ShotID" for a mark on an unknown shot.
"""
import logging
import re
import unittest
from types import SimpleNamespace
from typing import Any, Dict, List, Optional

from ops import engine_update

PATCH = engine_update.PATCHES / 'opensfm-gcp-marks.patch'


def images():
    """(pre-image, post-image) text of the patch's one hunk."""
    lines = PATCH.read_text(encoding='utf-8').splitlines()
    assert lines[0] == '--- a/opensfm/reconstruction.py' and lines[1] == '+++ b/opensfm/reconstruction.py'
    assert sum(line.startswith('@@') for line in lines) == 1
    body = lines[3:]
    pre = [line[1:] for line in body if line[:1] in (' ', '-')]
    post = [line[1:] for line in body if line[:1] in (' ', '+')]
    return '\n'.join(pre) + '\n', '\n'.join(post) + '\n'


def function(text, name):
    """One top-level function's source, up to the next top-level def or constant."""
    match = re.search(r'^def ' + name + r'\(.*?(?=^def |^_[A-Z]|\Z)', text, re.S | re.M)
    assert match, name
    return match.group(0)


class FakeGCP:
    def __init__(self, point_id, shots, role='gcp'):
        self.id, self.role = point_id, role
        self.survey_point_id, self.has_altitude = '', True
        self.lla = {'latitude': 1.0, 'longitude': 2.0, 'altitude': 3.0}
        self.coordinates, self.std_dev = (0.0, 0.0, 0.0), None
        self.observations = [SimpleNamespace(shot_id=shot, projection=(0.1, 0.2)) for shot in shots]


class FakeBA:
    def __init__(self):
        self.received = None

    def bundle(self, map_, camera_priors, rig_camera_priors, gcp, grid_size, config):
        for point in gcp:
            for obs in point.observations:
                if obs.shot_id not in map_.shots:
                    raise RuntimeError('Accessing invalid ShotID ' + obs.shot_id)
        self.received = gcp
        return {'brief_report': '', 'irls_report': []}


def load(text, names, ba):
    namespace = {'Any': Any, 'Dict': Dict, 'List': List, 'Optional': Optional,
                 'types': SimpleNamespace(Reconstruction=object), 'pygeometry': SimpleNamespace(Camera=object),
                 'pymap': SimpleNamespace(RigCamera=object, GroundControlPoint=lambda: FakeGCP('', ())),
                 'pysfm': SimpleNamespace(BAHelpers=ba), 'logger': logging.getLogger('opensfm.reconstruction'),
                 'log_bundle_stats': lambda *args: None}
    for line in text.splitlines():
        if line.startswith('_LEDGETOP_'):  # the patch's module-level constant
            exec(line, namespace)
    for name in names:
        exec(compile(function(text, name), str(PATCH), 'exec'), namespace)
    return namespace


def reconstruction(*shots):
    shot_map = {shot: object() for shot in shots}
    return SimpleNamespace(shots=shot_map, map=SimpleNamespace(shots=shot_map))


class OpenSfMGcpMarksPatchTests(unittest.TestCase):
    def setUp(self):
        self.pre, self.post = images()
        self.rec = reconstruction('A.JPG', 'B.JPG')
        self.gcp = [FakeGCP('GCP-1', ('A.JPG', 'B.JPG')),
                    FakeGCP('GCP-2', ('A.JPG', 'DISCONNECTED_0237.JPG')),
                    FakeGCP('GCP-3', ('LOST.JPG',))]

    def test_unpatched_bundle_crashes_on_a_mark_outside_the_reconstruction(self):
        ba = FakeBA()
        bundle = load(self.pre, ('bundle',), ba)['bundle']
        with self.assertRaisesRegex(RuntimeError, 'Accessing invalid ShotID DISCONNECTED_0237.JPG'):
            bundle(self.rec, {}, {}, self.gcp, 0, {})

    def test_patched_bundle_runs_with_only_marks_inside_and_logs_the_drop(self):
        ba = FakeBA()
        bundle = load(self.post, ('ledgetop_gcp_in_reconstruction', 'bundle'), ba)['bundle']
        with self.assertLogs('opensfm.reconstruction', 'INFO') as logs:
            bundle(self.rec, {}, {}, self.gcp, 0, {})
        self.assertEqual([p.id for p in ba.received], ['GCP-1', 'GCP-2'])
        self.assertIs(ba.received[0], self.gcp[0])  # untouched points are passed through
        kept = ba.received[1]
        self.assertEqual([o.shot_id for o in kept.observations], ['A.JPG'])
        for name in ('id', 'survey_point_id', 'has_altitude', 'lla', 'coordinates', 'role', 'std_dev'):
            self.assertEqual(getattr(kept, name), getattr(self.gcp[1], name))
        # The loaded list is shared across reconstructions: never mutated.
        self.assertEqual([o.shot_id for o in self.gcp[1].observations], ['A.JPG', 'DISCONNECTED_0237.JPG'])
        self.assertEqual(len(self.gcp), 3)
        self.assertIn('Dropped 2 GCP marks', logs.output[0])
        self.assertIn('GCP-3', logs.output[0])

    def test_point_loaded_without_marks_is_dropped_and_logged(self):
        # The pinned JSON loader accepts a point with an empty observations list.
        ba = FakeBA()
        bundle = load(self.post, ('ledgetop_gcp_in_reconstruction', 'bundle'), ba)['bundle']
        with self.assertLogs('opensfm.reconstruction', 'INFO') as logs:
            bundle(self.rec, {}, {}, [FakeGCP('GCP-1', ('A.JPG',)), FakeGCP('EMPTY', ())], 0, {})
        self.assertEqual([p.id for p in ba.received], ['GCP-1'])
        self.assertIn('Dropped 0 GCP marks', logs.output[0])
        self.assertIn('EMPTY', logs.output[0])

    def test_nothing_to_drop_passes_the_same_points_without_logging(self):
        ba = FakeBA()
        helper = load(self.post, ('ledgetop_gcp_in_reconstruction',), ba)['ledgetop_gcp_in_reconstruction']
        points = [FakeGCP('GCP-1', ('A.JPG',))]
        with self.assertNoLogs('opensfm.reconstruction', 'INFO'):
            self.assertEqual(helper(self.rec, points), points)
        self.assertEqual(helper(self.rec, None), [])
        self.assertEqual(helper(self.rec, []), [])

    def test_annealing_filters_before_its_bundle_passes(self):
        start = self.post.index('def bundle_with_gcp_annealing(')
        body = self.post[start:]
        self.assertLess(body.index('gcp = ledgetop_gcp_in_reconstruction(reconstruction, gcp)'),
                        body.index('for i, multiplier in enumerate(annealing_steps):'))
        self.assertIn('ledgetop_gcp_in_reconstruction(reconstruction, gcp),', function(self.post, 'bundle'))


if __name__ == '__main__':
    unittest.main()
