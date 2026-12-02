"""Retained engine readiness from the scheduler's existing probe (R4 7fd5f638). Synthetic only."""
import json
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from processing.prototype import Queue
from processing.viewer_service import READINESS_FRESH_SECONDS, ViewerService

TOKENS = ('private-cluster-token', 'private-main-token')


class EngineReadinessTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        root = Path(self.temporary.name)
        config = SimpleNamespace(prototype_state_dir=str(root / 'state'),
                                 local_node_url='http://synthetic-cluster.invalid:3000', local_node_token=TOKENS[0],
                                 main_node_url='http://synthetic-main.invalid:3000', main_node_token=TOKENS[1],
                                 local_max_photos=1000)
        self.queue = Queue(root / 'state', node_ids=('cluster', 'main'), treedar_node_ids=('main',), viewer_enabled=True)
        self.health = {'cluster': {'ready': True, 'engine': 'odm', 'maxImages': 1000, 'taskQueueCount': 0},
                       'main': {'ready': True, 'engine': 'odx', 'maxImages': None, 'taskQueueCount': 2}}
        self.options_available = {'cluster': True, 'main': True}
        self.service = ViewerService(self.queue, config, engines={'cluster': object(), 'main': object()},
                                     probe=self.probe)
        self.clock = [1000.0]
        self.probe_seconds = 0.0

    def tearDown(self):
        self.service.close()
        self.queue.close()
        self.temporary.cleanup()

    def probe(self, role, origin, token):
        self.clock[0] += self.probe_seconds  # a slow probe completes later than it started
        return dict(self.health['cluster' if role == 'local' else 'main'])

    def discover(self, role, origin, token, *, allow_dynamic=False):
        return {'role': role, 'available': self.options_available[role], 'options': []}

    def scheduler_turn(self):
        with patch('processing.viewer_service.discover_node', side_effect=self.discover), \
                patch('processing.viewer_service.time.monotonic', side_effect=lambda: self.clock[0]):
            self.service.tick()

    def nodes(self, now=None):
        return {n['nodeId']: n for n in self.service.engine_readiness(now=self.clock[0] if now is None else now)['nodes']}

    def test_unavailable_before_first_turn_with_null_fields(self):
        result = self.service.engine_readiness()
        self.assertEqual([n['nodeId'] for n in result['nodes']], ['cluster', 'main'])
        for node in result['nodes']:
            self.assertEqual(node['state'], 'unavailable')
            self.assertTrue(all(node[k] is None for k in node if k not in ('nodeId', 'state')))

    def test_scheduler_turn_records_sanitized_readiness(self):
        self.scheduler_turn()
        nodes = self.nodes()
        self.assertEqual(nodes['cluster']['state'], 'ready')
        self.assertEqual((nodes['main']['engine'], nodes['main']['engineTaskQueueCount'], nodes['main']['maxImages']),
                         ('odx', 2, None))
        self.assertEqual(nodes['cluster']['maxImages'], 1000)
        self.assertEqual(nodes['cluster']['ageSeconds'], 0.0)

    def test_only_the_scheduler_writes(self):
        with patch('processing.viewer_service.discover_node', side_effect=self.discover):
            self.service.options()
        self.assertEqual({n['state'] for n in self.service.engine_readiness()['nodes']}, {'unavailable'})

    def test_freshness_ceiling_is_120_seconds(self):
        self.scheduler_turn()
        self.assertEqual(self.nodes(now=self.clock[0] + 119.999)['cluster']['state'], 'ready')
        stale = self.nodes(now=self.clock[0] + READINESS_FRESH_SECONDS)['cluster']
        self.assertEqual(stale['state'], 'stale')
        self.assertEqual(stale['engine'], 'odm')  # last values stay visible, not current
        for bad in (self.clock[0] - 1, float('nan'), float('inf')):
            self.assertEqual(self.nodes(now=bad)['cluster']['state'], 'unavailable')

    def test_age_counts_from_probe_start_so_slow_completion_cannot_refresh(self):
        self.probe_seconds = 50.0
        start = self.clock[0]
        self.scheduler_turn()
        node = self.nodes()['cluster']
        self.assertEqual(node['ageSeconds'], self.clock[0] - start)  # includes both slow probes
        self.assertEqual(self.nodes(now=start + READINESS_FRESH_SECONDS)['cluster']['state'], 'stale')

    def test_late_result_and_old_generation_are_rejected(self):
        generation = self.service._readiness_generation
        newer = (2000.0, '2026-12-02T00:00:10+00:00')
        older = (1990.0, '2026-12-02T00:00:00+00:00')
        self.service._record_readiness('main', generation, newer, True, self.health['main'], {'available': True})
        self.service._record_readiness('main', generation, older, False, {'ready': False, 'reason': 'probe_failed'},
                                       {'available': True})
        self.assertEqual(self.nodes(now=2000.0)['main']['state'], 'ready')
        self.service.reset_readiness()
        self.service._record_readiness('main', generation, (2001.0, '2026-12-02T00:00:11+00:00'), True,
                                       self.health['main'], {'available': True})
        result = self.service.engine_readiness(now=2001.0)
        self.assertNotEqual(result['sourceGeneration'], generation)
        self.assertEqual({n['state'] for n in result['nodes']}, {'unavailable'})

    def test_failed_options_and_unknown_reasons_are_not_ready_with_allowlisted_reason(self):
        self.options_available['cluster'] = False
        self.health['main'] = {'ready': False, 'reason': 'Traceback at http://synthetic-main.invalid', 'engine': 'evil<script>'}
        self.scheduler_turn()
        nodes = self.nodes()
        self.assertEqual((nodes['cluster']['state'], nodes['cluster']['reason']), ('not_ready', 'options_unavailable'))
        self.assertEqual((nodes['main']['state'], nodes['main']['reason'], nodes['main']['engine']),
                         ('not_ready', 'probe_failed', 'other'))

    def test_counts_reject_booleans_and_unsafe_integers(self):
        self.health['cluster'].update(maxImages=0, taskQueueCount=True)
        self.health['main'].update(maxImages=2 ** 53, taskQueueCount=-1)
        self.scheduler_turn()
        for node in self.nodes().values():
            self.assertIsNone(node['maxImages'])
            self.assertIsNone(node['engineTaskQueueCount'])

    def test_output_never_carries_origins_tokens_or_raw_errors(self):
        self.health['main'] = {'ready': False, 'reason': 'leak ' + TOKENS[1], 'engine': TOKENS[1],
                               'missingViewerOutputs': ['pc-ept']}
        self.scheduler_turn()
        text = json.dumps(self.service.engine_readiness())
        for planted in (*TOKENS, 'synthetic-main.invalid', 'synthetic-cluster.invalid', 'pc-ept', 'leak'):
            self.assertNotIn(planted, text)

    def test_reader_returns_while_scheduler_lock_is_held_and_never_probes(self):
        self.scheduler_turn()
        held, release = threading.Event(), threading.Event()

        def hold():
            with self.service._lock:
                held.set()
                release.wait(5)
        thread = threading.Thread(target=hold)
        thread.start()
        held.wait(5)
        try:
            self.service.probe = lambda *a: self.fail('reader must not probe')
            self.assertEqual(self.nodes()['cluster']['state'], 'ready')
        finally:
            release.set()
            thread.join(5)

    def test_start_is_a_new_generation(self):
        self.scheduler_turn()
        before = self.service.engine_readiness()['sourceGeneration']
        with patch.object(threading.Thread, 'start'):
            self.service.start()
        self.service._thread = self.service._cleanup_thread = None  # never started; nothing to join
        after = self.service.engine_readiness()
        self.assertNotEqual(after['sourceGeneration'], before)
        self.assertEqual({n['state'] for n in after['nodes']}, {'unavailable'})


if __name__ == '__main__':
    unittest.main()
