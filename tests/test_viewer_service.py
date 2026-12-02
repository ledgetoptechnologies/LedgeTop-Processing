"""Synthetic coordinator integration: real queue/store, exact fake engine bytes.

These tests prove dispatch/transport contracts, not genuine photogrammetry or
Viewer output ingestion. No network, Docker, real datasets or host writes.
"""

import hashlib
import io
import json
import os
from pathlib import Path
import tempfile
import subprocess
import sys
import threading
from datetime import datetime, timedelta, timezone
from dataclasses import replace
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import uuid
import zipfile

from processing.config import ProcessingNode
from processing.maintenance import Conflict
from processing.odx_smoke_worker import SmokeError
from processing.prototype import PROFILE, VIEWER_PROFILE, Queue
from processing.viewer_service import EngineUnavailable, NativeEngine, ViewerService
from processing.viewer_tasks import TaskStore


OPTIONS = [{'name': name, 'type': 'bool', 'value': False}
           for name in ('pc-ept', 'gltf', '3d-tiles')]
REQUEST_OPTIONS = [{'name': 'pc-ept', 'value': True}]


def synthetic_zip():
    stream = io.BytesIO()
    with zipfile.ZipFile(stream, 'w') as archive:
        archive.writestr('synthetic-result.txt', b'owned synthetic transfer fixture\n')
    return stream.getvalue()


class DownloadResponse(io.BytesIO):
    status = 200

    def __init__(self, body, interrupt=False):
        super().__init__(body)
        self.headers = {'Content-Length': str(len(body))}
        self.interrupt = interrupt
        self.calls = 0

    def read(self, length=-1):
        self.calls += 1
        if self.interrupt:
            if self.calls > 1:
                raise OSError('synthetic connection lost')
            return super().read(7)
        return super().read(length)


class FakeFleet:
    def __init__(self):
        self.active = set()
        self.max_active = 0
        self.commits = []


class FakeEngine:
    def __init__(self, name, fleet):
        self.name, self.fleet = name, fleet
        self.tasks = {}
        self.calls = []
        self.fail = None
        self.commit_status = 20
        self.read_unavailable = False
        self.output_unavailable = False
        self.interrupt_download_once = False
        self.archive = synthetic_zip()
        self.download_calls = 0

    def initialize(self, task):
        identifier = task['engine_uuid']
        self.calls.append(('initialize', identifier))
        if identifier in self.tasks:
            raise AssertionError('duplicate engine initialization')
        self.tasks[identifier] = {'uuid': identifier, 'status': {'code': 10},
                                  'progress': 0, 'files': {}, 'cancel_requested': False}
        if self.fail == 'initialize':
            raise SmokeError('synthetic init response lost')

    def upload(self, identifier, item):
        self.calls.append(('upload', identifier, item['name']))
        content = Path(item['path']).read_bytes()
        if len(content) != item['bytes'] or hashlib.sha256(content).hexdigest() != item['sha256']:
            raise AssertionError('upload metadata does not match exact file bytes')
        self.tasks[identifier]['files'][item['name']] = content
        if self.fail == 'upload':
            raise SmokeError('synthetic upload response lost')

    def action(self, action, identifier):
        self.calls.append((action, identifier))
        task = self.tasks[identifier]
        if action == 'commit':
            if self.name + ':' + identifier in self.fleet.active:
                raise AssertionError('duplicate engine commit')
            task['status']['code'] = self.commit_status
            if self.commit_status == 20:
                self.fleet.active.add(self.name + ':' + identifier)
                self.fleet.max_active = max(self.fleet.max_active, len(self.fleet.active))
            self.fleet.commits.append((self.name, identifier))
            if self.fail == 'commit':
                raise SmokeError('synthetic commit response lost after start')
        elif action == 'cancel':
            task['cancel_requested'] = True
            # Deliberately remains running until a later explicit finish(50).
        else:
            raise AssertionError('unexpected engine mutation')
        return {'success': True, 'uuid': identifier}

    def read(self, route, *, missing=False, **query):
        _, _, identifier, kind = route.split('/')
        self.calls.append(('read', identifier, kind))
        if self.read_unavailable or (kind == 'output' and self.output_unavailable):
            raise EngineUnavailable('synthetic_read_unavailable')
        task = self.tasks.get(identifier)
        if task is None:
            if missing:
                return None
            raise EngineUnavailable('synthetic_task_not_found')
        if kind == 'info':
            reply = {'uuid': identifier, 'status': dict(task['status']), 'progress': task['progress']}
            if 'processingTime' in task:
                reply['processingTime'] = task['processingTime']
            return reply
        if kind == 'output':
            return ['synthetic engine output', '', 'comma,record'][query.get('line', 0):]
        raise AssertionError('unexpected engine read')

    def finish(self, identifier, code=40):
        self.tasks[identifier]['status']['code'] = code
        self.tasks[identifier]['progress'] = 100 if code == 40 else 50
        self.fleet.active.discard(self.name + ':' + identifier)

    def download(self, identifier):
        self.calls.append(('download', identifier))
        self.download_calls += 1
        interrupt = self.interrupt_download_once
        self.interrupt_download_once = False
        return DownloadResponse(self.archive, interrupt=interrupt)


class ViewerServiceTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.config = SimpleNamespace(prototype_state_dir=str(self.root / 'state'),
            local_node_url='http://synthetic-cluster.invalid:3000', local_node_token='private-cluster',
            main_node_url='http://synthetic-main.invalid:3000', main_node_token='private-main',
            local_max_photos=1000)
        self.fleet = FakeFleet()
        self.engines = {name: FakeEngine(name, self.fleet) for name in ('cluster', 'main')}
        self.busy = {}
        self.unavailable = set()
        self.option_catalog = [dict(item) for item in OPTIONS]
        self.catalog_ready = True
        self.make_queue_service()

    def make_queue_service(self):
        self.queue = Queue(self.root / 'state', node_ids=('cluster', 'main'),
                           treedar_node_ids=('main',), viewer_enabled=True)
        self.service = ViewerService(self.queue, self.config, engines=self.engines, probe=self.probe)
        self.service._catalog = lambda record=False: {'ready': self.catalog_ready,
                                         'commonOptions': [dict(item) for item in self.option_catalog]}

    def set_cluster_max_photos(self, value):
        self.config.local_max_photos = value
        self.service.nodes = tuple(replace(node, max_photos=value) if node.node_id == 'cluster' else node
                                   for node in self.service.nodes)

    def tearDown(self):
        self.service.close()
        self.queue.close()
        self.temporary.cleanup()

    def probe(self, role, origin, token):
        node = 'cluster' if role == 'local' else 'main'
        return {'ready': node not in self.unavailable,
                'maxImages': 1000 if node == 'cluster' else None,
                'taskQueueCount': self.busy.get(node, sum(x.startswith(node + ':') for x in self.fleet.active))}

    def initialize(self, *, environment='production', options=None):
        identifier = str(uuid.uuid4())
        self.service.initialize(identifier, 'Synthetic survey',
                                REQUEST_OPTIONS if options is None else options, None, environment)
        return identifier

    def upload(self, identifier, name='photo.jpg', content=b'owned synthetic photo bytes'):
        self.service.upload(identifier, name, io.BytesIO(content), len(content))

    def submit(self, *, environment='production', count=1, options=None):
        identifier = self.initialize(environment=environment, options=options)
        for index in range(count):
            self.upload(identifier, name=f'photo-{index:05}.jpg')
        self.service.commit(identifier)
        return identifier

    def task(self, identifier):
        return self.service.store.task(identifier)

    def engine_for(self, identifier):
        return self.engines[self.task(identifier)['node_id']]

    def finish(self, identifier, code=40):
        task = self.task(identifier)
        self.engines[task['node_id']].finish(task['engine_uuid'], code)

    def restart_claimed_task(self, identifier, phase, *, cursor=0, engine_exists=False):
        job = self.queue.claim({'workerId': 'viewer-dispatch', 'nodeId': 'cluster',
                                'profiles': [VIEWER_PROFILE]})
        self.assertIsNotNone(job)
        task = self.task(identifier)
        engine_uuid = str(uuid.uuid4())
        self.service.store.update(identifier, stage='running', phase=phase, node_id='cluster',
            engine_uuid=engine_uuid, claim_token=job['claimToken'], upload_cursor=cursor)
        if engine_exists:
            files = {}
            if cursor:
                item = task['files'][0]
                files[item['name']] = Path(item['path']).read_bytes()
            self.engines['cluster'].tasks[engine_uuid] = {
                'uuid': engine_uuid, 'status': {'code': 10}, 'progress': 0,
                'files': files, 'cancel_requested': False}
        self.service.close()
        self.queue.close()
        self.make_queue_service()
        return engine_uuid

    def test_durable_transfer_pins_block_cleanup_until_all_readers_close(self):
        identifier = self.submit()
        self.service.tick()
        self.finish(identifier)
        self.service.tick()
        one, _ = self.service.download(identifier)
        two, _ = self.service.download(identifier)
        generation = self.task(identifier)['generation']
        with self.assertRaises(Conflict):
            self.service.store._begin_cleanup_fence(identifier, generation)
        one.close()
        with self.assertRaises(Conflict):
            self.service.store._begin_cleanup_fence(identifier, generation)
        two.close()
        self.service.store._begin_cleanup_fence(identifier, generation)
        with self.assertRaises(Conflict):
            self.service.download(identifier)
        with self.assertRaises(Conflict):
            with self.service.transfer_scope(identifier, 'upload'):
                pass

    def test_failed_setup_releases_pin_and_restart_keeps_uncertain_pin(self):
        identifier = self.initialize()
        with self.assertRaises(Conflict):
            self.service.download(identifier)
        with self.queue._db() as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM viewer_transfer_pins').fetchone()[0], 0)
        token = self.service.store.acquire_transfer(identifier, 'upload')
        self.service.close()
        self.queue.close()
        self.make_queue_service()
        with self.assertRaises(Conflict):
            self.service.store._begin_cleanup_fence(identifier, 1)
        # A live holder can release only the opaque token it owns; there is no
        # automatic timeout or restart clearing of another holder's pin.
        with self.assertRaises(Conflict):
            self.service.store.release_transfer('not-the-token')
        self.service.store.release_transfer(token)
        self.service.store._begin_cleanup_fence(identifier, 1)

    def test_cross_process_cleanup_and_transfer_are_serialized(self):
        identifier = self.initialize()
        script = r"""
import sqlite3, sys, threading
from contextlib import contextmanager
from processing.viewer_tasks import TaskStore
from processing.maintenance import Conflict
class Queue:
    @contextmanager
    def _db(self):
        db = sqlite3.connect(sys.argv[1], timeout=5)
        db.row_factory = sqlite3.Row
        try:
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()
s = TaskStore.__new__(TaskStore)
s.queue = Queue()
s._lock = threading.RLock()
try:
    s._begin_cleanup_fence(sys.argv[2], 1)
    print('fenced')
except Conflict:
    print('held')
"""
        pin = self.service.store.acquire_transfer(identifier, 'upload')
        def child():
            return subprocess.run([sys.executable, '-c', script, str(self.queue.path), identifier],
                                  capture_output=True, text=True, timeout=10, check=True).stdout.strip()
        self.assertEqual(child(), 'held')
        self.service.store.release_transfer(pin)
        self.assertEqual(child(), 'fenced')
        with self.assertRaises(Conflict):
            self.service.store.acquire_transfer(identifier, 'download')

    def test_http_disconnect_closes_only_its_own_reader_pin(self):
        from processing.viewer_http import ViewerFacade
        from tests.test_viewer_http import MemoryHandler
        identifier = self.submit()
        self.service.tick()
        self.finish(identifier)
        self.service.tick()
        other, _ = self.service.download(identifier)
        facade = ViewerFacade(self.service, 'synthetic-viewer-token-000000000000000',
                              'synthetic-stage-token-000000000000000', temp_dir=str(self.root))
        handler = MemoryHandler('/task/' + identifier + '/download/all.zip', method='GET')
        class Disconnect:
            def write(self, _data):
                raise BrokenPipeError('synthetic disconnect')
        handler.wfile = Disconnect()
        facade._get(handler, handler.path, {}, 'production')
        self.assertTrue(handler.close_connection)
        with self.queue._db() as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM viewer_transfer_pins').fetchone()[0], 1)
        with self.assertRaises(Conflict):
            self.service.store._begin_cleanup_fence(identifier, 1)
        other.close()
        self.service.store._begin_cleanup_fence(identifier, 1)

    def test_direct_upload_pin_cannot_write_replacement_fenced_generation(self):
        identifier = self.initialize()
        with self.service.transfer_scope(identifier, 'upload') as transfer:
            self.service.remove(identifier)
            self.service.initialize(identifier, 'Synthetic survey', REQUEST_OPTIONS, None)
            self.service.store._begin_cleanup_fence(identifier, 2)
            with self.assertRaises(Conflict):
                self.service.upload(identifier, 'photo.jpg', io.BytesIO(b'photo'), 5, transfer=transfer)
        self.assertEqual(self.task(identifier)['generation'], 2)
        self.assertEqual(self.task(identifier)['files'], [])

    def test_upload_reset_mid_body_never_registers_replacement(self):
        identifier = self.initialize()
        service = self.service
        class ResettingStream(io.BytesIO):
            def read(self, size=-1):
                if not getattr(self, 'reset', False):
                    self.reset = True
                    service.remove(identifier)
                    service.initialize(identifier, 'Synthetic survey', REQUEST_OPTIONS, None)
                    service.store._begin_cleanup_fence(identifier, 2)
                return super().read(size)
        with self.assertRaises(Conflict):
            service.upload(identifier, 'photo.jpg', ResettingStream(b'photo'), 5)
        self.assertEqual(self.task(identifier)['generation'], 2)
        self.assertEqual(self.task(identifier)['files'], [])

    def test_multipart_request_cannot_cross_generation_between_files(self):
        from processing.viewer_http import ViewerFacade
        from tests.test_viewer_http import MemoryHandler
        identifier = self.initialize()
        facade = ViewerFacade(self.service, 'synthetic-viewer-token-000000000000000',
                              'synthetic-stage-token-000000000000000', temp_dir=str(self.root))
        handler = MemoryHandler('/task/new/upload/' + identifier, Content_Type='multipart/form-data')
        def parts(*_args):
            yield ('images', 'first.jpg', io.BytesIO(b'first'), 5)
            self.service.remove(identifier)
            self.service.initialize(identifier, 'Synthetic survey', REQUEST_OPTIONS, None)
            self.service.store._begin_cleanup_fence(identifier, 2)
            yield ('images', 'second.jpg', io.BytesIO(b'second'), 6)
        with self.service.transfer_scope(identifier, 'upload') as transfer:
            with patch('processing.viewer_http._multipart', side_effect=parts):
                with self.assertRaises(Conflict):
                    facade._receive_upload(handler, identifier, 100, transfer)
        self.assertEqual(self.task(identifier)['generation'], 2)
        self.assertEqual(self.task(identifier)['files'], [])

    def test_cleanup_fence_rejects_wrong_generation(self):
        identifier = self.initialize()
        with self.assertRaises(Conflict):
            self.service.store._begin_cleanup_fence(identifier, 2)
        with self.assertRaises(Conflict):
            self.service.store.acquire_transfer(identifier, 'upload', expected_generation=2)
        with self.service.transfer_scope(identifier, 'upload', expected_generation=1):
            with self.assertRaises(Conflict):
                self.service.store._begin_cleanup_fence(identifier, 1)

    def test_exact_upload_bytes_use_small_node_and_main_is_untouched(self):
        identifier = self.initialize()
        content = b'\xff\xd8\0\r\n--binary' * 8192
        self.upload(identifier, 'owned.jpg', content)
        self.service.commit(identifier)
        self.service.tick()
        task = self.task(identifier)
        self.assertEqual(task['node_id'], 'cluster')
        self.assertEqual(self.engines['cluster'].tasks[task['engine_uuid']]['files']['owned.jpg'], content)
        self.assertEqual(self.engines['main'].calls, [])
        self.assertEqual(self.service.info(identifier)['status']['code'], 20)
        self.assertEqual(self.fleet.max_active, 1)

    def test_commit_ack_keeps_viewer_queued_until_engine_confirms_start(self):
        identifier = self.submit()
        engine = self.engines['cluster']
        engine.commit_status = 10
        self.service.tick()
        task = self.task(identifier)
        self.assertEqual(task['phase'], 'awaiting_engine_start')
        self.assertEqual(self.service.info(identifier)['status']['code'], 10)
        self.service.output(identifier)
        self.assertNotIn(('read', task['engine_uuid'], 'output'), engine.calls)
        with self.assertRaisesRegex(Conflict, 'submission in progress'):
            self.service.cancel(identifier)
        self.service.tick()
        self.assertEqual(self.task(identifier)['phase'], 'awaiting_engine_start')
        self.assertEqual(self.service.info(identifier)['status']['code'], 10)
        engine.tasks[task['engine_uuid']]['status']['code'] = 20
        self.fleet.active.add('cluster:' + task['engine_uuid'])
        self.service.tick()
        self.assertEqual(self.task(identifier)['phase'], 'processing')
        self.assertEqual(self.service.info(identifier)['status']['code'], 20)

    def test_runtime_uses_only_native_processing_elapsed_and_freezes_at_completion(self):
        identifier = self.initialize()
        self.upload(identifier)
        self.assertNotIn('processingTime', self.service.info(identifier))
        self.service.commit(identifier)
        self.assertNotIn('processingTime', self.service.info(identifier))
        engine = self.engines['cluster']
        engine.commit_status = 10
        self.service.tick()
        engine_id = self.task(identifier)['engine_uuid']
        native = engine.tasks[engine_id]
        native['processingTime'] = 90000
        self.service.tick()
        self.assertNotIn('processingTime', self.service.info(identifier))

        native['status']['code'] = 20
        native['processingTime'] = 0
        self.service.tick()
        self.assertEqual(self.service.info(identifier)['processingTime'], 0)
        native['processingTime'] = 1200
        self.service.tick()
        for invalid in (-1, None, True, '2400', 2400.5, 2 ** 53):
            with self.subTest(invalid=invalid):
                native['processingTime'] = invalid
                self.service.tick()
                self.assertEqual(self.service.info(identifier)['processingTime'], 1200)
        native['processingTime'] = 1100
        self.service.tick()
        self.assertEqual(self.service.info(identifier)['processingTime'], 1100)

        self.service.close()
        self.queue.close()
        self.make_queue_service()
        self.assertEqual(self.service.info(identifier)['processingTime'], 1100)
        engine.finish(engine_id)
        native['processingTime'] = 2750
        self.service.tick()
        self.assertEqual(self.service.info(identifier)['status']['code'], 40)
        native['processingTime'] = 90000
        self.service.tick()
        self.assertEqual(self.service.info(identifier)['processingTime'], 2750)

        original = self.task(identifier)
        self.service.remove(identifier)
        self.service.initialize(identifier, 'Replacement survey', REQUEST_OPTIONS, None, 'production')
        self.assertEqual(self.task(identifier)['generation'], original['generation'] + 1)
        self.assertNotIn('processingTime', self.service.info(identifier))
        native['status']['code'] = 20
        with self.assertRaisesRegex(Conflict, 'task result identity changed'):
            self.service._poll(original)
        self.assertNotIn('processingTime', self.service.info(identifier))

    def test_runtime_migration_leaves_existing_tasks_unknown(self):
        identifier = self.submit()
        self.service.tick()
        with self.queue._db() as db:
            db.execute('ALTER TABLE viewer_tasks DROP COLUMN processing_time_ms')
            db.execute('ALTER TABLE viewer_tasks DROP COLUMN engine_requeued')
        self.service.close()
        self.queue.close()
        self.make_queue_service()
        self.assertNotIn('processingTime', self.service.info(identifier))
        native = self.engines['cluster'].tasks[self.task(identifier)['engine_uuid']]
        native['processingTime'] = 500
        self.service.tick()
        self.assertEqual(self.service.info(identifier)['processingTime'], 500)
        self.assertEqual(self.task(identifier)['engine_requeued'], 0)

    def test_requeued_native_uuid_starts_a_fresh_runtime(self):
        identifier = self.submit()
        self.service.tick()
        engine = self.engines['cluster']
        original = self.task(identifier)
        native = engine.tasks[original['engine_uuid']]
        native['processingTime'] = 10000
        self.service.tick()
        self.assertEqual(self.service.info(identifier)['processingTime'], 10000)
        native['status']['code'] = 10
        self.service.tick()
        queued = self.service.info(identifier)
        self.assertEqual(queued['status']['code'], 10)
        self.assertNotIn('processingTime', queued)
        self.assertEqual(self.task(identifier)['phase'], 'processing')
        self.assertEqual(self.service.output(identifier)[0], 'synthetic engine output')
        self.service.close()
        self.queue.close()
        self.make_queue_service()
        reopened = self.task(identifier)
        self.assertEqual((reopened['generation'], reopened['engine_uuid']),
                         (original['generation'], original['engine_uuid']))
        self.assertEqual(self.service.info(identifier)['status']['code'], 10)
        self.assertNotIn('processingTime', self.service.info(identifier))
        self.assertEqual(self.service.output(identifier)[0], 'synthetic engine output')
        native['status']['code'] = 20
        native['processingTime'] = 150
        self.service.tick()
        self.assertEqual(self.service.info(identifier)['processingTime'], 150)
        self.assertEqual(len(self.fleet.commits), 1)

    def test_requeued_native_run_can_cancel_once_even_after_reopening(self):
        identifier = self.submit()
        self.service.tick()
        engine = self.engines['cluster']
        native_id = self.task(identifier)['engine_uuid']
        engine.tasks[native_id]['status']['code'] = 10
        self.service.tick()
        self.service.close()
        self.queue.close()
        self.make_queue_service()
        self.assertEqual(self.service.cancel(identifier), {'success': True})
        self.assertEqual(self.service.cancel(identifier), {'success': True})
        self.service.tick()
        self.assertEqual(self.task(identifier)['phase'], 'cancel_pending')
        self.assertEqual(self.task(identifier)['job']['heldReason'], 'coordinator_restart')
        self.assertEqual(self.service.info(identifier)['status']['code'], 10)
        self.assertNotIn('processingTime', self.service.info(identifier))
        self.assertEqual(engine.calls.count(('cancel', native_id)), 1)
        engine.finish(native_id, 50)
        self.service.tick()
        self.assertEqual(self.service.info(identifier)['status']['code'], 50)
        self.assertEqual(len(self.fleet.commits), 1)

    def test_terminal_runtime_can_be_first_sample_but_missing_runtime_stays_unknown(self):
        engine = self.engines['cluster']
        for outcome, duration in ((40, 725), (30, -1), (50, None)):
            with self.subTest(outcome=outcome):
                identifier = self.submit()
                engine.commit_status = 10
                self.service.tick()
                engine_id = self.task(identifier)['engine_uuid']
                engine.finish(engine_id, outcome)
                engine.tasks[engine_id]['processingTime'] = duration
                self.service.tick()
                observed = self.service.info(identifier)
                self.assertEqual(observed['status']['code'], outcome)
                if outcome == 40:
                    self.assertEqual(observed['processingTime'], duration)
                else:
                    self.assertNotIn('processingTime', observed)

    def test_over_cluster_photo_ceiling_uses_main_and_never_cluster(self):
        # A lowered synthetic threshold exercises scheduler dispatch without
        # fabricating 1,001 files on disk; the exact configured ceiling is
        # checked independently by test_cluster_photo_limit_boundary_is_1000.
        self.set_cluster_max_photos(2)
        identifier = self.submit(count=3)
        self.service.tick()
        self.assertEqual(self.task(identifier)['node_id'], 'main')
        self.assertEqual(self.engines['cluster'].calls, [])
        self.assertEqual(self.fleet.max_active, 1)

    def test_cluster_photo_limit_boundary_is_1000(self):
        node = next(node for node in self.service.nodes if node.node_id == 'cluster')
        snapshot = {'ready': True, 'health': {'ready': True, 'taskQueueCount': 0,
                                               'maxImages': 1000}, 'options': []}
        # Photo count controls node eligibility; large datasets remain eligible
        # when the node supports the image count and disk reserve is available.
        base = {'input_bytes': 50 * 1024 ** 3, 'options': []}
        self.assertTrue(self.service._can_run_on(
            {**base, 'images_count': 1000}, node, snapshot, set()))
        self.assertFalse(self.service._can_run_on(
            {**base, 'images_count': 1001}, node, snapshot, set()))

    def test_dynamic_third_node_dispatch_respects_order_and_its_photo_limit(self):
        self.service.close()
        self.queue.close()

        config = SimpleNamespace(**vars(self.config))
        config.prototype_state_dir = str(self.root / 'dynamic-three-node-state')
        config.processing_nodes = (
            ProcessingNode('cluster', 'http://synthetic-cluster.invalid:3000',
                           'private-cluster', 1),
            ProcessingNode('main', 'http://synthetic-main.invalid:3000',
                           'private-main'),
            ProcessingNode('aux-3', 'http://synthetic-aux.invalid:3000',
                           'private-aux', 3),
        )
        self.config = config
        self.engines = {node.node_id: FakeEngine(node.node_id, self.fleet)
                        for node in config.processing_nodes}
        self.busy = {'main': 1}
        self.queue = Queue(self.root / 'dynamic-three-node-state', node_ids=('cluster', 'main', 'aux-3'),
                           treedar_node_ids=('main',), viewer_enabled=True)

        def dynamic_probe(role, origin, token):
            node_id = {'local': 'cluster', 'main': 'main'}.get(role, role)
            max_images = {'cluster': 1000, 'main': None, 'aux-3': 3}[node_id]
            queued = self.busy.get(node_id, sum(name.startswith(node_id + ':')
                                                for name in self.fleet.active))
            return {'ready': node_id not in self.unavailable,
                    'maxImages': max_images, 'taskQueueCount': queued}

        self.service = ViewerService(self.queue, config, engines=self.engines, probe=dynamic_probe)

        def discover(role, origin, token='', *, allow_dynamic=False):
            self.assertTrue(allow_dynamic)
            return {'role': role, 'available': True,
                    'options': [dict(item) for item in OPTIONS]}

        with patch('processing.viewer_service.discover_node', side_effect=discover) as discovery:
            small = self.submit(count=2)
            self.service.tick()
            self.assertEqual(self.task(small)['node_id'], 'aux-3')
            self.assertEqual(self.task(small)['phase'], 'processing')
            discovery.assert_any_call('aux-3', 'http://synthetic-aux.invalid:3000',
                                      'private-aux', allow_dynamic=True)

            self.finish(small)
            self.service.tick()
            self.assertEqual(self.service.info(small)['status']['code'], 40)

            too_large = self.submit(count=4)
            self.service.tick()
            self.assertIsNone(self.task(too_large)['node_id'])
            self.assertEqual(self.task(too_large)['stage'], 'queued')
            self.assertEqual(self.task(too_large)['phase'], 'waiting_node')
            self.assertEqual(len([call for call in self.engines['aux-3'].calls
                                  if call[0] == 'commit']), 1)
            self.assertEqual(self.fleet.max_active, 1)

    def test_dynamic_node_order_selects_first_of_multiple_eligible_nodes(self):
        self.service.close()
        self.queue.close()

        config = SimpleNamespace(**vars(self.config))
        config.prototype_state_dir = str(self.root / 'dynamic-order-state')
        config.processing_nodes = (
            ProcessingNode('aux-3', 'http://synthetic-aux.invalid:3000',
                           'private-aux', 3),
            ProcessingNode('cluster', 'http://synthetic-cluster.invalid:3000',
                           'private-cluster', 1000),
            ProcessingNode('main', 'http://synthetic-main.invalid:3000',
                           'private-main'),
        )
        self.config = config
        self.engines = {node.node_id: FakeEngine(node.node_id, self.fleet)
                        for node in config.processing_nodes}
        self.busy = {}
        self.queue = Queue(self.root / 'dynamic-order-state',
                           node_ids=('aux-3', 'cluster', 'main'),
                           treedar_node_ids=('main',), viewer_enabled=True)

        def dynamic_probe(role, origin, token):
            node_id = {'local': 'cluster', 'main': 'main'}.get(role, role)
            max_images = {'cluster': 1000, 'main': None, 'aux-3': 3}[node_id]
            queued = self.busy.get(node_id, sum(name.startswith(node_id + ':')
                                                for name in self.fleet.active))
            return {'ready': node_id not in self.unavailable,
                    'maxImages': max_images, 'taskQueueCount': queued}

        self.service = ViewerService(self.queue, config, engines=self.engines,
                                     probe=dynamic_probe)

        def discover(role, origin, token='', *, allow_dynamic=False):
            self.assertTrue(allow_dynamic)
            return {'role': role, 'available': True,
                    'options': [dict(item) for item in OPTIONS]}

        with patch('processing.viewer_service.discover_node', side_effect=discover):
            identifier = self.submit(count=2)
            self.service.tick()
            self.assertEqual(self.task(identifier)['node_id'], 'aux-3')
            self.assertEqual(self.task(identifier)['phase'], 'processing')
            self.assertEqual(len([call for call in self.engines['aux-3'].calls
                                  if call[0] == 'commit']), 1)
            self.assertEqual(self.engines['cluster'].calls, [])
            self.assertEqual(self.engines['main'].calls, [])
            self.assertEqual(self.fleet.max_active, 1)

    def test_priority_fifo_and_one_heavy_job_per_physical_node(self):
        staging = self.submit(environment='staging')
        production_first = self.submit(count=2)
        production_second = self.submit()
        self.set_cluster_max_photos(1)
        self.service.tick()
        self.assertEqual(self.task(production_first)['node_id'], 'main')
        self.assertEqual(self.task(production_second)['node_id'], 'cluster')
        self.assertIsNone(self.task(staging)['node_id'])
        self.assertEqual(self.fleet.max_active, 2)
        self.finish(production_first)
        self.finish(production_second)
        self.service.tick()
        self.assertEqual(self.task(staging)['node_id'], 'cluster')
        self.finish(staging)
        self.service.tick()
        self.assertTrue(all(self.service.info(i)['status']['code'] == 40
                            for i in (production_first, production_second, staging)))
        self.assertEqual(self.fleet.max_active, 2)
        self.assertEqual(len(self.fleet.commits), 3)

    def test_production_arrival_does_not_preempt_running_staging_job(self):
        # Keep main unavailable so production cannot run concurrently while
        # the staging attempt owns the cluster node.
        self.busy['main'] = 1
        staging = self.submit(environment='staging')
        self.service.tick()
        staging_task = self.task(staging)
        self.assertEqual(staging_task['node_id'], 'cluster')
        self.assertEqual(staging_task['job']['status'], 'running')
        engine_uuid = staging_task['engine_uuid']

        production = self.submit(environment='production')
        self.service.tick()

        staging_task = self.task(staging)
        production_task = self.task(production)
        self.assertEqual(staging_task['node_id'], 'cluster')
        self.assertEqual(staging_task['engine_uuid'], engine_uuid)
        self.assertEqual(staging_task['job']['status'], 'running')
        self.assertEqual(self.service.info(staging)['status']['code'], 20)
        self.assertIsNone(production_task['node_id'])
        self.assertEqual(production_task['job']['status'], 'queued')
        self.assertEqual(sum(call[0] == 'cancel' for call in self.engines['cluster'].calls), 0)
        self.assertEqual(len(self.fleet.commits), 1)

        self.finish(staging)
        self.service.tick()
        self.assertEqual(self.service.info(staging)['status']['code'], 40)
        self.assertEqual(self.task(production)['node_id'], 'cluster')
        self.assertEqual(self.service.info(production)['status']['code'], 20)
        self.assertEqual(len(self.fleet.commits), 2)

    def test_tree_running_on_main_does_not_block_cluster_photo_slot(self):
        tree, _ = self.queue.submit({'requestId': 'tree', 'environment': 'production', 'profile': PROFILE})
        claim = self.queue.claim({'workerId': 'tree-worker', 'nodeId': 'main'})
        identifier = self.submit(environment='staging')
        self.service.tick()
        self.assertEqual(self.task(identifier)['node_id'], 'cluster')
        self.assertEqual(self.queue.get(tree['id'])['nodeId'], 'main')
        self.assertIsNotNone(claim)

    def test_waiting_production_tree_keeps_staging_photo_queued(self):
        self.queue.submit({'requestId': 'production-tree', 'environment': 'production',
                           'profile': PROFILE})
        identifier = self.submit(environment='staging')
        self.service.tick()
        self.assertEqual(self.task(identifier)['job']['status'], 'queued')
        self.assertIsNone(self.task(identifier)['node_id'])
        self.assertFalse(self.fleet.commits)

    def test_busy_small_node_falls_back_to_available_main_for_small_job(self):
        identifier = self.submit()
        self.busy['cluster'] = 1
        self.service.tick()
        self.assertEqual(self.task(identifier)['node_id'], 'main')
        self.assertTrue(self.engines['main'].calls)
        self.assertFalse(self.engines['cluster'].calls)

    def test_removed_option_does_not_block_eligible_production_and_recovers(self):
        waiting = self.submit(options=[{'name': 'pc-ept', 'value': True}])
        eligible = self.submit(options=[{'name': 'gltf', 'value': True}])
        self.option_catalog = [item for item in self.option_catalog if item['name'] != 'pc-ept']

        self.service.tick()
        self.assertEqual(self.task(waiting)['job']['status'], 'queued')
        self.assertEqual(self.task(waiting)['phase'], 'waiting_node')
        self.assertEqual(self.task(waiting)['error'], 'options_unavailable')
        self.assertEqual(self.service.info(waiting)['ledgetopQueueReason'], 'waiting_node_options')
        self.assertEqual(self.task(eligible)['node_id'], 'cluster')
        self.assertEqual(len(self.fleet.commits), 1)

        # The durable waiting task becomes eligible again when the node
        # advertises its option; the already-running job is not preempted.
        self.option_catalog = [dict(item) for item in OPTIONS]
        self.service.tick()
        self.assertEqual(self.task(waiting)['node_id'], 'main')
        self.assertEqual(self.task(waiting)['job']['status'], 'running')
        self.assertEqual(self.task(eligible)['job']['status'], 'running')
        self.assertEqual(len(self.fleet.commits), 2)

    def test_removed_production_option_does_not_let_staging_bypass_priority(self):
        production = self.submit(options=[{'name': 'pc-ept', 'value': True}])
        staging = self.submit(environment='staging', options=[{'name': 'gltf', 'value': True}])
        self.option_catalog = [item for item in self.option_catalog if item['name'] != 'pc-ept']

        self.service.tick()
        self.assertEqual(self.task(production)['error'], 'options_unavailable')
        self.assertEqual(self.task(staging)['job']['status'], 'queued')
        self.assertFalse(self.fleet.commits)

    def test_large_job_waits_for_main_without_overflow_to_small_node(self):
        self.set_cluster_max_photos(1)
        identifier = self.submit(count=2)
        self.unavailable.add('main')
        self.service.tick()
        self.assertIsNone(self.task(identifier)['node_id'])
        self.assertFalse(self.fleet.commits)

    def test_maintenance_drain_keeps_priority_head_queued(self):
        self.set_cluster_max_photos(1)
        production = self.submit(count=2)
        staging = self.submit(environment='staging')
        now = datetime.now(timezone.utc)
        drain = (now - timedelta(seconds=2)).isoformat()
        not_before = (now + timedelta(hours=1)).isoformat()
        self.queue.schedule_node('main', {'expectedRevision': 0, 'drainAt': drain,
            'notBefore': not_before, 'afterJobId': None, 'targetImage': 'sha256:' + 'a' * 64})
        self.service.tick()
        self.assertEqual(self.task(production)['job']['status'], 'queued')
        self.assertEqual(self.task(staging)['job']['status'], 'queued')
        self.assertFalse(self.fleet.commits)

    def test_new_production_during_selection_is_not_claimed_using_staging_routing(self):
        staging = self.submit(environment='staging')
        production = self.initialize()
        self.upload(production, 'a.jpg')
        self.upload(production, 'b.jpg')
        self.set_cluster_max_photos(1)
        original = self.queue.claim
        inserted = []

        def insert_then_claim(payload, **kwargs):
            if not inserted:
                inserted.append(True)
                self.service.commit(production)
            return original(payload, **kwargs)

        with patch.object(self.queue, 'claim', side_effect=insert_then_claim):
            self.service.tick()
        self.assertFalse(self.fleet.commits)
        self.assertEqual(self.task(staging)['job']['status'], 'queued')
        self.service.tick()
        self.assertEqual(self.task(production)['node_id'], 'main')

    def test_completed_engine_is_reconciled_after_coordinator_restart_without_replay(self):
        identifier = self.submit()
        self.service.tick()
        engine_uuid = self.task(identifier)['engine_uuid']
        self.service.close()
        self.queue.close()
        self.engines['cluster'].finish(engine_uuid)
        self.make_queue_service()
        self.assertEqual(self.task(identifier)['job']['status'], 'held')
        self.assertEqual(self.service.info(identifier)['status']['code'], 20)
        self.assertTrue(self.service.info(identifier)['ledgetopHeld'])
        self.assertEqual(self.service.info(identifier)['ledgetopNodeId'], 'cluster')
        self.service.tick()
        self.assertEqual(self.service.info(identifier)['status']['code'], 40)
        self.assertEqual(sum(c[0] == 'initialize' for c in self.engines['cluster'].calls), 1)
        self.assertEqual(len(self.fleet.commits), 1)

    def test_restart_before_engine_start_keeps_viewer_queued_until_code20(self):
        identifier = self.submit()
        engine = self.engines['cluster']
        engine.commit_status = 10
        self.service.tick()
        task = self.task(identifier)
        self.assertEqual(task['phase'], 'awaiting_engine_start')
        self.service.close()
        self.queue.close()
        self.make_queue_service()
        self.assertEqual(self.task(identifier)['job']['status'], 'held')
        self.assertEqual(self.service.info(identifier)['status']['code'], 10)
        self.service.tick()
        self.assertEqual(self.service.info(identifier)['status']['code'], 10)
        engine.tasks[task['engine_uuid']]['status']['code'] = 20
        self.fleet.active.add('cluster:' + task['engine_uuid'])
        self.service.tick()
        self.assertEqual(self.task(identifier)['phase'], 'processing')
        self.assertEqual(self.service.info(identifier)['status']['code'], 20)
        self.assertEqual(sum(call[0] == 'initialize' for call in engine.calls), 1)
        self.assertEqual(len(self.fleet.commits), 1)

    def test_each_upload_checkpoint_is_committed_without_materializing_manifest(self):
        import sqlite3
        from contextlib import closing
        count = 7
        identifier = self.submit(count=count)
        job = self.queue.claim({'workerId': 'viewer-dispatch', 'nodeId': 'cluster',
                                'profiles': [VIEWER_PROFILE]})
        engine_id = str(uuid.uuid4())
        self.service.store.update(identifier, stage='running', phase='initialized',
            node_id='cluster', engine_uuid=engine_id, claim_token=job['claimToken'])
        task = self.task(identifier)
        engine = self.engines['cluster']
        engine.initialize(task)
        original_update = self.service.store.update
        original_upload = engine.upload
        checkpoints = []
        def row():
            with closing(sqlite3.connect(self.queue.path.as_uri() + '?mode=ro', uri=True)) as reader:
                return reader.execute('SELECT phase,upload_cursor,engine_uuid FROM viewer_tasks WHERE uuid=?',
                                      (identifier,)).fetchone()
        def checkpoint_update(task_id, **fields):
            result = original_update(task_id, **fields)
            if 'upload_cursor' in fields:
                self.assertFalse(fields['return_task'])
                self.assertIsNone(result)
                checkpoints.append(row())
            return result
        def upload(engine_uuid, item):
            index = len([call for call in engine.calls if call[0] == 'upload'])
            self.assertEqual(row(), ('upload_pending', index, engine_id))
            self.assertEqual(materialize.call_count, 0)
            return original_upload(engine_uuid, item)
        with patch.object(self.service.store, '_task', wraps=self.service.store._task) as materialize, \
             patch.object(self.service.store, 'update', side_effect=checkpoint_update), \
             patch.object(engine, 'upload', side_effect=upload), \
             patch.object(self.service, '_poll'):
            for turn in range(count + 1):
                self.service._upload_and_commit(task)
                task = self.service.store.task_state(identifier)
                if task['phase'] == 'awaiting_engine_start':break
            else:self.fail('bounded upload failed to finish')
            # The supplied full manifest is retained only for this transfer;
            # no checkpoint or continuation reconstructs all input paths.
            self.assertEqual(materialize.call_count, 0)
        self.assertEqual(checkpoints, [entry for index in range(count) for entry in
            [('upload_pending', index, engine_id), ('uploaded', index + 1, engine_id)]])
        self.assertEqual(row(), ('awaiting_engine_start', count, engine_id))
        self.assertEqual(len(self.fleet.commits), 1)

    @unittest.skipIf(os.name == 'nt', 'POSIX ancestor symlink fixture')
    def test_replaced_task_ancestor_blocks_upload_and_checkpoint(self):
        identifier = self.submit()
        job = self.queue.claim({'workerId': 'viewer-dispatch', 'nodeId': 'cluster',
                                'profiles': [VIEWER_PROFILE]})
        engine_id = str(uuid.uuid4())
        self.service.store.update(identifier, stage='running', phase='initialized',
            node_id='cluster', engine_uuid=engine_id, claim_token=job['claimToken'])
        task = self.task(identifier)
        engine = self.engines['cluster']
        engine.initialize(task)
        owned = self.service.store.root
        displaced = self.root / 'displaced-inputs'
        owned.rename(displaced)
        owned.symlink_to(displaced, target_is_directory=True)
        try:
            with patch.object(engine, 'upload', wraps=engine.upload) as upload, \
                 self.assertRaises(Conflict):
                self.service._upload_and_commit(task)
            upload.assert_not_called()
            self.assertFalse(self.fleet.commits)
        finally:
            owned.unlink()
            displaced.rename(owned)
        current = self.task(identifier)
        self.assertEqual(current['phase'], 'initialized')
        self.assertEqual(current['upload_cursor'], 0)

    @unittest.skipIf(os.name == 'nt', 'POSIX ancestor symlink fixture')
    def test_replaced_task_ancestor_after_ack_blocks_cursor_and_commit(self):
        identifier = self.submit(count=2)
        job = self.queue.claim({'workerId': 'viewer-dispatch', 'nodeId': 'cluster',
                                'profiles': [VIEWER_PROFILE]})
        engine_id = str(uuid.uuid4())
        self.service.store.update(identifier, stage='running', phase='initialized',
            node_id='cluster', engine_uuid=engine_id, claim_token=job['claimToken'])
        task = self.task(identifier)
        engine = self.engines['cluster']
        engine.initialize(task)
        owned = self.service.store.root
        displaced = self.root / 'displaced-inputs'
        original_upload = engine.upload
        def acknowledge_then_replace(engine_uuid, item):
            original_upload(engine_uuid, item)
            owned.rename(displaced)
            owned.symlink_to(displaced, target_is_directory=True)
        try:
            with patch.object(engine, 'upload', side_effect=acknowledge_then_replace), \
                 self.assertRaises(Conflict):
                self.service._upload_and_commit(task)
            self.assertEqual(sum(call[0] == 'upload' for call in engine.calls), 1)
            self.assertFalse(self.fleet.commits)
        finally:
            if owned.is_symlink():
                owned.unlink()
                displaced.rename(owned)
        current = self.task(identifier)
        self.assertEqual(current['phase'], 'upload_pending')
        self.assertEqual(current['upload_cursor'], 0)

    @unittest.skipIf(os.name == 'nt', 'POSIX ancestor symlink fixture')
    def test_native_upload_rejects_cached_file_with_replaced_ancestor_before_http(self):
        identifier = self.submit()
        item = self.task(identifier)['files'][0]
        owned = Path(item['path']).parent
        displaced = self.root / 'displaced-task-directory'
        owned.rename(displaced)
        owned.symlink_to(displaced, target_is_directory=True)
        engine = NativeEngine('http://synthetic.invalid:3000')
        try:
            with patch.object(engine.client, 'request') as request, self.assertRaises(SmokeError):
                engine.upload(str(uuid.uuid4()), item)
            request.assert_not_called()
        finally:
            owned.unlink()
            displaced.rename(owned)

    def test_upload_ack_loss_retains_cursor_and_never_replays_mutation(self):
        identifier = self.submit(count=3)
        engine = self.engines['cluster']
        engine.fail = 'upload'
        self.service.tick()
        task = self.task(identifier)
        engine_id = task['engine_uuid']
        self.assertEqual(task['upload_cursor'], 0)
        self.assertEqual(task['job']['status'], 'held')
        self.assertEqual(task['job']['heldReason'], 'operator')
        self.assertEqual(task['error'], 'engine_submission_uncertain')
        self.assertEqual(len(engine.tasks[engine_id]['files']), 1)
        self.assertFalse(self.fleet.commits)
        before_calls = list(engine.calls)
        self.service.close()
        self.queue.close()
        self.make_queue_service()
        self.service.tick()
        self.assertEqual(engine.calls, before_calls)
        self.assertEqual(self.task(identifier)['engine_uuid'], engine_id)
        self.assertEqual(self.task(identifier)['upload_cursor'], 0)

    def test_restart_resumes_confirmed_upload_cursor_without_reuploading_prior_files(self):
        identifier = self.submit(count=2)
        engine_uuid = self.restart_claimed_task(identifier, 'uploaded', cursor=1, engine_exists=True)
        self.assertEqual(self.service.info(identifier)['status']['code'], 10)
        self.service.tick()
        task = self.task(identifier)
        self.assertEqual(task['phase'], 'processing')
        self.assertEqual(task['engine_uuid'], engine_uuid)
        upload_names = [call[2] for call in self.engines['cluster'].calls if call[0] == 'upload']
        self.assertEqual(upload_names, [task['files'][1]['name']])
        self.assertEqual(sum(call[0] == 'initialize' for call in self.engines['cluster'].calls), 0)
        self.assertEqual(len(self.fleet.commits), 1)

    def test_restart_reconciles_uncertain_init_by_exact_uuid_before_upload(self):
        identifier = self.submit()
        self.restart_claimed_task(identifier, 'init_pending')
        self.assertEqual(self.service.info(identifier)['status']['code'], 10)
        self.service.tick()
        self.assertEqual(self.task(identifier)['phase'], 'processing')
        self.assertEqual(sum(call[0] == 'initialize' for call in self.engines['cluster'].calls), 1)
        self.assertEqual(len(self.fleet.commits), 1)

    def test_restart_initialization_read_outage_backs_off_without_losing_recovery_state(self):
        identifier = self.submit()
        self.restart_claimed_task(identifier, 'init_pending')
        engine = self.engines['cluster']
        engine.read_unavailable = True
        self.service.tick()
        task = self.task(identifier)
        self.assertEqual(task['job']['heldReason'], 'coordinator_restart')
        self.assertEqual(task['phase'], 'init_pending')
        self.assertFalse(any(call[0] in ('initialize', 'upload', 'commit') for call in engine.calls))
        engine.read_unavailable = False
        self.service._backoff[identifier] = (0, 1)
        self.service.tick()
        self.assertEqual(self.task(identifier)['phase'], 'processing')
        self.assertEqual(sum(call[0] == 'initialize' for call in engine.calls), 1)

    def test_restart_resumes_confirmed_initialized_task(self):
        identifier = self.submit()
        self.restart_claimed_task(identifier, 'initialized', engine_exists=True)
        self.service.tick()
        task = self.task(identifier)
        self.assertEqual(task['phase'], 'processing')
        self.assertEqual(sum(call[0] == 'initialize' for call in self.engines['cluster'].calls), 0)
        self.assertEqual(sum(call[0] == 'upload' for call in self.engines['cluster'].calls), 1)
        self.assertEqual(len(self.fleet.commits), 1)

    def test_restart_does_not_replay_ambiguous_upload_mutation(self):
        identifier = self.submit()
        self.restart_claimed_task(identifier, 'upload_pending', engine_exists=True)
        self.service.tick()
        task = self.task(identifier)
        self.assertEqual(task['job']['status'], 'held')
        self.assertEqual(task['job']['heldReason'], 'operator')
        self.assertEqual(task['error'], 'submission_interrupted')
        self.assertEqual(self.service.info(identifier)['status']['code'], 30)
        self.assertFalse(any(call[0] in ('upload', 'commit', 'initialize')
                             for call in self.engines['cluster'].calls))

    def test_engine_read_outage_backs_off_and_retains_slot_then_recovers(self):
        first = self.submit()
        second = self.submit()
        self.service.tick()
        self.assertEqual(self.task(first)['node_id'], 'cluster')
        self.assertEqual(self.task(second)['node_id'], 'main')
        self.engines['cluster'].read_unavailable = True
        self.service.tick()
        initial = self.service._backoff[first]
        self.service.tick()
        self.assertEqual(self.service._backoff[first], initial)
        self.assertEqual(self.task(first)['job']['status'], 'running')
        self.assertEqual(self.task(second)['job']['status'], 'running')
        self.finish(first)
        self.engines['cluster'].read_unavailable = False
        self.service._backoff[first] = (0, initial[1])
        self.service.tick()
        self.assertEqual(self.service.info(first)['status']['code'], 40)
        self.assertEqual(self.task(second)['node_id'], 'main')
        self.assertEqual(self.fleet.max_active, 2)

    def test_repeated_public_commit_never_initializes_or_executes_twice(self):
        identifier = self.submit()
        self.service.commit(identifier)
        self.service.tick()
        self.service.commit(identifier)
        self.service.tick()
        self.assertEqual(len(self.fleet.commits), 1)
        self.assertEqual(sum(c[0] == 'initialize' for c in self.engines['cluster'].calls), 1)

    def test_native_info_exposes_waiting_reason_and_assigned_node(self):
        identifier = self.submit()
        queued = self.service.info(identifier)
        self.assertEqual(queued['ledgetopQueueState'], 'waiting_for_dispatch')
        self.assertNotIn('ledgetopNodeId', queued)
        self.service.store.update(identifier, phase='waiting_node', error='no_eligible_node')
        waiting = self.service.info(identifier)
        self.assertEqual(waiting['ledgetopQueueReason'], 'waiting_node_capacity')
        self.service.tick()
        assigned = self.service.info(identifier)
        self.assertEqual(assigned['ledgetopNodeId'], 'cluster')
        self.assertNotIn('ledgetopQueueState', assigned)
        self.assertNotIn('ledgetopHeld', assigned)

    def test_lost_init_or_upload_ack_holds_slot_and_never_replays(self):
        for failure in ('initialize', 'upload'):
            with self.subTest(failure=failure):
                identifier = self.submit()
                self.engines['cluster'].fail = failure
                self.service.tick()
                self.assertEqual(self.task(identifier)['job']['status'], 'held')
                before = list(self.engines['cluster'].calls)
                self.service.tick()
                self.assertEqual(self.engines['cluster'].calls, before)
                self.assertEqual(self.service.info(identifier)['status']['code'], 30)
                # Resolve only the fake's known-not-started engine so the next
                # independent subcase can use this shared test fixture.
                job = self.task(identifier)['job']
                self.queue.operator(job['id'], 'resolve', {'note': 'synthetic engine never committed',
                                                         'workerStopped': True})
                self.engines['cluster'].fail = None

    def test_lost_commit_ack_polls_known_uuid_without_replay_and_completes(self):
        identifier = self.submit()
        self.engines['cluster'].fail = 'commit'
        self.service.tick()
        self.assertIn(self.task(identifier)['phase'], ('commit_pending', 'processing'))
        self.assertEqual(self.task(identifier)['job']['status'], 'running')
        self.finish(identifier)
        self.service.tick()
        self.assertEqual(self.service.info(identifier)['status']['code'], 40)
        self.assertEqual(len(self.fleet.commits), 1)
        self.assertEqual(sum(c[0] == 'commit' for c in self.engines['cluster'].calls), 1)

    def test_running_cancel_does_not_release_slot_until_engine_reports_50(self):
        identifier = self.submit()
        next_id = self.submit()
        third_id = self.submit()
        self.service.tick()
        self.service.cancel(identifier)
        self.service.cancel(identifier)
        self.assertEqual(self.task(identifier)['job']['status'], 'running')
        self.assertEqual(self.task(next_id)['node_id'], 'main')
        self.assertIsNone(self.task(third_id)['node_id'])
        self.service.tick()
        self.assertIsNone(self.task(third_id)['node_id'])
        self.assertEqual(sum(c[0] == 'cancel' for c in self.engines['cluster'].calls), 1)
        self.finish(identifier, 50)
        self.service.tick()
        self.assertEqual(self.service.info(identifier)['status']['code'], 50)
        self.assertEqual(self.task(third_id)['node_id'], 'cluster')
        self.assertEqual(self.fleet.max_active, 2)

    def test_lost_commit_ack_queued_upstream_retains_slot_until_later_completion(self):
        identifier = self.submit()
        self.engines['cluster'].fail = 'commit'
        self.service.tick()
        task = self.task(identifier)
        self.engines['cluster'].tasks[task['engine_uuid']]['status']['code'] = 10
        self.service.tick()
        self.assertEqual(self.task(identifier)['job']['status'], 'running')
        self.assertIn(self.task(identifier)['phase'], ('commit_pending', 'processing'))
        self.engines['cluster'].tasks[task['engine_uuid']]['status']['code'] = 20
        self.service.tick()
        self.finish(identifier)
        self.service.tick()
        self.assertEqual(self.service.info(identifier)['status']['code'], 40)
        self.assertEqual(sum(c[0] == 'commit' for c in self.engines['cluster'].calls), 1)

    def test_slow_upload_turn_yields_to_free_node_priority_and_polling(self):
        self.set_cluster_max_photos(2)
        self.service._upload_files_per_turn = 2
        self.service._upload_seconds_per_turn = 1000
        large = self.submit(count=9)
        entered, release = threading.Event(), threading.Event()
        errors = []
        engine = self.engines['main']
        original_upload = engine.upload
        def slow_upload(engine_id, item):
            entered.set()
            if not release.wait(5):raise AssertionError('fixture upload deadline')
            return original_upload(engine_id, item)
        def run():
            try:self.service.tick()
            except BaseException as error:errors.append(error)
        thread = threading.Thread(target=run)
        with patch.object(engine, 'upload', side_effect=slow_upload):
            try:
                thread.start()
                self.assertTrue(entered.wait(2))
                small = self.submit()
            finally:
                release.set()
                thread.join(5)
                self.assertFalse(thread.is_alive(), 'owned fixture thread leaked')
        self.assertFalse(errors)
        self.assertEqual(self.task(large)['upload_cursor'], 2)
        self.assertEqual(self.task(large)['node_id'], 'main')
        self.assertIsNone(self.task(small)['node_id'])
        self.service.tick()
        self.assertEqual(self.task(large)['upload_cursor'], 4)
        self.assertEqual(self.task(small)['node_id'], 'cluster')
        small_task = self.task(small)
        self.engines['cluster'].tasks[small_task['engine_uuid']]['progress'] = 67
        staging = self.submit(environment='staging')
        production = self.submit()
        self.service.tick()
        self.assertEqual(self.task(large)['upload_cursor'], 6)
        self.assertEqual(self.task(small)['progress'], 67)
        self.assertIsNone(self.task(staging)['node_id'])
        self.assertIsNone(self.task(production)['node_id'])
        self.finish(small)
        self.service.tick()
        self.assertEqual(self.task(large)['upload_cursor'], 8)
        self.assertEqual(self.task(production)['node_id'], 'cluster')
        self.assertIsNone(self.task(staging)['node_id'])
        running = [job for job in self.queue.list() if job['status'] in ('running', 'held')]
        self.assertEqual(sorted(job['nodeId'] for job in running), ['cluster', 'main'])
        self.assertFalse(any(call[0] == 'commit' for call in engine.calls))

    def test_upload_continuations_materialize_manifest_only_once(self):
        identifier = self.submit(count=11)
        self.service._upload_seconds_per_turn = 1000
        with patch.object(self.service.store, '_task', wraps=self.service.store._task) as full:
            cursors = []
            for turn in range(10):
                self.service.tick()
                state = self.service.store.task_state(identifier)
                cursors.append(state['upload_cursor'])
                if state['phase'] == 'processing':break
            else:self.fail('bounded upload did not finish')
            self.assertEqual(full.call_count, 1)
        self.assertEqual(cursors, [4, 8, 11])
        self.assertNotIn(identifier, self.service._upload_manifests)
        self.assertEqual(len(self.fleet.commits), 1)

    def test_turn_time_budget_yields_only_after_acknowledged_file(self):
        identifier = self.submit(count=3)
        clock = [0.0]
        engine = self.engines['cluster']
        original_upload = engine.upload
        def slow_upload(engine_id, item):
            original_upload(engine_id, item)
            clock[0] += 1.1
        with patch('processing.viewer_service.time.monotonic', side_effect=lambda:clock[0]), \
             patch.object(engine, 'upload', side_effect=slow_upload):
            self.service.tick()
        self.assertEqual(self.task(identifier)['phase'], 'uploaded')
        self.assertEqual(self.task(identifier)['upload_cursor'], 1)
        self.assertFalse(self.fleet.commits)

    def test_slow_last_file_yields_before_commit_without_reupload(self):
        identifier = self.submit()
        clock = [0.0]
        engine = self.engines['cluster']
        original_upload = engine.upload
        def slow_upload(engine_id, item):
            original_upload(engine_id, item)
            clock[0] += 1.1
        with patch('processing.viewer_service.time.monotonic', side_effect=lambda:clock[0]), \
             patch.object(engine, 'upload', side_effect=slow_upload):
            self.service.tick()
            self.assertEqual(self.task(identifier)['phase'], 'uploaded')
            self.assertEqual(self.task(identifier)['upload_cursor'], 1)
            self.assertFalse(self.fleet.commits)
            self.service.tick()
        self.assertEqual(sum(call[0] == 'upload' for call in engine.calls), 1)
        self.assertEqual(len(self.fleet.commits), 1)
        self.assertEqual(self.task(identifier)['phase'], 'processing')

    def test_stop_during_upload_ack_persists_cursor_and_resumes_exact_engine(self):
        identifier = self.submit(count=6)
        engine = self.engines['cluster']
        original_upload = engine.upload
        entered, release = threading.Event(), threading.Event()
        errors = []
        def upload(engine_id, item):
            original_upload(engine_id, item)
            entered.set()
            if not release.wait(5):raise AssertionError('fixture ACK deadline')
        def run():
            try:self.service.tick()
            except BaseException as error:errors.append(error)
        thread = threading.Thread(target=run)
        with patch.object(engine, 'upload', side_effect=upload):
            try:
                thread.start()
                self.assertTrue(entered.wait(2))
                self.service._stop.set()
            finally:
                release.set()
                thread.join(5)
                self.assertFalse(thread.is_alive(), 'owned fixture thread leaked')
        self.assertFalse(errors)
        task = self.task(identifier)
        self.assertEqual((task['phase'], task['upload_cursor']), ('uploaded', 1))
        self.assertFalse(self.fleet.commits)
        original_engine = task['engine_uuid']
        self.service.close()
        self.queue.close()
        self.make_queue_service()
        for turn in range(5):
            self.service.tick()
            if self.task(identifier)['phase'] == 'processing':break
        else:self.fail('confirmed cursor did not resume')
        self.assertEqual(self.task(identifier)['engine_uuid'], original_engine)
        self.assertEqual(sum(call[0] == 'initialize' for call in engine.calls), 1)
        uploads = [call[2] for call in engine.calls if call[0] == 'upload']
        self.assertEqual(len(uploads), 6)
        self.assertEqual(len(set(uploads)), 6)
        self.assertEqual(len(self.fleet.commits), 1)

    def assert_stop_checkpoint_resumes_once(self, stop_phase):
        identifier = self.submit()
        original_update = self.service.store.update
        stopped = []
        def update(task_id, **fields):
            result = original_update(task_id, **fields)
            if fields.get('phase') == stop_phase and not stopped:
                stopped.append(True)
                self.service._stop.set()
            return result
        with patch.object(self.service.store, 'update', side_effect=update):
            self.service.tick()
        task = self.task(identifier)
        self.assertEqual(task['phase'], 'uploaded')
        expected_cursor = 0 if stop_phase == 'upload_pending' else 1
        self.assertEqual(task['upload_cursor'], expected_cursor)
        self.assertFalse(self.fleet.commits)
        engine = self.engines['cluster']
        self.assertEqual(sum(call[0] == 'upload' for call in engine.calls), expected_cursor)
        original_engine = task['engine_uuid']
        self.service.close()
        self.queue.close()
        self.make_queue_service()
        self.service.tick()
        self.assertEqual(self.task(identifier)['phase'], 'processing')
        self.assertEqual(self.task(identifier)['engine_uuid'], original_engine)
        self.assertEqual(sum(call[0] == 'upload' for call in engine.calls), 1)
        self.assertEqual(sum(call[0] == 'initialize' for call in engine.calls), 1)
        self.assertEqual(len(self.fleet.commits), 1)

    def test_stop_after_pending_before_http_is_known_unattempted(self):
        self.assert_stop_checkpoint_resumes_once('upload_pending')

    def test_stop_after_last_upload_ack_defers_commit(self):
        self.assert_stop_checkpoint_resumes_once('uploaded')

    def test_stop_after_commit_intent_before_http_is_known_unattempted(self):
        self.assert_stop_checkpoint_resumes_once('commit_pending')

    def test_stop_after_commit_ack_preserves_accepted_commit_without_replay(self):
        identifier = self.submit()
        engine = self.engines['cluster']
        original_action = engine.action
        def action(action_name, engine_id):
            result = original_action(action_name, engine_id)
            if action_name == 'commit':self.service._stop.set()
            return result
        with patch.object(engine, 'action', side_effect=action):self.service.tick()
        self.assertEqual(self.task(identifier)['phase'], 'awaiting_engine_start')
        self.service.close()
        self.queue.close()
        self.make_queue_service()
        self.service.tick()
        self.assertEqual(self.task(identifier)['phase'], 'processing')
        self.assertEqual(sum(call[0] == 'commit' for call in engine.calls), 1)
        self.assertEqual(sum(call[0] == 'initialize' for call in engine.calls), 1)

    def test_commit_ack_loss_on_later_turn_reconciles_without_replay(self):
        identifier = self.submit(count=6)
        self.service._upload_seconds_per_turn = 1000
        self.service.tick()
        self.assertEqual(self.task(identifier)['upload_cursor'], 4)
        engine = self.engines['cluster']
        engine.fail = 'commit'
        self.service.tick()
        uncertain = self.task(identifier)
        self.assertEqual(uncertain['phase'], 'commit_pending')
        self.assertEqual(uncertain['error'], 'commit_ack_uncertain')
        self.assertEqual(uncertain['job']['status'], 'running')
        self.assertEqual(len(self.fleet.commits), 1)
        engine.fail = None
        self.service.tick()
        self.assertEqual(self.task(identifier)['phase'], 'processing')
        self.assertEqual(self.task(identifier)['engine_uuid'], uncertain['engine_uuid'])
        self.assertEqual(len(self.fleet.commits), 1)
        self.assertNotIn(identifier, self.service._upload_manifests)

    def test_dispatch_loop_waits_only_when_no_upload_progress(self):
        waits = []
        def wait(delay):
            waits.append(delay)
            if len(waits) == 2:self.service._stop.set()
        with patch.object(self.service, 'tick', side_effect=[True, False]), \
             patch.object(self.service._stop, 'wait', side_effect=wait):
            self.service._run()
        self.assertEqual(waits, [0, 2])

    def test_completed_download_proceeds_while_another_upload_holds_scheduler(self):
        completed = self.submit()
        self.service.tick()
        self.finish(completed)
        self.service.tick()
        self.submit(count=2)
        engine = self.engines['cluster']
        original_upload = engine.upload
        entered, release, downloaded = threading.Event(), threading.Event(), threading.Event()
        errors, results = [], []
        def upload(identifier, item):
            entered.set()
            if not release.wait(5):
                raise AssertionError('fixture upload release deadline')
            return original_upload(identifier, item)
        def run(function):
            try:function()
            except BaseException as error:errors.append(error)
        def read_result():
            stream, length = self.service.download(completed)
            with stream:results.append((stream.read(), length))
            downloaded.set()
        uploader = threading.Thread(target=lambda:run(self.service.tick))
        reader = threading.Thread(target=lambda:run(read_result))
        with patch.object(engine, 'upload', side_effect=upload):
            try:
                uploader.start()
                self.assertTrue(entered.wait(2))
                reader.start()
                # This must finish BEFORE the scheduler's upload is released.
                self.assertTrue(downloaded.wait(2), 'result waited on unrelated upload')
            finally:
                release.set()
                for thread in (uploader, reader):
                    if thread.ident is not None:thread.join(5)
                    self.assertFalse(thread.is_alive(), 'owned fixture thread leaked')
        self.assertFalse(errors)
        self.assertEqual(results, [(engine.archive, len(engine.archive))])
        self.assertEqual(engine.download_calls, 1)

    def test_concurrent_same_result_requests_capture_only_once(self):
        identifier = self.submit()
        self.service.tick()
        self.finish(identifier)
        self.service.tick()
        engine = self.engines['cluster']
        original_download = engine.download
        entered, release, second_entered = threading.Event(), threading.Event(), threading.Event()
        results, errors = [], []
        def download(engine_id):
            response = original_download(engine_id)
            original_read = response.read
            def read(length=-1):
                entered.set()
                if not release.wait(5):raise AssertionError('fixture capture release deadline')
                return original_read(length)
            response.read = read
            return response
        def reader(second=False):
            if second:second_entered.set()
            try:
                stream, length = self.service.download(identifier)
                with stream:results.append((stream.read(), length))
            except BaseException as error:errors.append(error)
        readers = [threading.Thread(target=reader), threading.Thread(target=lambda:reader(True))]
        with patch.object(engine, 'download', side_effect=download):
            try:
                readers[0].start()
                self.assertTrue(entered.wait(2))
                readers[1].start()
                self.assertTrue(second_entered.wait(2))
                self.assertEqual(engine.download_calls, 1)
            finally:
                release.set()
                for thread in readers:
                    if thread.ident is not None:thread.join(5)
                    self.assertFalse(thread.is_alive(), 'owned fixture thread leaked')
        self.assertFalse(errors)
        self.assertEqual(results, [(engine.archive, len(engine.archive))] * 2)
        self.assertEqual(engine.download_calls, 1)

    def test_waiting_download_rechecks_completion_after_same_uuid_reset(self):
        self.assert_waiting_download_rejects_reset(False)

    def test_waiting_download_rejects_already_completed_replacement_generation(self):
        self.assert_waiting_download_rejects_reset(True)

    def assert_waiting_download_rejects_reset(self, complete_replacement):
        identifier = self.submit()
        self.service.tick()
        self.finish(identifier)
        self.service.tick()
        original = self.task(identifier)
        engine = self.engines['cluster']
        capture_lock = threading.Lock()
        with self.service._downloads_lock:self.service._downloads[identifier] = capture_lock
        observed = threading.Event()
        errors = []
        original_task = self.service.store.task
        def task(task_id):
            result = original_task(task_id)
            if threading.current_thread().name == 'waiting-result':observed.set()
            return result
        def reader():
            try:
                stream, _ = self.service.download(identifier)
                stream.close()
            except BaseException as error:errors.append(error)
        thread = threading.Thread(target=reader, name='waiting-result')
        capture_lock.acquire()
        with patch.object(self.service.store, 'task', side_effect=task):
            try:
                thread.start()
                self.assertTrue(observed.wait(2))
                self.service.remove(identifier)
                self.service.initialize(identifier, 'Synthetic survey', REQUEST_OPTIONS, None)
                self.upload(identifier)
                self.service.commit(identifier)
                if complete_replacement:
                    self.service.tick()
                    self.finish(identifier)
                    self.service.tick()
                    self.assertEqual(self.task(identifier)['job']['status'], 'succeeded')
            finally:
                capture_lock.release()
                thread.join(5)
                self.assertFalse(thread.is_alive(), 'owned fixture thread leaked')
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], Conflict)
        self.assertEqual(engine.download_calls, 0)
        current = self.task(identifier)
        self.assertEqual(current['generation'], original['generation'] + 1)
        self.assertIsNone(current['archive_path'])
        self.assertTrue(Path(original['files'][0]['path']).is_file())

    def test_legacy_digest_update_cannot_write_replacement_after_precheck(self):
        identifier = self.submit()
        self.service.tick()
        self.finish(identifier)
        self.service.tick()
        original = self.task(identifier)
        archive = Path(original['directory']) / 'all.zip'
        archive.write_bytes(self.engines['cluster'].archive)
        # Synthetic legacy state: a retained path predates stored archive digest.
        self.service.store.update(identifier, archive_path=str(archive))
        original_update = self.service.store.update
        replaced = []
        def reset_before_write(task_id, **fields):
            if fields.get('archive_sha256') and not replaced:
                replaced.append(True)
                self.service.remove(identifier)
                self.service.initialize(identifier, 'Synthetic survey', REQUEST_OPTIONS, None)
                self.upload(identifier)
                self.service.commit(identifier)
                self.service.tick()
                self.finish(identifier)
                self.service.tick()
            return original_update(task_id, **fields)
        with patch.object(self.service.store, 'update', side_effect=reset_before_write), \
             self.assertRaisesRegex(Conflict, 'identity changed'):
            self.service.download(identifier)
        current = self.task(identifier)
        self.assertEqual(current['generation'], original['generation'] + 1)
        self.assertEqual(current['job']['status'], 'succeeded')
        self.assertIsNone(current['archive_sha256'])
        self.assertIsNone(current['archive_path'])
        self.assertEqual(archive.read_bytes(), self.engines['cluster'].archive)
        self.assertTrue(Path(original['files'][0]['path']).is_file())
        self.assertEqual(self.engines['cluster'].download_calls, 0)

    def test_download_twice_matches_hash_and_retains_archive_and_inputs(self):
        identifier = self.submit()
        self.service.tick()
        self.finish(identifier)
        self.service.tick()
        streams = []
        for _ in range(2):
            stream, length = self.service.download(identifier)
            with stream:
                body = stream.read()
            self.assertEqual(length, len(body))
            streams.append(hashlib.sha256(body).hexdigest())
        self.assertEqual(streams, [hashlib.sha256(self.engines['cluster'].archive).hexdigest()] * 2)
        self.assertEqual(self.engines['cluster'].download_calls, 1)
        task = self.task(identifier)
        self.service.remove(identifier)
        self.assertTrue(Path(task['archive_path']).is_file())
        self.assertTrue(Path(task['files'][0]['path']).is_file())

    def test_viewer_acceptance_is_hash_bound_durable_and_idempotent(self):
        identifier = self.submit(environment='staging')
        self.service.tick()
        self.finish(identifier)
        self.service.tick()
        stream, _ = self.service.download(identifier)
        with stream as result:
            result.read()
        receipt = dict(eventId='processing-ready-attempt-1',
            providerTaskId=identifier, attemptId='attempt-1',
            archiveSha256=hashlib.sha256(self.engines['cluster'].archive).hexdigest(),
            resultModelId='model-1', resultModelVersionId='version-1',
            ingestedAt='2026-11-08T12:00:00Z')
        first = self.service.accept_viewer_delivery(identifier, 'staging', receipt)
        # Reopen the durable queue and task store, not just another TaskStore
        # wrapper over the same live Queue object, before replaying the ACK.
        self.service.close()
        self.queue.close()
        self.make_queue_service()
        second = self.service.accept_viewer_delivery(identifier, 'staging', receipt)
        self.assertEqual(first, {'accepted': True, 'replayed': False, 'eventId': receipt['eventId']})
        self.assertEqual(second, {'accepted': True, 'replayed': True, 'eventId': receipt['eventId']})
        self.assertEqual(self.task(identifier)['archive_sha256'], receipt['archiveSha256'])
        with self.assertRaises(Conflict):
            self.service.accept_viewer_delivery(identifier, 'production', receipt)
        changed = dict(receipt, archiveSha256='0' * 64)
        with self.assertRaises(Conflict):
            self.service.accept_viewer_delivery(identifier, 'staging', changed)

    def test_viewer_acceptance_rehashes_retained_archive_before_first_ack(self):
        identifier = self.submit(environment='staging')
        self.service.tick()
        self.finish(identifier)
        self.service.tick()
        stream, _ = self.service.download(identifier)
        with stream as result:
            result.read()
        task = self.task(identifier)
        expected = hashlib.sha256(self.engines['cluster'].archive).hexdigest()
        with Path(task['archive_path']).open('r+b') as result:
            first = result.read(1)
            result.seek(0)
            result.write(bytes([first[0] ^ 1]))
            result.flush()
            os.fsync(result.fileno())
        receipt = dict(eventId='processing-ready-tampered-attempt-1',
            providerTaskId=identifier, attemptId='attempt-tampered-1',
            archiveSha256=expected, resultModelId='model-tampered',
            resultModelVersionId='version-tampered', ingestedAt='2026-11-08T12:00:00Z')
        with self.assertRaisesRegex(Conflict, 'retained archive bytes differ'):
            self.service.accept_viewer_delivery(identifier, 'staging', receipt)
        with self.service.store.queue._db() as db:
            row = db.execute('SELECT 1 FROM viewer_delivery_acceptances WHERE uuid=?',
                              (identifier,)).fetchone()
        self.assertIsNone(row)

    def test_viewer_acceptance_rejects_archive_replacement_after_hash(self):
        identifier = self.submit(environment='staging')
        self.service.tick()
        self.finish(identifier)
        self.service.tick()
        stream, _ = self.service.download(identifier)
        with stream as result:
            result.read()
        archive = Path(self.task(identifier)['archive_path'])
        expected = hashlib.sha256(self.engines['cluster'].archive).hexdigest()
        original_hash = TaskStore._hash_retained_archive

        def hash_then_replace(path, expected_stat):
            value = original_hash(path, expected_stat)
            original = path.stat()
            replacement = path.with_name('replacement.zip')
            replacement.write_bytes(path.read_bytes())
            os.utime(replacement, ns=(original.st_atime_ns, original.st_mtime_ns))
            replacement_stat = replacement.stat()
            self.assertEqual(replacement_stat.st_size, original.st_size)
            self.assertEqual(replacement_stat.st_mtime_ns, original.st_mtime_ns)
            self.assertNotEqual((replacement_stat.st_dev, replacement_stat.st_ino),
                                (original.st_dev, original.st_ino))
            os.replace(replacement, path)
            return value

        receipt = dict(eventId='processing-ready-replaced-attempt-1',
            providerTaskId=identifier, attemptId='attempt-replaced-1',
            archiveSha256=expected, resultModelId='model-replaced',
            resultModelVersionId='version-replaced', ingestedAt='2026-11-08T12:00:00Z')
        with patch.object(TaskStore, '_hash_retained_archive', side_effect=hash_then_replace):
            with self.assertRaisesRegex(Conflict, 'retained archive changed before acceptance'):
                self.service.accept_viewer_delivery(identifier, 'staging', receipt)
        with self.service.store.queue._db() as db:
            row = db.execute('SELECT 1 FROM viewer_delivery_acceptances WHERE uuid=?',
                              (identifier,)).fetchone()
        self.assertIsNone(row)

    def test_interrupted_archive_get_can_retry_without_new_execution(self):
        identifier = self.submit()
        self.service.tick()
        self.finish(identifier)
        self.service.tick()
        self.engines['cluster'].interrupt_download_once = True
        with self.assertRaises((EngineUnavailable, OSError, Conflict)):
            self.service.download(identifier)
        stream, _ = self.service.download(identifier)
        with stream:
            body = stream.read()
        self.assertEqual(hashlib.sha256(body).hexdigest(), hashlib.sha256(self.engines['cluster'].archive).hexdigest())
        self.assertEqual(self.engines['cluster'].download_calls, 2)
        self.assertEqual(len(self.fleet.commits), 1)

    def test_reset_public_uuid_assigns_new_private_engine_uuid(self):
        identifier = self.submit()
        self.service.tick()
        first_engine_uuid = self.task(identifier)['engine_uuid']
        self.finish(identifier)
        self.service.tick()
        self.service.remove(identifier)
        self.service.initialize(identifier, 'Retry survey', REQUEST_OPTIONS, None, 'production')
        self.upload(identifier)
        self.service.commit(identifier)
        self.service.tick()
        self.assertNotEqual(self.task(identifier)['engine_uuid'], first_engine_uuid)
        self.assertEqual(len(self.fleet.commits), 2)
        self.assertEqual(len(self.engines['cluster'].tasks), 2)

    def test_http200_asset_not_ready_json_is_not_cached_as_zip(self):
        identifier = self.submit()
        self.service.tick()
        self.finish(identifier)
        self.service.tick()
        engine = self.engines['cluster']
        expected = engine.archive
        engine.archive = b'{"error":"Asset not ready"}'
        with self.assertRaises(EngineUnavailable):
            self.service.download(identifier)
        self.assertIsNone(self.task(identifier)['archive_path'])
        engine.archive = expected
        stream, length = self.service.download(identifier)
        with stream:
            self.assertEqual(stream.read(), expected)
        self.assertEqual(length, len(expected))
        self.assertEqual(len(self.fleet.commits), 1)

    def test_dynamic_options_removed_after_enqueue_prevent_dispatch(self):
        identifier = self.submit()
        self.option_catalog = [item for item in self.option_catalog if item['name'] != 'pc-ept']
        self.service.tick()
        self.assertEqual(self.task(identifier)['job']['status'], 'queued')
        self.assertEqual(self.task(identifier)['error'], 'options_unavailable')
        self.assertFalse(self.fleet.commits)
        with self.assertRaises(ValueError):
            self.service.initialize(str(uuid.uuid4()), options=[{'name': 'unsupported', 'value': True}])

    def test_native_output_cursor_preserves_blank_and_comma_records(self):
        identifier = self.submit()
        self.service.tick()
        self.assertEqual(self.service.output(identifier, 1), ['', 'comma,record'])
        self.engines['cluster'].output_unavailable = True
        self.service.store.update(identifier, output_lines=['retained output'])
        self.assertEqual(self.service.output(identifier, 0), ['retained output'])

    def test_output_prefers_engine_bounded_method_without_generic_read(self):
        identifier = self.submit()
        self.service.tick()
        engine = self.engines['cluster']
        calls = []
        engine.output = lambda task_id, line: calls.append((task_id, line)) or ['', 'unicode 🌳']
        before = list(engine.calls)
        self.assertEqual(self.service.output(identifier, 17), ['', 'unicode 🌳'])
        self.assertEqual(calls, [(self.task(identifier)['engine_uuid'], 17)])
        self.assertEqual(engine.calls, before)


if __name__ == '__main__':
    unittest.main()
