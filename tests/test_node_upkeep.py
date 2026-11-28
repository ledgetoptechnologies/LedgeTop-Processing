"""Node upkeep: cleanup only after Viewer acceptance + 24h, and disk-aware admission.

Synthetic queue/store and fake engines from test_viewer_service. No network.
"""

from datetime import datetime, timedelta, timezone
import hashlib
from pathlib import Path
import unittest

from processing.maintenance import Conflict
from processing.viewer_service import ViewerService, node_free_bytes
from tests import test_viewer_service as base


def _remove(self, identifier):
    self.calls.append(('remove', identifier))
    return 'removed' if self.tasks.pop(identifier, None) is not None else 'absent'


base.FakeEngine.remove = _remove


class Fixture(base.ViewerServiceTests):
    """Reuses the fixture only; its own tests are not collected here."""


for _name in [name for name in dir(base.ViewerServiceTests) if name.startswith('test_')]:
    setattr(Fixture, _name, None)


class UpkeepTests(Fixture):
    def setUp(self):
        super().setUp()
        self.free = {}
        self.service.disk_free = lambda node: self.free.get(node.node_id)

    def completed(self, environment='production'):
        identifier = self.submit(environment=environment)
        self.service.tick()
        self.finish(identifier)
        self.service.tick()
        stream, _ = self.service.download(identifier)
        with stream as result:
            result.read()
        return identifier

    def accept(self, identifier, environment='production'):
        receipt = dict(eventId='ready-' + identifier, providerTaskId=identifier,
                       attemptId='attempt-' + identifier,
                       archiveSha256=hashlib.sha256(self.engines['cluster'].archive).hexdigest(),
                       resultModelId='model-1', resultModelVersionId='version-1',
                       ingestedAt='2026-11-28T12:00:00Z')
        self.service.accept_viewer_delivery(identifier, environment, receipt)

    @staticmethod
    def later(hours):
        return datetime.now(timezone.utc) + timedelta(hours=hours)

    def assert_kept(self, identifier):
        task = self.task(identifier)
        self.assertIn(task['engine_uuid'], self.engines[task['node_id']].tasks)
        self.assertTrue(Path(task['archive_path']).is_file())
        self.assertTrue(Path(task['files'][0]['path']).is_file())
        return task

    def assert_cleaned(self, task):
        self.assertNotIn(task['engine_uuid'], self.engines[task['node_id']].tasks)
        self.assertFalse(Path(task['archive_path']).exists())
        self.assertFalse(Path(task['files'][0]['path']).exists())

    def test_cleanup_waits_24_hours_after_viewer_acceptance(self):
        identifier = self.completed()
        self.accept(identifier)
        self.assertEqual(self.service.cleanup_once(now=self.later(23)), [])
        task = self.assert_kept(identifier)
        self.assertEqual(self.service.cleanup_once(now=self.later(25)), [identifier])
        self.assert_cleaned(task)
        # Idempotent, and a cleaned result can no longer be downloaded.
        self.assertEqual(self.service.cleanup_once(now=self.later(48)), [])
        with self.assertRaises(Conflict):
            self.service.download(identifier)
        # The Viewer can still read the task's status.
        self.assertEqual(self.service.info(identifier)['status']['code'], 40)

    def test_coordinator_completion_alone_never_deletes(self):
        identifier = self.completed()
        self.assertEqual(self.service.cleanup_once(now=self.later(24 * 30)), [])
        self.assert_kept(identifier)

    def test_archive_that_no_longer_matches_the_receipt_is_kept(self):
        identifier = self.completed()
        self.accept(identifier)
        archive = Path(self.task(identifier)['archive_path'])
        archive.write_bytes(archive.read_bytes() + b'changed')
        self.assertEqual(self.service.cleanup_once(now=self.later(25)), [])
        self.assert_kept(identifier)
        # Not fenced: the result can still be read for inspection.
        stream, _ = self.service.download(identifier)
        stream.close()

    def test_active_download_holds_cleanup_until_it_closes(self):
        identifier = self.completed()
        self.accept(identifier)
        stream, _ = self.service.download(identifier)
        self.assertEqual(self.service.cleanup_once(now=self.later(25)), [])
        task = self.assert_kept(identifier)
        stream.close()
        self.assertEqual(self.service.cleanup_once(now=self.later(25)), [identifier])
        self.assert_cleaned(task)

    def test_viewer_remove_cleans_24_hours_later_without_a_receipt(self):
        identifier = self.completed()
        task = self.task(identifier)
        self.service.remove(identifier)
        self.assertEqual(self.service.cleanup_once(now=self.later(23)), [])
        self.assertTrue(Path(task['archive_path']).is_file())
        self.assertEqual(self.service.cleanup_once(now=self.later(25)), [identifier])
        self.assert_cleaned(task)

    def test_running_job_is_never_cleaned_even_if_removed_later(self):
        identifier = self.submit()
        self.service.tick()
        with self.assertRaises(Conflict):
            self.service.remove(identifier)
        self.assertEqual(self.service.cleanup_once(now=self.later(24 * 30)), [])
        task = self.task(identifier)
        self.assertIn(task['engine_uuid'], self.engines[task['node_id']].tasks)

    def test_engine_task_already_gone_still_cleans_spool(self):
        identifier = self.completed()
        self.accept(identifier)
        task = self.task(identifier)
        self.engines[task['node_id']].tasks.pop(task['engine_uuid'])
        self.assertEqual(self.service.cleanup_once(now=self.later(25)), [identifier])
        self.assert_cleaned(task)

    def test_engine_removal_failure_keeps_spool_and_retries(self):
        identifier = self.completed()
        self.accept(identifier)
        task = self.task(identifier)
        engine = self.engines[task['node_id']]

        def unavailable(_identifier):
            raise OSError('synthetic node down')
        engine.remove = unavailable
        self.assertEqual(self.service.cleanup_once(now=self.later(25)), [])
        self.assertTrue(Path(task['archive_path']).is_file())
        del engine.remove
        self.assertEqual(self.service.cleanup_once(now=self.later(25)), [identifier])
        self.assert_cleaned(task)

    def test_job_waits_when_node_disk_is_short_then_runs(self):
        # 3 photos need 3 x 50 MiB + 20 GiB margin.
        self.free = {'cluster': 20 * 1024 ** 3, 'main': 20 * 1024 ** 3}
        identifier = self.submit(count=3)
        self.service.tick()
        self.assertEqual(self.task(identifier)['job']['status'], 'queued')
        self.assertEqual(self.service.info(identifier)['ledgetopQueueReason'], 'waiting_node_disk')
        self.free['main'] = 21 * 1024 ** 3
        self.service.tick()
        self.assertEqual(self.task(identifier)['node_id'], 'main')

    def test_unknown_free_space_does_not_block_processing(self):
        identifier = self.submit()
        self.service.tick()
        self.assertEqual(self.task(identifier)['job']['status'], 'running')


    def test_interrupted_spool_deletion_resumes_without_the_deleted_archive(self):
        identifier = self.completed()
        self.accept(identifier)
        task = self.task(identifier)
        original = self.service.store.finish_cleanup

        def crash_after_archive(uuid, generation):
            Path(task['archive_path']).unlink()
            raise OSError('synthetic crash mid-deletion')
        self.service.store.finish_cleanup = crash_after_archive
        self.assertEqual(self.service.cleanup_once(now=self.later(25)), [])
        self.service.store.finish_cleanup = original
        self.assertEqual(self.service.cleanup_once(now=self.later(25)), [identifier])
        self.assert_cleaned(task)

    def test_disk_wait_reason_clears_once_disk_frees(self):
        self.free = {'cluster': 1, 'main': 1}
        waiting = self.submit()
        self.service.tick()
        self.assertEqual(self.service.info(waiting)['ledgetopQueueReason'], 'waiting_node_disk')
        self.free = {}
        self.unavailable = {'cluster', 'main'}
        self.service.tick()
        self.unavailable = set()
        self.busy = {'cluster': 1, 'main': 1}
        self.service.tick()
        self.assertEqual(self.service.info(waiting)['ledgetopQueueReason'], 'waiting_node_capacity')


class NodeFreeBytesTests(unittest.TestCase):
    def test_reads_root_filesystem_from_node_exporter_text(self):
        text = ('# HELP x\nnode_filesystem_avail_bytes{device="/dev/a",fstype="ext4",mountpoint="/boot"} 5\n'
                'node_filesystem_avail_bytes{device="/dev/b",fstype="ext4",mountpoint="/"} 1.42522435584e+12\n')
        self.assertEqual(node_free_bytes('http://192.0.2.1:3004', fetch=lambda url: text), 1425224355840)

    def test_unreachable_exporter_is_unknown(self):
        def fail(url):
            raise OSError('down')
        self.assertIsNone(node_free_bytes('http://192.0.2.1:3004', fetch=fail))
        self.assertIsNone(node_free_bytes('http://192.0.2.1:3004', fetch=lambda url: 'nothing'))
        inf = 'node_filesystem_avail_bytes{mountpoint="/"} +Inf\n'
        self.assertIsNone(node_free_bytes('http://192.0.2.1:3004', fetch=lambda url: inf))


if __name__ == '__main__':
    unittest.main()
