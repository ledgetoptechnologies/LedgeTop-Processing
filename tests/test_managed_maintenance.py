import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import MagicMock, patch

from ops.node_ingress import GateError, save
from ops.node_maintenance import run
from processing.node_gate import GateBusy, GateError as HostGateError


@unittest.skipIf(os.name == 'nt', 'Installed node automation uses Linux host locks')
class ManagedMaintenanceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        (self.root / 'ingress').mkdir()
        self.receipt = self.root / 'receipt'
        self.receipt.mkdir()
        save(self.root / 'maintenance.json', {'nodeId': 'main', 'project': 'owned', 'service': 'node'})
        self.old = 'sha256:' + 'a' * 64
        self.new = 'sha256:' + 'b' * 64
        save(self.root / 'compose.json', {'services': {'node': {'image': self.old}}})
        self.api = MagicMock(origin='http://127.0.0.1:18080')
        self.node = {'state': 'draining', 'notBefore': '2020-01-01T00:00:00Z', 'revision': 7,
                     'planId': 'original-plan', 'targetImage': self.new}
        self.api.json.side_effect = lambda method, path: (
            {'jobs': []} if path.endswith('/jobs') else
            {'authorityId': 'authority'} if path.endswith('/authority') else {'node': self.node})
        self.ingress = MagicMock()
        self.ingress.config = {'backendPort': 13004, 'backendName': 'owned', 'engineId': 'engine'}
        self.ingress.docker.return_value = json.dumps([{'Id': 'exact-backend'}])
        self.adapter = MagicMock()
        self.adapter.inspect.return_value = {'Id': 'exact-backend', 'Image': self.old}
        self.gate = MagicMock()
        self.gate.snapshot.return_value = {'reservation': None, 'nodeId': 'main',
            'coordinatorOrigin': self.api.origin, 'authorityId': 'authority'}

    def tearDown(self):
        self.temp.cleanup()

    def context(self):
        from contextlib import ExitStack
        stack = ExitStack()
        stack.enter_context(patch('ops.node_maintenance.Ingress', return_value=self.ingress))
        stack.enter_context(patch('ops.node_maintenance.ComposeNode', return_value=self.adapter))
        gate = stack.enter_context(patch('ops.node_maintenance.NodeGate'))
        gate.return_value.__enter__.return_value = self.gate
        return stack

    def test_unresolved_host_reservation_never_updates_or_reopens(self):
        self.gate.snapshot.return_value['reservation'] = {'receiptId': 'unresolved'}
        with self.context(), patch('ops.node_maintenance.execute') as execute:
            with self.assertRaises(GateError):
                run(self.root, self.api, MagicMock(), self.receipt, 0)
            execute.assert_not_called()
        self.ingress.change.assert_called_once_with(True, seconds=60)
        self.assertEqual(json.loads((self.root / 'compose.json').read_text())['services']['node']['image'], self.old)

    def test_mismatched_backend_never_closes_another_ingress(self):
        self.adapter.inspect.return_value['Id'] = 'another-backend'
        with self.context():
            with self.assertRaises(GateError):
                run(self.root, self.api, MagicMock(), self.receipt, 0)
        self.ingress.change.assert_not_called()

    def test_failed_update_keeps_ingress_closed_and_old_persistent_pin(self):
        with self.context(), patch('ops.node_maintenance.execute', return_value={'status': 'failed'}):
            self.assertEqual(run(self.root, self.api, MagicMock(), self.receipt, 0)['ingress'], 'closed')
        self.ingress.change.assert_called_once_with(True, seconds=60)
        self.assertEqual(json.loads((self.root / 'compose.json').read_text())['services']['node']['image'], self.old)

    def test_persistent_pin_is_saved_before_reopening_and_receipt_prevents_replay(self):
        def change(closed, **kwargs):
            if not closed:
                self.assertEqual(json.loads((self.root / 'compose.json').read_text())['services']['node']['image'], self.new)
        self.ingress.change.side_effect = change
        with self.context(), patch('ops.node_maintenance.execute', return_value={'status': 'succeeded', 'image': self.new}) as execute:
            self.assertEqual(run(self.root, self.api, MagicMock(), self.receipt, 0)['ingress'], 'open')
            with self.assertRaises(GateError):
                run(self.root, self.api, MagicMock(), self.receipt, 0)
            execute.assert_called_once()

    def test_busy_worker_and_lock_are_waited_for_before_same_planned_update(self):
        polls = []
        def api(method, path):
            if path.endswith('/jobs'):
                polls.append(1)
                return {'jobs': [{'nodeId': 'main', 'status': 'running'}] if len(polls) == 1 else []}
            return {'authorityId': 'authority'} if path.endswith('/authority') else {'node': self.node}
        self.api.json.side_effect = api
        with self.context(), patch('ops.node_maintenance.NodeGate') as host, \
                patch('ops.node_maintenance.time.sleep') as sleep, \
                patch('ops.node_maintenance.execute', return_value={'status': 'succeeded', 'image': self.new}) as execute:
            host.return_value.__enter__.side_effect = [GateBusy('busy'), self.gate]
            self.assertEqual(run(self.root, self.api, MagicMock(), self.receipt, 60)['status'], 'succeeded')
            self.assertEqual(sleep.call_count, 2)
            self.assertEqual(execute.call_args.kwargs['expected_plan_id'], 'original-plan')

    def test_held_claim_timeout_never_starts_replacement(self):
        original = self.api.json.side_effect
        self.api.json.side_effect = lambda method, path: (
            {'jobs': [{'nodeId': 'main', 'status': 'held'}]} if path.endswith('/jobs') else original(method, path))
        with self.context(), patch('ops.node_maintenance.time.monotonic', side_effect=[0, 2]), \
                patch('ops.node_maintenance.execute') as execute, patch('ops.node_maintenance.NodeGate') as host:
            with self.assertRaises(GateError):
                run(self.root, self.api, MagicMock(), self.receipt, 1)
            execute.assert_not_called()
            host.assert_not_called()
        self.ingress.change.assert_called_once_with(True, seconds=60)

    def bound(self, operator):
        return run(self.root, self.api, operator, self.receipt, 0,
                   expected_plan_id='original-plan', expected_target=self.new)

    def test_auto_deploy_gives_back_a_never_idle_engine_without_closing_ingress(self):
        # A leftover upload or direct task keeps the engine busy outside the coordinator.
        self.adapter.idle.return_value = False
        operator = MagicMock()
        with self.context(), patch('ops.node_maintenance.execute') as execute:
            self.assertEqual(self.bound(operator)['status'], 'given_back')
            execute.assert_not_called()
        self.ingress.change.assert_not_called()
        operator.json.assert_called_once_with('POST', '/v1/prototype/nodes/main/cancel',
                                              {'expectedRevision': 7, 'planId': 'original-plan'})

    def test_auto_deploy_wait_timeout_reopens_ingress_and_gives_back(self):
        operator = MagicMock()
        with self.context(), patch('ops.node_maintenance.execute',
                                   return_value={'status': 'waiting', 'nodeState': 'draining'}):
            result = self.bound(operator)
        self.assertEqual((result['status'], result['ingress']), ('given_back', 'open'))
        self.assertEqual(self.ingress.change.call_args_list[-1].args, (False,))
        self.assertEqual(self.ingress.change.call_args_list[-1].kwargs, {'expected': self.old, 'seconds': 60})
        operator.json.assert_called_once_with('POST', '/v1/prototype/nodes/main/cancel',
                                              {'expectedRevision': 7, 'planId': 'original-plan'})
        self.assertEqual(json.loads((self.receipt / 'managed-update.json').read_text())['stage'], 'given_back')

    def test_manual_wait_timeout_still_keeps_ingress_closed(self):
        with self.context(), patch('ops.node_maintenance.execute', return_value={'status': 'waiting'}):
            self.assertEqual(run(self.root, self.api, MagicMock(), self.receipt, 0)['ingress'], 'closed')
        self.ingress.change.assert_called_once_with(True, seconds=60)

    def test_non_contention_gate_error_is_not_retried(self):
        with self.context(), patch('ops.node_maintenance.NodeGate') as host, \
                patch('ops.node_maintenance.time.sleep') as sleep:
            host.return_value.__enter__.side_effect = HostGateError('invalid binding/filesystem')
            with self.assertRaises(HostGateError):
                run(self.root, self.api, MagicMock(), self.receipt, 60)
            sleep.assert_not_called()


if __name__ == '__main__':
    unittest.main()
