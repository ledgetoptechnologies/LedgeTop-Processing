"""Stage 2 node upkeep: engine auto-update, tiny test job, quiet-window OS reboot, alerts.

Synthetic only: Docker, apt, nvidia-smi, the coordinator and the engine are fakes.
"""
from contextlib import contextmanager, ExitStack
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import MagicMock, patch
import uuid

from ops import auto_deploy as agent
from ops import engine_update, os_upkeep
from ops.node_maintenance import engine_test_job
from ops.node_ingress import GateError
from ops.upkeep_alert import set_alert
from processing.container_update import ComposeNode, save
from processing.odx_smoke_worker import HTTPRefused, SmokeError

OLD = 'sha256:' + 'a' * 64
NEW = 'sha256:' + 'b' * 64
UP_OLD = 'sha256:' + 'c' * 64
UP_NEW = 'sha256:' + 'd' * 64
NOW = datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc)
AUTHORITY = str(uuid.UUID(int=7))


def alert_value(directory, check):
    path = Path(directory) / ('ledgetop-upkeep-' + check.replace('_', '-') + '.prom')
    return path.read_text().splitlines()[-1].rsplit(' ', 1)[1] if path.exists() else None


class EngineAutoDeployTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.alerts = self.root / 'textfile'
        self.alerts.mkdir()
        self.settings = {'nodeId': 'main', 'project': 'owned', 'service': 'node', 'autoDeploy': {},
                         'engineUpdate': {'upstream': 'webodm/nodeodx:gpu', 'patch': 'nodeodx-main.patch',
                                          'adoptedUpstream': UP_OLD},
                         'alertDirectory': str(self.alerts)}
        save(self.root / 'compose.json', {'services': {'node': {'image': OLD}}})
        self.node = {'state': 'active', 'revision': 4, 'planId': None, 'targetImage': None}
        self.jobs = []
        self.others = [{'id': 'local', 'state': 'active'}]
        self.api = MagicMock()
        self.api.json.side_effect = lambda method, path: (
            {'authorityId': AUTHORITY} if path.endswith('/authority')
            else {'jobs': list(self.jobs)} if path.endswith('/jobs')
            else {'nodes': [{'id': 'main', **self.node}, *self.others]} if path.endswith('/nodes')
            else {'node': dict(self.node)})
        self.upstream = UP_NEW
        self.built = []
        self.schedule = MagicMock(side_effect=self.scheduled)
        self.run = MagicMock(return_value={'status': 'succeeded', 'image': NEW})
        self.pin_labels = {}

    def tearDown(self):
        self.temp.cleanup()

    def scheduled(self, request):
        plan = str(uuid.uuid4())
        self.node.update(state='draining', planId=plan, targetImage=request['targetImage'],
                         revision=self.node['revision'] + 1)
        return {'requestId': request['requestId'], 'nodeId': 'main', 'planId': plan,
                'authorityId': request['authorityId'], 'expectedRevision': request['expectedRevision'],
                'targetImage': request['targetImage']}

    def deploy(self, now=NOW):
        @contextmanager
        def acquired(directory):
            yield True

        def build(engine, upstream, docker, snapshot=None):
            self.built.append(upstream)
            return NEW
        with ExitStack() as stack:
            stack.enter_context(patch.object(agent, 'inspect', return_value={'Id': OLD, 'Config': {'Labels': self.pin_labels}}))
            stack.enter_context(patch.object(agent, 'agent_lock', acquired))
            stack.enter_context(patch.object(engine_update, 'upstream_image', side_effect=lambda e, d: self.upstream))
            stack.enter_context(patch.object(engine_update, 'build', side_effect=build))
            return agent.auto_deploy(self.root, self.settings, self.api, schedule=self.schedule,
                                     lookup=MagicMock(return_value=None), run=self.run,
                                     wait_seconds=60, drain_seconds=60, now=now)

    def state(self):
        return json.loads((self.root / 'auto-deploy' / 'state.json').read_text())

    def test_new_upstream_is_patched_scheduled_and_run_through_the_drain_window(self):
        result = self.deploy()
        self.assertEqual(result['status'], 'succeeded')
        self.assertEqual(self.built, [UP_NEW])
        self.assertEqual(self.schedule.call_args.args[0]['targetImage'], NEW)
        self.assertEqual(self.run.call_args.args[4], NEW)
        self.assertEqual(self.state()['applied']['upstream'], UP_NEW)
        self.assertEqual(alert_value(self.alerts, 'engine_update'), '0')

    def test_same_upstream_is_up_to_date_and_not_rebuilt(self):
        self.upstream = UP_OLD
        self.pin_labels.update({engine_update.UPSTREAM_LABEL: UP_OLD,
                                engine_update.PATCH_LABEL: engine_update.patch_digest('nodeodx-main.patch')})
        self.assertEqual(self.deploy()['status'], 'up_to_date')
        self.assertEqual(self.built, [])
        self.schedule.assert_not_called()

    def test_same_upstream_with_an_older_patch_set_is_rebuilt_and_scheduled(self):
        # e.g. a new engine patch while upstream has not moved.
        self.upstream = UP_OLD
        self.pin_labels.update({engine_update.UPSTREAM_LABEL: UP_OLD, engine_update.PATCH_LABEL: 'a' * 64})
        self.assertEqual(self.deploy()['status'], 'succeeded')
        self.assertEqual(self.built, [UP_OLD])
        self.assertEqual(self.state()['applied']['patchDigest'], engine_update.patch_digest('nodeodx-main.patch'))

    def test_upstream_is_checked_at_most_daily(self):
        self.upstream = UP_OLD
        self.pin_labels.update({engine_update.UPSTREAM_LABEL: UP_OLD,
                                engine_update.PATCH_LABEL: engine_update.patch_digest('nodeodx-main.patch')})
        self.deploy()
        self.assertEqual(self.deploy(NOW + timedelta(hours=23))['status'], 'checked_recently')
        self.assertEqual(self.deploy(NOW + timedelta(hours=25))['status'], 'up_to_date')

    def test_busy_engine_is_not_fenced_and_retried_next_pass(self):
        self.jobs = [{'id': 'x', 'status': 'running', 'nodeId': 'main'}]
        self.assertEqual(self.deploy()['status'], 'waiting_idle')
        self.schedule.assert_not_called()
        self.jobs = [{'id': 'y', 'status': 'queued', 'nodeId': None}]
        self.assertEqual(self.deploy(NOW + timedelta(hours=1))['status'], 'waiting_idle')
        self.jobs = [{'id': 'z', 'status': 'running', 'nodeId': 'local'}]
        self.assertEqual(self.deploy(NOW + timedelta(hours=2))['status'], 'succeeded')

    def test_waits_while_another_node_is_mid_maintenance_but_not_for_a_failed_one(self):
        self.others = [{'id': 'local', 'state': 'updating'}]
        self.assertEqual(self.deploy()['status'], 'waiting_idle')
        self.schedule.assert_not_called()
        self.others = [{'id': 'local', 'state': 'failed'}]
        self.assertEqual(self.deploy(NOW + timedelta(hours=1))['status'], 'succeeded')

    def test_failed_upstream_is_rolled_back_alerted_and_never_retried(self):
        self.run.return_value = {'status': 'failed', 'healthy': False, 'rollbackHealthy': True}
        self.assertEqual(self.deploy()['status'], 'failed')
        self.assertEqual(alert_value(self.alerts, 'engine_update'), '1')
        self.assertEqual(self.state()['failedUpstreams'], [UP_NEW + '+' + engine_update.patch_digest('nodeodx-main.patch')])
        self.node.update(state='active')
        self.assertEqual(self.deploy(NOW + timedelta(days=2))['status'], 'not_newer')
        self.schedule.assert_called_once()

    def test_given_back_plan_alerts_and_is_retried_next_day_not_banned(self):
        self.run.return_value = {'status': 'given_back', 'ingress': 'open'}
        self.assertEqual(self.deploy()['status'], 'given_back')
        self.assertEqual(alert_value(self.alerts, 'engine_update'), '1')
        self.assertIsNone(self.state()['inProgress'])
        self.assertNotIn('failedUpstreams', self.state())
        self.node.update(state='active', planId=None)
        self.assertEqual(self.deploy(NOW + timedelta(hours=1))['status'], 'checked_recently')
        self.run.return_value = {'status': 'succeeded', 'image': NEW}
        self.assertEqual(self.deploy(NOW + timedelta(hours=25))['status'], 'succeeded')
        self.assertEqual(alert_value(self.alerts, 'engine_update'), '0')

    def test_patch_that_no_longer_applies_refuses_and_alerts(self):
        with patch.object(engine_update, 'candidate', side_effect=engine_update.EngineError('command failed: git')):
            result = self.deploy()
        self.assertEqual(result['status'], 'refused')
        self.assertEqual(alert_value(self.alerts, 'engine_update'), '1')
        self.schedule.assert_not_called()

    def test_docker_failure_refuses_alerts_and_waits_a_day(self):
        with patch.object(engine_update, 'upstream_image', side_effect=agent.DeployError('Docker command failed')):
            with patch.object(agent, 'inspect', return_value={'Id': OLD, 'Config': {'Labels': {}}}):
                @contextmanager
                def acquired(directory):
                    yield True
                with patch.object(agent, 'agent_lock', acquired):
                    result = agent.auto_deploy(self.root, self.settings, self.api, schedule=self.schedule,
                                               lookup=MagicMock(), run=self.run, wait_seconds=60,
                                               drain_seconds=60, now=NOW)
        self.assertEqual(result['status'], 'refused')
        self.assertEqual(alert_value(self.alerts, 'engine_update'), '1')
        self.assertEqual(self.deploy(NOW + timedelta(hours=1))['status'], 'checked_recently')

    def test_invalid_test_set_refuses_before_any_plan(self):
        self.settings['testJob'] = {'photos': str(self.root), 'manifest': str(self.root / 'missing.json')}
        result = self.deploy()
        self.assertEqual(result['status'], 'refused')
        self.assertIn('testJob', result['reason'])
        self.schedule.assert_not_called()
        self.assertEqual(self.deploy(NOW + timedelta(hours=1))['status'], 'checked_recently')

    def test_unlabelled_pin_without_adopted_upstream_is_refused(self):
        del self.settings['engineUpdate']['adoptedUpstream']
        self.assertEqual(self.deploy()['status'], 'refused')
        self.schedule.assert_not_called()

    def test_engine_never_takes_a_package_and_needs_engine_update(self):
        self.settings['autoDeploy'] = {'package': 'coordinator'}
        self.assertEqual(self.deploy()['status'], 'refused')
        self.settings['autoDeploy'] = {}
        del self.settings['engineUpdate']
        self.assertEqual(self.deploy()['status'], 'refused')


class EngineBuildTests(unittest.TestCase):
    def test_binding_rejects_unknown_patch_and_moving_reference(self):
        for value in ({'upstream': 'webodm/nodeodx', 'patch': 'nodeodx-main.patch'},
                      {'upstream': 'webodm/nodeodx:gpu', 'patch': '../x.patch'},
                      # NodeODM reports engine "odm"; the managed runner only drives NodeODX.
                      {'upstream': 'opendronemap/nodeodm:3.6.2', 'patch': 'nodeodm-small.patch'},
                      {'upstream': 'webodm/nodeodx:gpu', 'patch': 'nodeodx-main.patch', 'adoptedUpstream': 'latest'}):
            with self.assertRaises(engine_update.EngineError):
                engine_update.binding({'engineUpdate': value})
        self.assertIsNone(engine_update.binding({}))

    def test_child_is_built_from_patched_files_with_identity_labels(self):
        commands = []

        def docker(args, timeout=0):
            commands.append(args)
            if args[1:3] == ['image', 'inspect'] and '--format' not in args:
                raise agent.DeployError('missing')
            if args[1] == 'create':
                return 'container\n'
            if args[1] == 'cp':
                Path(args[3]).write_text('original\n')
            return NEW + '\n' if '--format' in args else ''
        applied = []
        identifier = engine_update.build({'patch': 'nodeodx-main.patch'}, UP_NEW, docker,
                                         run=lambda args, cwd=None: applied.append((args[-2:], cwd)))
        self.assertEqual(identifier, NEW)
        # Every patch of the set, in order, each checked before it is applied.
        self.assertEqual([(args[0], Path(args[1]).name) for args, _ in applied],
                         [('--check', 'nodeodx-main.patch'), ('apply', 'nodeodx-main.patch'),
                          ('--check', 'opensfm-gcp-marks.patch'), ('apply', 'opensfm-gcp-marks.patch')])
        copied = [args[2] for args in commands if args[1] == 'cp']
        self.assertEqual(copied, ['container:/var/www/config.js', 'container:/var/www/libs/TaskManager.js',
                                  'container:/code/SuperBuild/install/bin/opensfm/opensfm/reconstruction.py'])
        build = next(args for args in commands if args[1] == 'build')
        self.assertIn(engine_update.UPSTREAM_LABEL + '=' + UP_NEW, build)
        self.assertTrue(any(value.startswith(engine_update.PATCH_LABEL + '=') for value in build))
        # BuildKit reads FROM sha256:... as an image name, so the base is tagged first.
        self.assertIn(['docker', 'tag', UP_NEW, 'ledgetop-engine-base:' + UP_NEW[7:19]], commands)
        self.assertIn(['docker', 'rm', 'container'], commands)

    def test_patch_failure_builds_nothing_and_removes_the_scratch_container(self):
        commands = []

        def docker(args, timeout=0):
            commands.append(args)
            if args[1:3] == ['image', 'inspect']:
                raise agent.DeployError('missing')
            return 'container\n' if args[1] == 'create' else ''

        def run(args, cwd=None):
            raise engine_update.EngineError('command failed: git')
        with self.assertRaises(engine_update.EngineError):
            engine_update.build({'patch': 'nodeodx-main.patch'}, UP_NEW, docker, run=run)
        self.assertFalse(any(args[1] == 'build' for args in commands))
        self.assertIn(['docker', 'rm', 'container'], commands)

    def test_patch_set_digest_binds_roots_files_and_bytes(self):
        name = 'nodeodx-main.patch'
        base = engine_update.patch_digest(name)
        self.assertEqual(engine_update.patch_digest(name), base)  # same inputs, same digest
        original = engine_update.PATCH_SETS[name]
        moved_root = ((original[0][0], '/srv/www', original[0][2]), *original[1:])
        fewer_files = ((original[0][0], original[0][1], original[0][2][:1]), *original[1:])
        for changed in (moved_root, fewer_files, original[:1]):
            with self.subTest(changed=changed), patch.dict(engine_update.PATCH_SETS, {name: changed}):
                self.assertNotEqual(engine_update.patch_digest(name), base)

    def test_destination_only_change_rebuilds_instead_of_reusing(self):
        name = 'nodeodx-main.patch'
        old = engine_update.patch_digest(name)
        original = engine_update.PATCH_SETS[name]
        moved_root = ((original[0][0], '/srv/www', original[0][2]), *original[1:])
        built = []
        with patch.dict(engine_update.PATCH_SETS, {name: moved_root}),                 patch.object(engine_update, 'upstream_image', return_value=UP_OLD),                 patch.object(engine_update, 'build', side_effect=lambda e, u, d, snapshot: built.append(snapshot) or NEW):
            found = engine_update.candidate({'upstream': 'webodm/nodeodx:gpu', 'patch': name}, UP_OLD, old, MagicMock())
        self.assertIsNotNone(found)
        self.assertEqual(built[0][1], found['patchDigest'])
        self.assertEqual(built[0][0][0][1], '/srv/www')  # the build uses the snapshot it was compared with

    def test_build_applies_the_snapshot_bytes_not_a_later_file_read(self):
        snapshot = ((('nodeodx-main.patch', '/var/www', ('config.js',), b'snapshot bytes'),), 'd' * 64)
        written = []

        def docker(args, timeout=0):
            if args[1:3] == ['image', 'inspect'] and '--format' not in args:
                raise agent.DeployError('missing')
            return 'container' + chr(10) if args[1] == 'create' else (NEW + chr(10) if '--format' in args else '')

        def run(args, cwd=None):
            written.append(Path(args[-1]).read_bytes())
        with patch.object(engine_update, 'patch_bytes', side_effect=AssertionError('read after snapshot')):
            engine_update.build({'patch': 'nodeodx-main.patch'}, UP_NEW, docker, run=run, snapshot=snapshot)
        self.assertEqual(written, [b'snapshot bytes', b'snapshot bytes'])

    def test_existing_child_with_matching_labels_is_reused(self):
        digest = engine_update.patch_digest('nodeodx-main.patch')
        existing = [{'Id': NEW, 'Config': {'Labels': {engine_update.UPSTREAM_LABEL: UP_NEW,
                                                       engine_update.PATCH_LABEL: digest}}}]
        docker = MagicMock(return_value=json.dumps(existing))
        self.assertEqual(engine_update.build({'patch': 'nodeodx-main.patch'}, UP_NEW, docker), NEW)
        docker.assert_called_once()

    def test_built_from_prefers_the_label_over_adoption(self):
        engine = {'adoptedUpstream': UP_OLD}
        self.assertEqual(engine_update.built_from({'Config': {'Labels': {engine_update.UPSTREAM_LABEL: UP_NEW}}},
                                                  engine), UP_NEW)
        self.assertEqual(engine_update.built_from({'Config': {}}, engine), UP_OLD)
        self.assertIsNone(engine_update.built_from({'Config': {}}, {}))


class TestJobHealthTests(unittest.TestCase):
    def node(self, test, serving=True, idle=True):
        node = ComposeNode.__new__(ComposeNode)
        node.args = SimpleNamespace(test_job=test)
        node.node = 'engine-client'
        node.serving = MagicMock(return_value=serving)
        node.idle = MagicMock(return_value=idle)
        return node

    def test_new_engine_is_healthy_only_after_the_test_job_passes(self):
        test = MagicMock(return_value=True)
        self.assertTrue(self.node(test).healthy(NEW))
        test.assert_called_once_with('engine-client')
        self.assertFalse(self.node(MagicMock(return_value=False)).healthy(NEW))

    def test_test_job_waits_for_a_serving_idle_engine(self):
        test = MagicMock(return_value=True)
        self.assertFalse(self.node(test, serving=False).healthy(NEW))
        self.assertFalse(self.node(test, idle=False).healthy(NEW))
        test.assert_not_called()

    def test_test_job_retries_once_and_any_error_is_a_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            with patch('ops.node_maintenance.real_directory', return_value=Path(directory)), \
                    patch('ops.node_maintenance.read_manifest', return_value=([], 'x')):
                outcomes = [OSError('disk full'), ('succeeded', {})]

                def engine_run(*args):
                    outcome = outcomes.pop(0)
                    if isinstance(outcome, Exception):
                        raise outcome
                    return outcome
                with patch('ops.node_maintenance.run_engine', side_effect=engine_run):
                    test = engine_test_job({'photos': directory, 'manifest': 'm'}, Path(directory))
                    self.assertTrue(test('engine'))
                with patch('ops.node_maintenance.run_engine', side_effect=OSError('disk full')) as failing:
                    self.assertFalse(test('engine'))
                    self.assertEqual(failing.call_count, 2)

    def test_finished_engine_tasks_count_as_idle_only_when_opted_in(self):
        node = ComposeNode.__new__(ComposeNode)
        codes = {'00000000-0000-0000-0000-000000000001': 40, '00000000-0000-0000-0000-000000000002': 50}
        node.node = MagicMock()
        node.node.json.side_effect = lambda method, path: {'status': {'code': codes[path.split('/')[2]]}}
        tasks = [{'uuid': key} for key in codes]
        node.args = SimpleNamespace(allow_terminal_tasks=True)
        self.assertTrue(node.only_terminal(tasks))
        codes['00000000-0000-0000-0000-000000000002'] = 20
        self.assertFalse(node.only_terminal(tasks))
        node.args = SimpleNamespace()
        self.assertFalse(node.only_terminal([{'uuid': '00000000-0000-0000-0000-000000000001'}]))

    def test_no_test_job_keeps_existing_health(self):
        self.assertTrue(self.node(None).healthy(NEW))

    def test_test_job_config_is_validated_before_any_change(self):
        self.assertIsNone(engine_test_job(None, Path('.')))
        with self.assertRaises(GateError):
            engine_test_job({'photos': '/x'}, Path('.'))
        with tempfile.TemporaryDirectory() as empty:
            with self.assertRaises(SmokeError):
                engine_test_job({'photos': empty, 'manifest': str(Path(empty) / 'missing.json')}, Path(empty))


class FakeHost:
    def __init__(self):
        self.packages = ['linux-generic', 'nvidia-driver-595-open']
        self.required = False
        self.boot = 'boot-1'
        self.gpu_count = 2
        self.calls = []
        self.up = 60.0

    def held_upgrades(self):
        return list(self.packages)

    def reboot_required(self):
        return self.required

    def upgrade(self, names):
        self.calls.append(('upgrade', names))

    def boot_id(self):
        return self.boot

    def uptime(self):
        return self.up

    def gpus(self):
        return self.gpu_count

    def image(self, container):
        return OLD

    def reboot(self):
        self.calls.append(('reboot',))


class OsUpkeepTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.directory = Path(self.temp.name)
        self.config = {'nodeId': 'main', 'engineContainer': 'engine', 'gpus': 2, 'selfUpdate': False,
                       'window': {'weekday': NOW.astimezone().weekday(), 'hour': NOW.astimezone().hour, 'hours': 2},
                       'alertDirectory': str(self.directory)}
        self.host = FakeHost()
        self.jobs = []
        self.node = {'state': 'active', 'revision': 3, 'planId': None}
        self.api = MagicMock()
        self.others = [{'id': 'local', 'state': 'active'}]
        self.api.json.side_effect = lambda method, path: (
            {'jobs': list(self.jobs)} if path.endswith('/jobs')
            else {'nodes': [{'id': 'main', **self.node}, *self.others]} if path.endswith('/nodes')
            else {'node': dict(self.node)})
        self.engine_ready = True
        self.finish_refused = False
        self.operator = MagicMock()
        self.operator.json.side_effect = self.coordinator
        self.begin_refused = False
        self.test_passes = True

    def tearDown(self):
        self.temp.cleanup()

    def coordinator(self, method, path, payload):
        action = path.rsplit('/', 1)[1]
        if action == 'schedule':
            self.node.update(state='draining', planId=str(uuid.uuid4()), revision=self.node['revision'] + 1)
            return {'node': dict(self.node)}
        if action == 'begin':
            if self.begin_refused:
                raise HTTPRefused('refused', 409)
            self.node.update(state='updating', revision=self.node['revision'] + 1)
            return {'node': dict(self.node), 'updateToken': 'token'}
        if action == 'cancel':
            self.node.update(state='active', revision=self.node['revision'] + 1)
            return {'node': dict(self.node)}
        if action == 'finish':
            if self.finish_refused:
                raise HTTPRefused('refused', 409)
            self.node.update(state='active' if payload['status'] == 'succeeded' else 'failed')
            return {'node': dict(self.node)}
        raise AssertionError(action)

    def upkeep(self, now=NOW):
        return os_upkeep.upkeep_pass(self.config, self.directory, self.api, self.operator, self.host,
                                     lambda: self.test_passes, lambda: self.engine_ready, now=now)

    def actions(self):
        return [call.args[1].rsplit('/', 1)[1] for call in self.operator.json.call_args_list]

    def test_held_packages_wait_for_the_quiet_window(self):
        self.assertEqual(self.upkeep(NOW + timedelta(hours=3))['status'], 'outside_window')
        self.operator.json.assert_not_called()

    def test_nothing_pending_does_nothing(self):
        self.host.packages = []
        self.assertEqual(self.upkeep()['status'], 'up_to_date')
        self.operator.json.assert_not_called()

    def test_busy_node_is_never_drained(self):
        self.jobs = [{'status': 'running', 'nodeId': 'main'}]
        self.assertEqual(self.upkeep()['status'], 'waiting_idle')
        self.jobs = [{'status': 'queued', 'nodeId': None}]
        self.assertEqual(self.upkeep()['status'], 'waiting_idle')
        self.operator.json.assert_not_called()

    def test_coordinator_host_waits_for_every_node(self):
        self.config['selfUpdate'] = True
        self.jobs = [{'status': 'running', 'nodeId': 'other'}]
        self.assertEqual(self.upkeep()['status'], 'waiting_idle')

    def test_quiet_window_drains_upgrades_reboots_then_checks_gpu_and_test_job(self):
        self.assertEqual(self.upkeep()['status'], 'rebooting')
        self.assertEqual(self.actions(), ['schedule', 'begin'])
        self.assertEqual(self.host.calls, [('upgrade', ['linux-generic', 'nvidia-driver-595-open']), ('reboot',)])
        self.assertEqual(self.node['state'], 'updating')
        self.host.boot = 'boot-2'
        result = self.upkeep(NOW + timedelta(minutes=10))
        self.assertEqual(result['status'], 'succeeded')
        finish = self.operator.json.call_args.args[2]
        self.assertEqual((finish['status'], finish['updateToken'], finish['result']['gpus']), ('succeeded', 'token', 2))
        self.assertEqual(self.node['state'], 'active')
        self.assertEqual((alert_value(self.directory, 'gpu'), alert_value(self.directory, 'os_reboot')), ('0', '0'))
        self.assertFalse((self.directory / 'state.json').exists())
        self.assertNotIn('updateToken', json.loads((self.directory / 'last-reboot.json').read_text()))

    def test_missing_gpu_keeps_node_out_of_rotation_and_alerts(self):
        self.upkeep()
        self.host.boot, self.host.gpu_count = 'boot-2', 1
        self.assertEqual(self.upkeep()['status'], 'failed')
        finish = self.operator.json.call_args.args[2]
        self.assertEqual(finish['status'], 'failed')
        self.assertIs(finish['result']['rollbackPerformed'], False)
        self.assertEqual(self.node['state'], 'failed')
        self.assertEqual(alert_value(self.directory, 'gpu'), '1')
        self.assertEqual(alert_value(self.directory, 'os_reboot'), '1')

    def test_failed_test_job_after_boot_keeps_node_out_and_alerts(self):
        self.upkeep()
        self.host.boot, self.test_passes = 'boot-2', False
        self.assertEqual(self.upkeep()['status'], 'failed')
        self.assertEqual(self.node['state'], 'failed')
        self.assertEqual(alert_value(self.directory, 'os_reboot'), '1')

    def test_engine_still_starting_after_boot_waits(self):
        self.upkeep()
        self.host.boot = 'boot-2'

        def starting():
            raise OSError('connection refused')
        result = os_upkeep.upkeep_pass(self.config, self.directory, self.api, self.operator, self.host, starting,
                                       lambda: True, now=NOW)
        self.assertEqual(result['status'], 'waiting_engine')
        self.assertEqual(self.node['state'], 'updating')

    def test_work_arriving_before_begin_cancels_the_plan(self):
        self.begin_refused = True
        self.assertEqual(self.upkeep()['status'], 'waiting_idle')
        self.assertEqual(self.actions(), ['schedule', 'begin', 'cancel'])
        self.assertEqual(self.node['state'], 'active')
        self.assertEqual(self.host.calls, [])

    def test_coordinator_host_reserves_a_self_update(self):
        self.config['selfUpdate'] = True
        self.upkeep()
        begin = self.operator.json.call_args_list[1].args[2]
        self.assertIs(begin['selfUpdate'], True)

    def test_interrupted_upgrade_stops_for_a_person(self):
        save(self.directory / 'state.json', {'stage': 'upgrading', 'planId': 'p', 'updateToken': 't', 'packages': []})
        self.assertEqual(self.upkeep()['status'], 'stopped')
        self.assertEqual(alert_value(self.directory, 'os_reboot'), '1')
        self.operator.json.assert_not_called()

    def test_reboot_that_did_not_happen_stops(self):
        self.upkeep()
        self.assertEqual(self.upkeep()['reason'], 'reboot_did_not_happen')

    def test_reboot_required_alone_also_reboots_in_the_window(self):
        self.host.packages, self.host.required = [], True
        self.assertEqual(self.upkeep()['status'], 'rebooting')
        self.assertEqual(self.host.calls, [('reboot',)])

    def test_busy_engine_gives_the_plan_back_before_begin(self):
        self.engine_ready = False
        self.assertEqual(self.upkeep()['status'], 'waiting_idle')
        self.assertEqual(self.actions(), ['schedule', 'cancel'])
        self.assertEqual((self.node['state'], self.host.calls), ('active', []))
        self.assertFalse((self.directory / 'state.json').exists())

    def test_waits_while_another_node_is_in_maintenance(self):
        self.others = [{'id': 'local', 'state': 'updating'}]
        self.assertEqual(self.upkeep()['status'], 'waiting_idle')
        self.operator.json.assert_not_called()
        # A node left failed or held is not mid-maintenance and does not block forever.
        self.others = [{'id': 'local', 'state': 'failed'}]
        self.assertEqual(self.upkeep()['status'], 'rebooting')

    def test_engine_error_during_idle_check_gives_the_plan_back(self):
        def broken():
            raise KeyError('uuid')
        result = os_upkeep.upkeep_pass(self.config, self.directory, self.api, self.operator, self.host,
                                       lambda: True, broken, now=NOW)
        self.assertEqual(result['status'], 'waiting_idle')
        self.assertEqual(self.actions(), ['schedule', 'cancel'])
        self.assertEqual(self.node['state'], 'active')

    def test_reboot_waits_for_a_direct_engine_task_after_the_install(self):
        answers = [True, False]
        ready = lambda: answers.pop(0) if answers else True
        run = lambda: os_upkeep.upkeep_pass(self.config, self.directory, self.api, self.operator, self.host,
                                            lambda: True, ready, now=NOW)
        self.assertEqual(run()['status'], 'waiting_engine_idle')
        self.assertEqual(self.host.calls, [('upgrade', ['linux-generic', 'nvidia-driver-595-open'])])
        self.assertEqual(self.node['state'], 'updating')
        self.assertEqual(run()['status'], 'rebooting')
        self.assertEqual(self.host.calls[-1], ('reboot',))

    def test_at_most_one_reboot_per_window(self):
        self.upkeep()
        self.host.boot = 'boot-2'
        self.upkeep()
        self.assertEqual(self.upkeep(NOW + timedelta(minutes=20))['status'], 'done_this_window')
        self.assertEqual(self.host.calls.count(('reboot',)), 1)
        self.assertEqual(self.upkeep(NOW + timedelta(days=7))['status'], 'rebooting')

    def test_failed_package_install_keeps_node_out_and_never_reboots(self):
        def broken(names):
            raise os_upkeep.UpkeepError('command failed: apt-get')
        self.host.upgrade = broken
        result = self.upkeep()
        self.assertEqual((result['status'], result['upgrade']), ('failed', 'failed'))
        self.assertEqual(self.node['state'], 'failed')
        self.assertNotIn(('reboot',), self.host.calls)
        self.assertEqual(alert_value(self.directory, 'os_reboot'), '1')

    def test_refused_finish_stops_once_for_a_person_without_retrying(self):
        self.upkeep()
        self.host.boot, self.finish_refused = 'boot-2', True
        self.assertEqual(self.upkeep()['reason'], 'finish_refused')
        self.assertEqual(alert_value(self.directory, 'os_reboot'), '1')
        calls = len(self.operator.json.call_args_list)
        self.assertEqual(self.upkeep()['status'], 'stopped')
        self.assertEqual(len(self.operator.json.call_args_list), calls)

    def test_config_rejects_zero_gpus_and_booleans(self):
        good = {'nodeId': 'main', 'engineContainer': 'e', 'gpus': 1, 'window': {'weekday': 6, 'hour': 3, 'hours': 2}}
        path = self.directory / 'config.json'
        for bad in ({'gpus': 0}, {'gpus': True}, {'window': {'weekday': True, 'hour': 3, 'hours': 2}}):
            path.write_text(json.dumps({**good, **bad}))
            path.chmod(0o600)
            with self.assertRaises(os_upkeep.UpkeepError):
                os_upkeep.load_config(path)
        path.write_text(json.dumps(good))
        self.assertEqual(os_upkeep.load_config(path)['gpus'], 1)

    def test_engine_idle_accepts_only_finished_tasks(self):
        engine = MagicMock()
        tasks = {'t1': 40, 't2': 30}
        engine.json.side_effect = lambda method, path: (
            {'taskQueueCount': 0} if path == '/info' else [{'uuid': key} for key in tasks] if path == '/task/list'
            else {'status': {'code': tasks[path.split('/')[2]]}})
        self.assertTrue(os_upkeep.engine_idle(engine))
        tasks['t3'] = 20
        self.assertFalse(os_upkeep.engine_idle(engine))

    def test_held_list_matches_the_unattended_upgrades_blacklist(self):
        text = (Path(os_upkeep.__file__).parent / 'host' / '52ledgetop-upkeep').read_text()
        block = text.split('Package-Blacklist {', 1)[1].split('};', 1)[0]
        self.assertEqual(tuple(line.strip().strip('";') for line in block.splitlines() if line.strip()),
                         os_upkeep.HELD)
        self.assertTrue(os_upkeep.held('linux-image-5.15.0-204-generic'))
        self.assertTrue(os_upkeep.held('libnvidia-compute-595'))
        self.assertFalse(os_upkeep.held('libc6'))
        self.assertFalse(os_upkeep.held('linux-firmware'))

    def test_window_wraps_the_week_in_local_time(self):
        window = {'weekday': 6, 'hour': 3, 'hours': 2}
        sunday = datetime(2026, 11, 29, 4, 0).astimezone()
        self.assertTrue(os_upkeep.in_window(window, sunday))
        self.assertFalse(os_upkeep.in_window(window, sunday + timedelta(hours=1)))
        self.assertFalse(os_upkeep.in_window(window, sunday + timedelta(days=1)))
        self.assertEqual(os_upkeep.window_start(window, sunday), sunday.replace(hour=3).timestamp())
        self.assertTrue(os_upkeep.in_window({'weekday': 6, 'hour': 23, 'hours': 2},
                                            datetime(2026, 11, 30, 0, 30).astimezone()))


class AlertFileTests(unittest.TestCase):
    def test_alert_is_a_textfile_gauge_per_check(self):
        with tempfile.TemporaryDirectory() as directory:
            path = set_alert(directory, 'engine_update', True)
            self.assertEqual(path.read_text().splitlines()[-1], 'ledgetop_upkeep_alert{check="engine_update"} 1')
            set_alert(directory, 'engine_update', False)
            self.assertEqual(alert_value(directory, 'engine_update'), '0')
            self.assertEqual(sorted(p.name for p in Path(directory).iterdir()), ['ledgetop-upkeep-engine-update.prom'])
        self.assertIsNone(set_alert(None, 'gpu', True))
        with self.assertRaises(ValueError):
            set_alert('/tmp', 'other', True)


if __name__ == '__main__':
    unittest.main()
