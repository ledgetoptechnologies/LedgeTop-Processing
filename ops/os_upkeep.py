"""Quiet-window OS upkeep for one processing node: kernel/NVIDIA updates and reboot.

Daily unattended-upgrades keeps installing security patches, except the kernel
and NVIDIA packages that `ops/host/52ledgetop-upkeep` holds back (a
driver swapped under a running GPU container breaks it). This step, run as root
by `ledgetop-os-upkeep.timer`, installs exactly those held packages and reboots,
and only:

- inside the configured weekly quiet window;
- when the coordinator has nothing queued and nothing running or held on this
  node (on the coordinator's own host, nothing unsettled anywhere);
- after the node is fenced by a coordinator plan for its current image and the
  `begin` reservation is held (`selfUpdate` on the coordinator host, so the
  reservation and global fence survive the coordinator restarting with the PC).

After the reboot the next pass checks `nvidia-smi` sees the expected GPUs and
the engine completes the tiny test job, then finishes the plan: `succeeded`
returns the node to rotation; `failed` leaves it out of rotation for a person
(`resume` after inspection) and raises the `gpu`/`os_reboot` upkeep alert.
At most one reboot per window. It never runs do-release-upgrade, and
`ops/host/release-upgrades` (installed as /etc/update-manager/release-upgrades)
sets `Prompt=never`.

Config `os-upkeep.json` (root-owned, 0600):
  {"nodeId": "main", "coordinator": "http://127.0.0.1:18080",
   "credentials": "/path/maintenance.env", "engineContainer": "<container>",
   "engineOrigin": "http://127.0.0.1:13004", "engineTokenVariable": "NODEODX_API_TOKEN",
   "gpus": 2, "selfUpdate": false, "window": {"weekday": 6, "hour": 3, "hours": 2},
   "testJob": {"photos": dir, "manifest": file},
   "alertDirectory": "/var/lib/node_exporter/textfile"}
The window is host local time (weekday 0 = Monday).
"""
import argparse
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from processing.container_update import save
from processing.odx_smoke_worker import (Client, HTTPRefused, SmokeError, read_manifest, real_directory,
                                         run_engine)
from ops.upkeep_alert import set_alert

# One list for unattended-upgrades and for this step (kept equal by a test).
HELD = ('linux-image', 'linux-headers', 'linux-modules', 'linux-generic', 'linux-signed',
        'linux-objects-nvidia', 'linux-signatures-nvidia', 'linux-restricted-modules',
        'nvidia-', 'libnvidia-', 'xserver-xorg-video-nvidia')
UPGRADABLE = re.compile(r'^([a-z0-9][a-z0-9+.-]*)/\S+ ', re.M)
BOOT_SECONDS = 30 * 60
MAINTENANCE = ('scheduled', 'draining', 'updating')


class UpkeepError(Exception):
    pass


def held(name):
    return name.startswith(HELD)


class Host:
    """The real host; tests replace it."""
    def run(self, args, timeout=3600, env=None):
        result = subprocess.run(args, capture_output=True, text=True, timeout=timeout,
                                env={**os.environ, **(env or {})})
        if result.returncode:
            raise UpkeepError('command failed: ' + args[0])
        return result.stdout

    def held_upgrades(self):
        return sorted({name for name in UPGRADABLE.findall(self.run(['apt', 'list', '--upgradable'], timeout=300))
                       if held(name)})

    def reboot_required(self):
        return Path('/var/run/reboot-required').exists()

    def upgrade(self, names):
        # Waits for the daily apt/unattended-upgrades lock; never removes a package.
        self.run(['apt-get', 'install', '--only-upgrade', '--no-remove', '-y', '-o', 'DPkg::Lock::Timeout=600',
                  '-o', 'Dpkg::Options::=--force-confold', *names],
                 env={'DEBIAN_FRONTEND': 'noninteractive'})

    def boot_id(self):
        return Path('/proc/sys/kernel/random/boot_id').read_text().strip()

    def uptime(self):
        return float(Path('/proc/uptime').read_text().split()[0])

    def gpus(self):
        try:
            return len(self.run(['nvidia-smi', '--query-gpu=name', '--format=csv,noheader'], timeout=60).splitlines())
        except (UpkeepError, OSError, subprocess.SubprocessError):
            return 0

    def image(self, container):
        return self.run(['docker', 'inspect', '--format', '{{.Image}}', container], timeout=60).strip()

    def reboot(self):
        self.run(['systemctl', 'reboot'], timeout=60)


def window_start(window, moment):
    """Epoch seconds when the window containing `moment` began, or None outside it."""
    local = moment.astimezone()
    start = local.replace(hour=window['hour'], minute=0, second=0, microsecond=0)
    begin = start.timestamp() - (local.weekday() - window['weekday']) % 7 * 86400
    if begin > local.timestamp():
        begin -= 7 * 86400
    return begin if local.timestamp() < begin + window['hours'] * 3600 else None


def in_window(window, moment):
    return window_start(window, moment) is not None


def busy(api, config):
    jobs = api.json('GET', '/v1/prototype/jobs')['jobs']
    if config.get('selfUpdate'):
        return any(job['status'] in ('queued', 'running', 'held') for job in jobs)
    return any(job['status'] == 'queued' or (job['status'] in ('running', 'held')
                                             and job.get('nodeId') == config['nodeId']) for job in jobs)


def others_active(api, config):
    """No other node mid-maintenance: a coordinator-host reboot would turn another node's
    update into `held`, and a node reboot during a coordinator self-update would
    lose its finish. Give each host a different window as well."""
    nodes = api.json('GET', '/v1/prototype/nodes')['nodes']
    # A long-failed or held node is not mid-maintenance and must not block upkeep forever.
    return not any(node['state'] in MAINTENANCE for node in nodes if node['id'] != config['nodeId'])


def engine_idle(engine):
    """No queued or running engine task (finished tasks stay on the data volume)."""
    info = engine.json('GET', '/info')
    if not isinstance(info, dict) or info.get('taskQueueCount') != 0:
        return False
    for task in engine.json('GET', '/task/list'):
        status = engine.json('GET', '/task/' + task['uuid'] + '/info').get('status', {}).get('code')
        if status not in (30, 40, 50):
            return False
    return True


def alert(config, check, failing):
    try:
        set_alert(config.get('alertDirectory'), check, failing)
    except OSError:
        pass


def stop(config, path, state, stage, reason):
    """Record why this pass stopped for a person and raise the os_reboot alert."""
    if state:
        save(path, {**state, 'stage': stage})
    alert(config, 'os_reboot', True)
    return {'status': 'stopped', 'reason': reason}


def upkeep_pass(config, directory, api, operator, host, engine_test, engine_ready, now=None):
    """One idempotent pass; returns a result dict and keeps `state.json`."""
    now = now or datetime.now(timezone.utc)
    path = directory / 'state.json'
    state = json.loads(path.read_text()) if path.exists() else {}
    route = '/v1/prototype/nodes/' + config['nodeId']
    stage = state.get('stage')
    if stage == 'rebooting':
        return after_boot(config, path, state, operator, host, engine_test)
    if stage == 'upgraded':
        # Reserved and installed; reboot once the engine has no direct task.
        return reboot_when_idle(path, state, host, engine_ready)
    if stage is not None:
        # Interrupted or refused before the node went back: a person checks apt and the plan.
        return stop(config, path, state, stage, 'needs_inspection_' + stage)
    began = window_start(config['window'], now)
    if began is None:
        return {'status': 'outside_window'}
    last = directory / 'last-reboot.json'
    if last.exists() and json.loads(last.read_text()).get('windowStart') == began:
        return {'status': 'done_this_window'}
    names = host.held_upgrades()
    if not names and not host.reboot_required():
        return {'status': 'up_to_date'}
    node = api.json('GET', route)['node']
    if node['state'] != 'active':
        return {'status': 'not_eligible', 'nodeState': node['state']}
    if busy(api, config) or not others_active(api, config):
        return {'status': 'waiting_idle', 'packages': names}
    # A minute in the past so a slightly slow coordinator clock still lets begin run.
    stamp = (now - timedelta(minutes=1)).astimezone(timezone.utc).replace(microsecond=0).isoformat().replace('+00:00', 'Z')
    plan = operator.json('POST', route + '/schedule', {
        'expectedRevision': node['revision'], 'targetImage': host.image(config['engineContainer']),
        'drainAt': stamp, 'notBefore': stamp, 'afterJobId': None})['node']
    state = {'stage': 'scheduled', 'planId': plan['planId'], 'packages': names, 'startedAt': stamp,
             'windowStart': began}
    save(path, state)

    def give_back():
        operator.json('POST', route + '/cancel', {'planId': plan['planId'], 'expectedRevision': plan['revision']})
        path.unlink()
        return {'status': 'waiting_idle', 'packages': names}
    # The plan already stops new claims here; the engine itself must also be idle
    # (a task submitted to it directly is not a coordinator job).
    if not ready(engine_ready):
        return give_back()
    try:
        begun = operator.json('POST', route + '/begin', {
            'planId': plan['planId'], 'expectedRevision': plan['revision'],
            **({'selfUpdate': True} if config.get('selfUpdate') else {})})
    except HTTPRefused:
        # Work arrived between the idle check and begin.
        return give_back()
    state.update(stage='reserved', updateToken=begun['updateToken'])
    save(path, state)
    if names:
        state['stage'] = 'upgrading'
        save(path, state)
        try:
            host.upgrade(names)
        except (UpkeepError, OSError, subprocess.SubprocessError):
            # Nothing rebooted, but packages may be half-installed: keep the node out for a person.
            return finish(config, path, state, operator, False,
                          {'healthy': False, 'rollbackPerformed': False, 'upgrade': 'failed', 'packages': names})
    state['stage'] = 'upgraded'
    save(path, state)
    return reboot_when_idle(path, state, host, engine_ready)


def ready(engine_ready):
    try:
        return engine_ready() is True
    except Exception:
        # An unreachable or malformed engine is not proof of idle.
        return False


def reboot_when_idle(path, state, host, engine_ready):
    # Checked again right before the reboot: the install can take minutes.
    if not ready(engine_ready):
        return {'status': 'waiting_engine_idle', 'packages': state['packages']}
    state.update(stage='rebooting', bootId=host.boot_id())
    save(path, state)
    host.reboot()
    return {'status': 'rebooting', 'packages': state['packages']}


def finish(config, path, state, operator, healthy, result):
    try:
        operator.json('POST', '/v1/prototype/nodes/' + config['nodeId'] + '/finish',
                      {'planId': state['planId'], 'updateToken': state['updateToken'],
                       'status': 'succeeded' if healthy else 'failed', 'result': result})
    except HTTPRefused:
        # E.g. the node was held when the coordinator restarted: never retry, a person decides.
        return stop(config, path, state, 'finish_refused', 'finish_refused')
    alert(config, 'os_reboot', not healthy)
    record = {key: value for key, value in state.items() if key != 'updateToken'}
    save(path.with_name('last-reboot.json'), {**record, 'stage': 'completed', 'result': result})
    path.unlink()
    return {'status': 'succeeded' if healthy else 'failed', **result}


def after_boot(config, path, state, operator, host, engine_test):
    if host.boot_id() == state['bootId']:
        return stop(config, path, state, 'rebooting', 'reboot_did_not_happen')
    gpus = host.gpus()
    try:
        tested = engine_test()
    except (SmokeError, OSError, ValueError, KeyError):
        if host.uptime() < BOOT_SECONDS:
            return {'status': 'waiting_engine'}
        tested = False
    healthy = gpus == config['gpus'] and tested
    alert(config, 'gpu', gpus != config['gpus'])
    return finish(config, path, state, operator, healthy,
                  {'healthy': healthy, 'gpus': gpus, 'testJob': tested, 'packages': state['packages'],
                   **({} if healthy else {'rollbackPerformed': False})})


def load_config(path):
    path = Path(path)
    if path.stat().st_mode & 0o077:
        raise UpkeepError('private os-upkeep config required')
    config = json.loads(path.read_text())
    window = config.get('window')

    def whole(value, low, high):
        return type(value) is int and low <= value <= high
    if (not isinstance(window, dict) or not whole(window.get('weekday'), 0, 6) or not whole(window.get('hour'), 0, 23)
            or not whole(window.get('hours'), 1, 12) or not whole(config.get('gpus'), 1, 16)
            or not isinstance(config.get('nodeId'), str) or not isinstance(config.get('engineContainer'), str)):
        raise UpkeepError('os-upkeep config needs nodeId, engineContainer, gpus (1-16) and a window')
    return config


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', required=True)
    parser.add_argument('--state', required=True)
    args = parser.parse_args()
    config = {}
    try:
        config = load_config(args.config)
        directory = Path(args.state)
        directory.mkdir(mode=0o700, exist_ok=True)
        credentials = Path(config['credentials'])
        if credentials.stat().st_mode & 0o077:
            raise UpkeepError('private credential file required')
        env = dict(line.split('=', 1) for line in credentials.read_text().splitlines() if '=' in line)
        api = Client(config['coordinator'], env['PROCESSING_API_TOKEN'])
        operator = Client(config['coordinator'], env['PROCESSING_PROTOTYPE_OPERATOR_TOKEN'])
        engine = Client(config['engineOrigin'], env.get(config.get('engineTokenVariable', ''), ''), node=True)
        job = config['testJob']
        photos = real_directory(job['photos'])
        files, _ = read_manifest(job['manifest'], photos)

        def engine_test():
            # Two tries, so one transient upload error doesn't take the node out.
            for _ in range(2):
                status, _ = run_engine(engine, files, photos, directory / 'test-job.json', {'stage': 'test_job'})
                if status == 'succeeded':
                    return True
            return False
        result = upkeep_pass(config, directory, api, operator, Host(), engine_test, lambda: engine_idle(engine))
    except (UpkeepError, SmokeError, OSError, ValueError, KeyError) as error:
        result = {'status': 'stopped', 'error': type(error).__name__}
    if result['status'] == 'stopped':
        alert(config, 'os_reboot', True)
    print(json.dumps(result, sort_keys=True))
    return 0 if result['status'] not in ('stopped', 'failed') else 2


if __name__ == '__main__':
    raise SystemExit(main())
