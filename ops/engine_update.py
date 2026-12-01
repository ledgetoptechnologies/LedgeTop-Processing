"""Engine (odx kind) candidates for `auto-deploy`: upstream image + LedgeTop patch.

NodeODX/NodeODM has no published Processing package. A host opts its engine in
with `maintenance.json` `"engineUpdate"`:

    {"upstream": "webodm/nodeodx:gpu", "patch": "nodeodx-main.patch",
     "adoptedUpstream": "sha256:<upstream image the current pin was built from>"}

Once a day `auto-deploy` pulls the upstream tag, and when its image ID differs
from the one the current pin was built from, builds a child image here: the
upstream image with `config.js` and `libs/TaskManager.js` patched by the
retention patch from `engines/node_scheduled_retention` (so
`--disable_scheduled_cleanup` keeps working). A patch that no longer applies
refuses the candidate. The child is labelled with the upstream image ID and the
patch hash; `adoptedUpstream` stands in only while the pin has no such label.
The child then goes through the same owned schedule and drain-window runner as
any other auto-deploy; for odx that runner also runs the tiny test job.
"""
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tempfile

PATCHES = Path(__file__).resolve().parents[1] / 'engines' / 'node_scheduled_retention'
# shortcut: only NodeODX; the managed odx runner and ingress require /info engine "odx",
# and NodeODM reports "odm". Add nodeodm-small.patch with an odm-aware runner when the
# cluster engine gets a node_maintenance root.
PATCH_NAMES = ('nodeodx-main.patch',)
PATCHED_FILES = ('config.js', 'libs/TaskManager.js')
ENGINE_ROOT = '/var/www'
UPSTREAM_LABEL = 'com.ledgetop.engine.upstream'
PATCH_LABEL = 'com.ledgetop.engine.patch'
REFERENCE = re.compile(r'[a-z0-9][a-z0-9._/-]{0,127}:[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}\Z')
IMAGE_ID = re.compile(r'sha256:[0-9a-f]{64}\Z')
CHECK_SECONDS = 24 * 3600


class EngineError(Exception):
    pass


def binding(settings):
    """The validated engineUpdate binding, or None when the engine is not opted in."""
    value = settings.get('engineUpdate')
    if value is None:
        return None
    if (not isinstance(value, dict) or set(value) - {'upstream', 'patch', 'adoptedUpstream'}
            or not isinstance(value.get('upstream'), str) or not REFERENCE.fullmatch(value['upstream'])
            or value.get('patch') not in PATCH_NAMES
            or not (value.get('adoptedUpstream') is None
                    or (isinstance(value['adoptedUpstream'], str) and IMAGE_ID.fullmatch(value['adoptedUpstream'])))):
        raise EngineError('engineUpdate needs an upstream name:tag, a known patch and an optional adoptedUpstream image ID')
    return value


def patch_bytes(name):
    return (PATCHES / name).read_bytes()


def built_from(item, engine):
    """The upstream image ID a pinned engine image was built from, or None."""
    labels = (item.get('Config') or {}).get('Labels') or {}
    upstream = labels.get(UPSTREAM_LABEL)
    if isinstance(upstream, str) and IMAGE_ID.fullmatch(upstream):
        return upstream
    return engine.get('adoptedUpstream')


def _run(args, *, cwd=None, timeout=1800):
    try:
        result = subprocess.run(args, cwd=cwd, capture_output=True, text=True, timeout=timeout)
    except (OSError, subprocess.SubprocessError):
        raise EngineError('command did not finish: ' + args[0]) from None
    if result.returncode:
        raise EngineError('command failed: ' + ' '.join(args[:3]))
    return result.stdout


def upstream_image(engine, docker):
    """Pull the upstream tag and return its local image ID."""
    docker(['docker', 'pull', '--platform', 'linux/amd64', engine['upstream']])
    identifier = docker(['docker', 'image', 'inspect', '--format', '{{.Id}}', engine['upstream']], timeout=60).strip()
    if not IMAGE_ID.fullmatch(identifier):
        raise EngineError('upstream tag did not resolve to one image')
    return identifier


def build(engine, upstream, docker, *, run=_run):
    """Build (or reuse) the patched child of `upstream`; returns its image ID."""
    raw = patch_bytes(engine['patch'])
    digest = hashlib.sha256(raw).hexdigest()
    tag = 'ledgetop-engine:' + upstream[7:19] + '-' + digest[:12]
    try:
        existing = json.loads(docker(['docker', 'image', 'inspect', tag], timeout=60))[0]
    except Exception:
        existing = None
    labels = ((existing or {}).get('Config') or {}).get('Labels') or {}
    if existing and labels.get(UPSTREAM_LABEL) == upstream and labels.get(PATCH_LABEL) == digest:
        return existing['Id']
    with tempfile.TemporaryDirectory(prefix='ledgetop-engine-') as work:
        work = Path(work)
        source = work / 'source'
        source.mkdir()
        container = docker(['docker', 'create', upstream], timeout=120).strip()
        try:
            for name in PATCHED_FILES:
                (source / name).parent.mkdir(parents=True, exist_ok=True)
                docker(['docker', 'cp', container + ':' + ENGINE_ROOT + '/' + name, str(source / name)], timeout=120)
        finally:
            docker(['docker', 'rm', container], timeout=120)
        (work / 'retention.patch').write_bytes(raw)
        # Refuses (nonzero) when upstream changed these files under the patch.
        run(['git', '-c', 'core.autocrlf=false', 'apply', '--check', str(work / 'retention.patch')], cwd=source)
        run(['git', '-c', 'core.autocrlf=false', 'apply', str(work / 'retention.patch')], cwd=source)
        # BuildKit reads `FROM sha256:...` as an image named "sha256"; build from a local tag.
        base = 'ledgetop-engine-base:' + upstream[7:19]
        docker(['docker', 'tag', upstream, base], timeout=60)
        (work / 'Dockerfile').write_text(
            'FROM ' + base + '\n'
            + ''.join('COPY source/' + name + ' ' + ENGINE_ROOT + '/' + name + '\n' for name in PATCHED_FILES))
        docker(['docker', 'build', '--pull=false', '--tag', tag,
                '--label', UPSTREAM_LABEL + '=' + upstream, '--label', PATCH_LABEL + '=' + digest,
                str(work)], timeout=1800)
    identifier = docker(['docker', 'image', 'inspect', '--format', '{{.Id}}', tag], timeout=60).strip()
    if not IMAGE_ID.fullmatch(identifier):
        raise EngineError('patched engine image was not built')
    return identifier


def candidate(engine, current, docker):
    """None when the pin is already built from the current upstream image."""
    upstream = upstream_image(engine, docker)
    if upstream == current:
        return None
    return {'upstream': upstream, 'upstreamRef': engine['upstream'], 'patch': engine['patch'],
            'imageId': build(engine, upstream, docker)}
