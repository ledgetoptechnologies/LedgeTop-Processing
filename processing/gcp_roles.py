"""Typed GCP roles for one engine run (producer provenance v6, slice B). Pure; not wired.

Pinned source (WebODM/OpenSfM c303f195, retained ODX 3.8.6) decides the shapes:

- The TXT reader gives every row role `gcp`, and ODX derives its UTM zone and
  offsets from every TXT row. So `gcp_list.txt` carries control only: fit,
  reference and georeference see control and nothing else.
- Only the JSON reader sets `role: "checkpoint"`, and the default loader drops
  IDs starting with case-sensitive `CHK-` from fitting. Checkpoints therefore go
  in a separate `ground_control_points.json`, role-typed and `CHK-`-prefixed.
  The stats loader (`include_checkpoints=True`) reads both files, so native
  `gcp_errors.details[]` covers every admitted point.
- `map_stats` matches those details back to the frozen roster one-to-one on
  (id, role); `gcp_only`/`cp_only` only corroborate the measured rows.

Where the engine places/reads these files is integration, outside this slice.
"""
import hashlib
import json
import math
import re

ROLES = ('control', 'checkpoint')
ENGINE_ROLE = {'control': 'gcp', 'checkpoint': 'checkpoint'}
CHECKPOINT_PREFIX = 'CHK-'
POINT_ID = re.compile(r'[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z')
IMAGE_NAME = re.compile(r'[A-Za-z0-9][A-Za-z0-9._-]{0,180}\Z')
TOLERANCE = 1e-9
AGGREGATE_AXES = ('mean', 'std', 'error')


class RoleError(ValueError):
    pass


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)


def _finite(value):
    return type(value) in (int, float) and math.isfinite(value)


def freeze(roster, images):
    """Validate the complete admitted roster and return it canonical, with `rolesSha256`.

    `roster`: {"crs": str, "points": [{"id", "role", "x", "y", "z", "marks": [{"image", "px", "py"}]}]}
    `images`: {name: (width, height)} of the admitted photos.
    """
    if not isinstance(roster, dict) or set(roster) != {'crs', 'points'}:
        raise RoleError('roster needs exactly crs and points')
    crs = roster['crs']
    if not isinstance(crs, str) or not crs.strip() or crs != crs.strip() or '\n' in crs or '\r' in crs or '#' in crs:
        raise RoleError('crs must be one non-empty line')
    if not isinstance(images, dict) or not all(
            isinstance(n, str) and IMAGE_NAME.fullmatch(n) and isinstance(d, tuple) and len(d) == 2
            and all(type(v) is int and v > 0 for v in d) for n, d in images.items()):
        raise RoleError('images must map names to (width, height)')
    points = roster['points']
    if not isinstance(points, list) or not points:
        raise RoleError('roster has no points')
    seen_ids, seen_xyz, result = set(), set(), []
    for item in points:
        if not isinstance(item, dict) or set(item) != {'id', 'role', 'x', 'y', 'z', 'marks'}:
            raise RoleError('point needs exactly id, role, x, y, z, marks')
        pid, role = item['id'], item['role']
        if not isinstance(pid, str) or not POINT_ID.fullmatch(pid):
            raise RoleError('invalid point id')
        # ODX infers checkpoint from a case-insensitive CHK- prefix; never let an id carry a role.
        if pid.casefold().startswith(CHECKPOINT_PREFIX.casefold()):
            raise RoleError('point ids may not start with CHK-')
        if pid.casefold() in seen_ids:
            raise RoleError('duplicate point id')
        seen_ids.add(pid.casefold())
        if role not in ROLES:
            raise RoleError('role must be control or checkpoint')
        xyz = (item['x'], item['y'], item['z'])
        if not all(_finite(v) for v in xyz):
            raise RoleError('coordinates must be finite numbers')
        # Coordinate-keyed grouping in older readers would merge these silently.
        if xyz in seen_xyz:
            raise RoleError('two points share the same coordinates')
        seen_xyz.add(xyz)
        marks = item['marks']
        if not isinstance(marks, list):
            raise RoleError('marks must be a list')
        canonical_marks, mark_images = [], set()
        for mark in marks:
            if not isinstance(mark, dict) or set(mark) != {'image', 'px', 'py'}:
                raise RoleError('mark needs exactly image, px, py')
            name = mark['image']
            if name not in images or name in mark_images:
                raise RoleError('mark image is not admitted or repeated')
            mark_images.add(name)
            width, height = images[name]
            if not (_finite(mark['px']) and _finite(mark['py'])
                    and 0 <= mark['px'] < width and 0 <= mark['py'] < height):
                raise RoleError('mark lies outside its image')
            canonical_marks.append({'image': name, 'px': float(mark['px']), 'py': float(mark['py'])})
        if role == 'control' and not canonical_marks:
            raise RoleError('a control point needs at least one mark')
        canonical_marks.sort(key=lambda m: m['image'])
        result.append({'id': pid, 'role': role, 'x': float(xyz[0]), 'y': float(xyz[1]), 'z': float(xyz[2]),
                       'marks': canonical_marks})
    result.sort(key=lambda p: p['id'])
    used = sorted({m['image'] for p in result for m in p['marks']})
    value = {'crs': crs, 'points': result, 'images': {n: list(images[n]) for n in used}}
    value['rolesSha256'] = hashlib.sha256(b'ltds-gcp-roles-v1\0' + _canonical(value).encode()).hexdigest()
    return value


def engine_id(point):
    return CHECKPOINT_PREFIX + point['id'] if point['role'] == 'checkpoint' else point['id']


def fit_gcp_list(frozen):
    """`gcp_list.txt` bytes for fitting, reference and georeference: control rows only."""
    lines = [frozen['crs']]
    for point in frozen['points']:
        if point['role'] != 'control':
            continue
        for mark in point['marks']:
            lines.append(' '.join((repr(point['x']), repr(point['y']), repr(point['z']),
                                   repr(mark['px']), repr(mark['py']), mark['image'], engine_id(point))))
    if len(lines) == 1:
        raise RoleError('no control points to fit')
    return ('\n'.join(lines) + '\n').encode('utf-8')


def checkpoint_json(frozen):
    """`ground_control_points.json` bytes holding the checkpoints only, or None without any."""
    points = []
    for point in frozen['points']:
        if point['role'] != 'checkpoint':
            continue
        observations = []
        for mark in point['marks']:
            width, height = frozen['images'][mark['image']]
            size = float(max(width, height))
            # Same normalization as the pinned TXT reader (normalizePixel).
            observations.append({'shot_id': mark['image'],
                                 'projection': [(mark['px'] + 0.5 - width / 2.0) / size,
                                                (mark['py'] + 0.5 - height / 2.0) / size]})
        points.append({'id': engine_id(point), 'role': 'checkpoint',
                       'position': {'easting': point['x'], 'northing': point['y'], 'altitude': point['z']},
                       'observations': observations})
    if not points:
        return None
    return (json.dumps({'crs': frozen['crs'], 'points': points}, indent=1, sort_keys=True,
                       allow_nan=False) + '\n').encode('utf-8')


def _row(detail):
    """(engine id, our role, error or None) of one native detail, or None when malformed."""
    if not isinstance(detail, dict) or not isinstance(detail.get('id'), str):
        return None
    role = {'gcp': 'control', 'checkpoint': 'checkpoint'}.get(detail.get('role'))
    if role is None or 'error' not in detail:
        return None
    error = detail['error']
    if error is not None:
        if not isinstance(error, dict) or set(error) != {'x', 'y', 'z'} or not all(_finite(error[a]) for a in 'xyz'):
            return detail['id'], role, False
        error = {a: float(error[a]) for a in 'xyz'}
    return detail['id'], role, error


def _aggregate(errors):
    n = len(errors)
    mean = {a: sum(e[a] for e in errors) / n for a in 'xyz'}
    return {'mean': mean,
            'std': {a: math.sqrt(sum((e[a] - mean[a]) ** 2 for e in errors) / n) for a in 'xyz'},
            'error': {a: math.sqrt(sum(e[a] ** 2 for e in errors) / n) for a in 'xyz'},
            'average_error': sum(math.sqrt(sum(e[a] ** 2 for a in 'xyz')) for e in errors) / n}


def _corroborates(native, expected):
    if expected is None:
        return native == {}
    if not isinstance(native, dict):
        return False
    try:
        pairs = [(native[k][a], expected[k][a]) for k in AGGREGATE_AXES for a in 'xyz']
        pairs.append((native['average_error'], expected['average_error']))
    except (KeyError, TypeError):
        return False
    return all(_finite(n) and math.isclose(n, e, rel_tol=TOLERANCE, abs_tol=TOLERANCE) for n, e in pairs)


def map_stats(frozen, stats):
    """Per-role rows from native `opensfm/stats/stats.json` against the frozen roster.

    A role's summary is `available` only when every expected (id, role) row
    appears exactly once with finite signed XYZ or explicit null, no unexpected,
    duplicate or wrong-role row claims that role, and the native role aggregate
    matches the one recomputed from its measured rows. Valid rows always stay visible.
    """
    expected = {(engine_id(p), p['role']): p['id'] for p in frozen['points']}
    by_engine_id = {engine_id(p): p for p in frozen['points']}
    out = {role: {'available': True, 'rows': [], 'measured': 0, 'aggregate': None} for role in ROLES}
    gcp_errors = stats.get('gcp_errors') if isinstance(stats, dict) else None
    details = gcp_errors.get('details') if isinstance(gcp_errors, dict) else None
    if not isinstance(details, list):
        for role in ROLES:
            out[role]['available'] = False
        return out
    seen = {}
    for detail in details:
        row = _row(detail)
        if row is None:
            for role in ROLES:
                out[role]['available'] = False
            continue
        rid, role, error = row
        known = by_engine_id.get(rid)
        if (rid, role) not in expected:
            out[role]['available'] = False
            if known is not None:
                out[known['role']]['available'] = False
            continue
        if error is False or (rid, role) in seen:
            out[role]['available'] = False
            continue
        seen[(rid, role)] = error
    for (rid, role), pid in sorted(expected.items(), key=lambda item: item[1]):
        if (rid, role) not in seen:
            out[role]['available'] = False
            continue
        out[role]['rows'].append({'id': pid, 'error': seen[(rid, role)]})
    for role, native_key in (('control', 'gcp_only'), ('checkpoint', 'cp_only')):
        measured = [r['error'] for r in out[role]['rows'] if r['error'] is not None]
        out[role]['measured'] = len(measured)
        recomputed = _aggregate(measured) if measured else None
        if not _corroborates(gcp_errors.get(native_key), recomputed):
            out[role]['available'] = False
        out[role]['aggregate'] = recomputed if out[role]['available'] else None
    return out
