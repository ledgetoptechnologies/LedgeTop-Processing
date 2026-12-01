"""Node upkeep alerts as node_exporter textfile metrics.

Each check writes its own `ledgetop-upkeep-<check>.prom` file (writers run as
different users), `ledgetop_upkeep_alert{check="<check>"} 1` while it needs a
person and 0 once a later run of that check succeeds. The Engineering Hub reads
the series through Prometheus and shows it on the Infrastructure page. No
directory configured means no alert file (and nothing fails because of it).
"""
import os
from pathlib import Path

CHECKS = ('engine_update', 'os_reboot', 'gpu')


def set_alert(directory, check, failing):
    if check not in CHECKS:
        raise ValueError('unknown upkeep check')
    if not directory:
        return None
    path = Path(directory) / ('ledgetop-upkeep-' + check.replace('_', '-') + '.prom')
    text = ('# HELP ledgetop_upkeep_alert 1 while a LedgeTop node upkeep step needs a person.\n'
            '# TYPE ledgetop_upkeep_alert gauge\n'
            'ledgetop_upkeep_alert{check="' + check + '"} ' + ('1' if failing else '0') + '\n')
    temporary = path.with_name('.' + path.name + '.tmp')
    with os.fdopen(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644), 'w') as stream:
        stream.write(text)
    # node_exporter must never read a half-written file.
    os.replace(temporary, path)
    return path
