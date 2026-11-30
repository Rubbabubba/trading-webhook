"""Small read-only capacity sample for this service's memory cgroup and data mount."""
from datetime import datetime, timezone
from pathlib import Path
from shutil import disk_usage


def sample(group=Path('/sys/fs/cgroup')):
    result = {'observed_at': datetime.now(timezone.utc).isoformat()}
    try:
        used = int((group / 'memory.current').read_text())
        total = int((group / 'memory.max').read_text())
        if total > 0 and used >= 0:
            result['ram'] = {'used': min(used, total), 'total': total}
    except (OSError, ValueError):
        pass
    if ram := result.get('ram'):
        try:
            stat = dict(line.split() for line in (group / 'memory.stat').read_text().splitlines())
            clean_cache = int(stat['inactive_file']) - int(stat['file_dirty']) - int(stat['file_writeback'])
            ram['reclaimable'] = max(0, min(ram['used'], clean_cache))
        except (OSError, ValueError, KeyError):
            pass
        try:
            pressure = next(line for line in (group / 'memory.pressure').read_text().splitlines() if line.startswith('some '))
            stall = float(dict(item.split('=') for item in pressure.split()[1:])['avg60'])
            if 0 <= stall <= 100:
                ram['stall_60s_bps'] = round(stall * 100)
        except (OSError, ValueError, KeyError, StopIteration):
            pass
        try:
            events = dict(line.split() for line in (group / 'memory.events').read_text().splitlines())
            kills = int(events['oom_kill'])
            if kills >= 0:
                ram['oom_kills'] = kills
        except (OSError, ValueError, KeyError):
            pass
    try:
        mount = Path('/var/data')
        if mount.is_mount():
            disk = disk_usage(mount)
            result['disk'] = {'used': disk.total - disk.free, 'total': disk.total}
    except OSError:
        pass
    return result
