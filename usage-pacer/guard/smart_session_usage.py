import json


def smart_session_usage(data_dir, provider):
    if provider != 'claude':
        return None, None
    logs = sorted((data_dir.parent / 'smart-session').glob('usage-????-??.jsonl'))
    if not logs:
        return None, None
    try:
        rows = logs[-1].read_text().splitlines()
        sample = json.loads(rows[-1]) if rows else None
    except (OSError, ValueError):
        return None, 'smart-session usage log cannot be read'
    if (not isinstance(sample, dict) or sample.get('src') not in ('upstream', 'paseo') or sample.get('login') != 'cli'
            or not isinstance(sample.get('fetchedAt'), str)):
        return None, 'smart-session usage needs a timestamped provider reading for the CLI login'
    windows = sample.get('windows')
    if not isinstance(windows, dict) or 'seven_day' not in windows or any(
            not isinstance(window, dict) for window in windows.values()):
        return None, 'smart-session usage needs a weekly window'
    return {'status': 'available', 'fetchedAt': sample['fetchedAt'], 'windows': [
        {'id': 'weekly' if key == 'seven_day' else key.replace(':', '_'),
         'usedPct': window.get('pct'), 'resetsAt': window.get('resetsAt')}
        for key, window in windows.items()]}, None
