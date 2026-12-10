"""Export bounded, read-only inputs to the frozen matched-wallet evaluator."""
from collections import Counter
from contextlib import closing
from base64 import b64encode
import gzip
import hashlib
import json
from pathlib import Path
import sqlite3


def compact(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)


def digest(value):
    return hashlib.sha256(compact(value).encode()).hexdigest()


def bounded_rows(db, query):
    rows = db.execute(query + ' LIMIT 97').fetchall()
    if len(rows) > 96:
        raise ValueError('replay_row_limit')
    return rows


def quote(value):
    fields = ('ticker', 'event', 'series', 'side', 'parent', 'ask_cents',
              'depth', 'fee_cents', 'received_at', 'ready_at', 'frame_sha256',
              'first_seen_at', 'decision_at')
    result = {key: value[key] for key in fields if key in value}
    result['rules'] = {'rules_sha256': digest(value['rules'])}
    if 'wallet' in value:
        result['wallet'] = digest(value['wallet'])
    return result


def evidence(path, status):
    """Use a single SQLite read snapshot and never reopen the registration."""
    with closing(sqlite3.connect(Path(path).resolve().as_uri() + '?mode=ro',
                                 uri=True, timeout=0.25)) as db:
        db.execute('BEGIN')
        pairs = []
        stored = bounded_rows(db, 'SELECT id,detail FROM pairs ORDER BY rowid')
        order = {key: i for i, key in enumerate(sorted(key for key, _ in stored))}
        for key, raw in stored:
            item = json.loads(raw)
            pair = {key: item[key] for key in ('state', 'submitted_quote_at',
                    'baseline_state', 'baseline_settlement_net_cents', 'broker_join') if key in item}
            pair['id_order'] = order[key]
            for side in ('wallet', 'control'):
                if item.get(side):
                    pair[side] = quote(item[side])
            pairs.append(pair)
        outcomes = {}
        for ticker, raw in bounded_rows(db, 'SELECT ticker,detail FROM outcomes ORDER BY ticker'):
            if raw is None:
                outcomes[ticker] = None
                continue
            item = json.loads(raw)
            market = item['market']
            fields = ('ticker', 'event_ticker', 'status', 'result')
            projected = {key: market[key] for key in fields}
            projected['rules_sha256'] = digest({key: market[key] for key in
                                               ('rules_primary', 'rules_secondary')})
            outcomes[ticker] = dict(market=projected, received_at=item['received_at'],
                                    receipt_sha256=hashlib.sha256(raw.encode()).hexdigest())
        frozen = []
        for group, raw in bounded_rows(db, 'SELECT id,detail FROM frozen ORDER BY id'):
            wallet, series, side = json.loads(group)
            frozen.append([[digest(wallet), series, side], json.loads(raw)])
        states = Counter(row['state'] for row in pairs)
        complete = sum(row is not None for row in outcomes.values())
        stop = db.execute("SELECT value FROM cursors WHERE name='capacity_stop'").fetchone()
        decision_count = db.execute('SELECT count(*) FROM decisions').fetchone()[0]
        if (states != Counter(status['pairs']) or complete != status['settlements']
                or len(outcomes) - complete != status['pending_settlements']
                or decision_count != status['final_decisions']
                or bool(stop) != (status['state'] == 'capacity_stop')):
            raise ValueError('replay_snapshot_changed')
    return dict(registration=status['registration_sha256'], status_at=status['at'],
                assessed_at=status.get('assessed_at', status['at']), pairs=pairs,
                settlements=outcomes, frozen=frozen, stop_at=stop[0] if stop else None)


def export(root, trials):
    packet = {'schema': 'wallet_matched_replay_v1', 'trials': {}}
    for label, (directory, status) in trials.items():
        if status is None:
            continue
        try:
            entry = evidence(Path(root) / directory / 'quotes.sqlite3', status)
            raw = compact(entry).encode()
            if len(raw) > 131072:
                raise ValueError('replay_byte_limit')
            encoded = b64encode(gzip.compress(raw, mtime=0)).decode('ascii')
            if len(encoded) > 60000:
                raise ValueError('replay_byte_limit')
            packet['trials'][label] = dict(sha256=hashlib.sha256(raw).hexdigest(), gzip_base64=encoded)
            if status['state'] == 'capacity_stop' and status['decision'] == 'insufficient_evidence':
                # A frozen archive keeps its original observation time. The
                # transport heartbeat is tracked independently by Life OS.
                packet['trials'][label]['terminal_status'] = {
                    key: status[key] for key in ('state', 'at', 'registration_sha256',
                        'decision', 'pairs', 'settlements', 'pending_settlements',
                        'final_decisions', 'first_matched_receipt') if key in status
                }
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError) as error:
            reason = str(error)
            packet['trials'][label] = {'unavailable': reason if reason in
                                      ('replay_snapshot_changed', 'replay_row_limit',
                                       'replay_byte_limit') else 'replay_archive_unavailable'}
    return packet
