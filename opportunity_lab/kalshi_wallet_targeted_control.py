"""Prospective same-series comparator collection. Only the Demo research thread reads books."""
from contextlib import closing
from datetime import datetime
from decimal import Decimal, InvalidOperation
import hashlib
import json
from pathlib import Path
from queue import Empty, Full, Queue
import shutil
import time

from . import kalshi_wallet_matched_demo as trial
from .kalshi_wallet_monitor import DEMO, public_get, read_fee, read_quote
from .kalshi_process_lock import acquire
from . import kalshi_wallet_feed_shadow as shadow

DIRECTORY = 'wallet-control-capture-v2-20261127'
SUCCESSOR = 'wallet-control-capture-v2-20261127-continuation-20261210'
REGISTER = 'wallet_control_capture_v2_20261127'
HASH = '83808bab8f0d0d99cf703b4982749b28a19c2a51451c63d7b1aaae8f9584f81e'
pending = Queue(maxsize=1)
dropped = 0


def offer(client, frame):
    # No network, disk, or waiting on the copier's execution path.
    global dropped
    try:
        pending.put_nowait((client, frame))
    except Full:
        dropped += 1
    shadow.offer(client, frame)


def shortlist(wallet, used, read, clock, audit=None):
    series, _, bucket, horizon = trial.stratum(wallet)
    cursor = None
    ranked = []
    def note(reason, market, side=''):
        if audit is not None:
            audit.setdefault(reason, []).append([market.get('ticker'), side])
    for _ in range(3):
        if clock() - wallet['received_at'] > trial.MAX_WINDOW:
            if audit is not None:
                audit['stopped_stale'] = True
            break
        params = dict(series_ticker=series, status='open', limit=200)
        if cursor:
            params['cursor'] = cursor
        page = read(DEMO + '/markets', params)[0]
        if audit is not None:
            audit['pages'] = audit.get('pages', 0) + 1
        for m in page['markets']:
            event = m.get('event_ticker', '')
            if m.get('market_type') != 'binary' or not event.startswith(series + '-'):
                note('wrong_type_or_series', m)
                continue
            parent = trial.normalized_parent(event, series)
            if parent == wallet['parent']:
                note('same_parent', m)
                continue
            if parent in used:
                note('used_parent', m)
                continue
            try:
                expiry = datetime.fromisoformat(m['expected_expiration_time'])
            except (KeyError, TypeError, ValueError):
                note('expiration_unavailable', m)
                continue
            if expiry.utcoffset() is None:
                note('expiration_unavailable', m)
                continue
            if int((expiry.timestamp()-wallet['received_at']) // 3600) != horizon:
                note('outside_settlement_hour', m)
                continue
            for side in ('yes','no'):
                value = m.get(side + '_ask_dollars')
                if value is None:
                    note('ask_missing', m, side)
                    continue
                try:
                    cents = Decimal(str(value))*100
                except InvalidOperation:
                    note('ask_invalid', m, side)
                    continue
                if not cents.is_finite() or not 0 < cents < 100:
                    note('ask_invalid', m, side)
                elif cents // 5 != bucket:
                    note('outside_five_cent_bin', m, side)
                else:
                    note('shortlisted', m, side)
                    ranked.append((abs(cents-Decimal(wallet['ask_cents'])),m['ticker'],side,m))
        cursor = page.get('cursor')
        if not cursor:
            break
    if audit is not None:
        audit['roster_truncated'] = bool(cursor)
    return sorted(ranked,key=lambda row:row[:3])


def sample(frame, used, read, clock, audit=None):
    market = frame['market']
    series = market['event_ticker'].split('-',1)[0]
    wallet = dict(series=series, received_at=frame['observed_at'],
                  ask_cents=str(100*Decimal(frame['ask'])),
                  parent=trial.normalized_parent(market['event_ticker'],series),
                  expected_settlement=datetime.fromisoformat(market['expected_expiration_time']).timestamp())
    if audit is not None:
        audit['stratum'] = [str(item) for item in trial.stratum(wallet)]
    candidates = shortlist(wallet, used, read, clock, audit)
    if audit is not None:
        audit['outside_top_two'] = [[ticker, side] for _, ticker, side, _ in candidates[2:]]
    for _, ticker, side, m in candidates[:2]:
        if clock()-wallet['received_at'] > trial.MAX_WINDOW:
            return None, 'stale_opportunity'
        mapping = dict(ticker=ticker,side=side,event_ticker=m['event_ticker'],
                       exchange_index=m.get('exchange_index',0),
                       kalshi_rules={k:m[k] for k in ('rules_primary','rules_secondary')})
        try:
            book = read_quote(mapping,DEMO,read)
            fees = read_fee(book,DEMO,read)
            quote = trial.checked_quote(book,fees,ready=clock())
        except (KeyError, ValueError, ArithmeticError) as error:
            if audit is not None:
                reason = str(error) if type(error) is ValueError else type(error).__name__
                audit.setdefault('book_or_fee_rejected', []).append([ticker, side, reason[:80]])
            continue
        if trial.stratum(quote)==trial.stratum(wallet):
            if audit is not None:
                audit['verified_book'] = [ticker, side]
            return dict(quote,frame=book,fee_basis=fees), 'book_verified'
        if audit is not None:
            audit.setdefault('book_changed_stratum', []).append([ticker, side])
    return None, 'no_verified_book' if candidates else 'no_reference_in_roster'


def available(path):
    return (shutil.disk_usage(path.parent).free >= trial.FREE_FLOOR and
            path.stat().st_size < trial.MAX_BYTES - 1024*1024)


def capture_directory(root):
    """Preserve the terminal archive and admit one prospective continuation."""
    previous = Path(root) / DIRECTORY / 'quotes.sqlite3'
    if previous.is_file():
        with closing(trial.read_only(previous)) as db:
            if db.execute("SELECT 1 FROM cursors WHERE name='capacity_stop'").fetchone():
                return SUCCESSOR
    return DIRECTORY


def run(root):
    registration = Path(__file__).resolve().parents[1]/'configs'/REGISTER/'registration.json'
    if hashlib.sha256(registration.read_bytes().replace(b'\r\n',b'\n')).hexdigest()!=HASH:
        raise ValueError('registration_changed')
    root = Path(root)
    from .kalshi_research_windows import prepare,advance,parents
    directory=capture_directory(root)
    prior=root/directory/'quotes.sqlite3'
    if directory==SUCCESSOR and prior.exists():
        with closing(trial.read_only(prior)) as check:
            if check.execute("SELECT 1 FROM cursors WHERE name='capacity_stop'").fetchone():
                from .kalshi_research_windows import active
                directory=active(root,'control').name
    archive = root/directory
    path = archive/'quotes.sqlite3'
    if not path.exists() and shutil.disk_usage(root).free < trial.FREE_FLOOR + trial.MAX_BYTES:
        return
    previous_parents = parents(root,'control')
    for old in (DIRECTORY,SUCCESSOR):
        if directory==old or not (root/old/'quotes.sqlite3').is_file():
            continue
        with closing(trial.read_only(root / old / 'quotes.sqlite3')) as previous:
            previous_parents.update(parent for (parent,) in previous.execute(
                "SELECT json_extract(detail,'$.control.parent') FROM pairs "
                "WHERE json_type(detail,'$.control')='object'"))
    archive.mkdir(exist_ok=True)
    with acquire(archive/'worker.lock'), closing(trial.open_archive(archive)) as db:
        db.execute('CREATE TABLE IF NOT EXISTS attempts(client TEXT PRIMARY KEY, reason TEXT, detail TEXT)')
        if not db.execute("SELECT 1 FROM cursors WHERE name='submit_quotes'").fetchone():
            with closing(trial.read_only(root/'ranked-wallet-copy-v1'/'journal.sqlite3')) as journal:
                if journal.execute('SELECT environment FROM journal_scope').fetchone() != ('demo',):
                    raise ValueError('demo_journal_required')
                high = journal.execute('SELECT coalesce(max(rowid),0) FROM submission_quotes').fetchone()[0]
            db.execute('BEGIN')
            db.executemany('INSERT INTO cursors VALUES(?,?)',
                           [('submit_quotes', high), ('collection_started_at', time.time()),
                            ('first_submission_cursor', high)])
            db.execute('COMMIT')
        admitted = db.execute("SELECT value FROM cursors WHERE name='collection_started_at'").fetchone()
        if db.execute("SELECT 1 FROM cursors WHERE name='capacity_stop'").fetchone():
            if directory not in (DIRECTORY,SUCCESSOR):
                advance(root,'control',archive)
            return
        next_tick = 0
        while True:
            if time.monotonic() >= next_tick or not available(path):
                status = trial.run_tick(root, db, targeted=True, targeted_directory=directory,
                                        previous_parents=previous_parents)
                if status['state']=='capacity_stop':
                    return
                next_tick = time.monotonic()+30
            try:
                client, frame = pending.get(timeout=max(0,next_tick-time.monotonic()))
            except Empty:
                continue
            if admitted and frame['observed_at'] < admitted[0]:
                continue
            if not available(path) or db.execute('SELECT 1 FROM attempts WHERE client=?',(client,)).fetchone():
                continue
            used = previous_parents.union(
                p for p, in db.execute("SELECT json_extract(detail,'$.control.parent') FROM pairs"))
            audit = {'signal': shadow.identity(client), 'ticker': frame.get('ticker'),
                     'observed_at': frame.get('observed_at'), 'queue_drops': dropped}
            try:
                quote, reason = sample(frame,used,public_get,time.time,audit)
            except Exception as error:
                from .kalshi_wallet_copy_worker import error_code
                quote, reason = None, error_code(error)
            db.execute('INSERT OR IGNORE INTO attempts VALUES(?,?,?)',
                       (client,reason,json.dumps(quote,sort_keys=True) if quote else None))
            try:
                if not shadow.record(root, 'roster-filters', dict(audit, result=reason)):
                    print('Wallet roster shadow evidence capacity reached', flush=True)
            except (OSError, ValueError, TypeError):
                print('Wallet roster shadow evidence write failed', flush=True)


def supervise(root):
    while True:
        try:
            run(root)
        except Exception as error:
            print(json.dumps(dict(event='targeted_control_error',error=type(error).__name__)),flush=True)
        time.sleep(60)
