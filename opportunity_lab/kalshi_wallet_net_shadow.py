"""Read-only, prospective audit of Demo copy economics."""
from collections import Counter, defaultdict
from contextlib import ExitStack, closing
from datetime import datetime, timezone
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
import hashlib
import json
from pathlib import Path
import time

from .kalshi_wallet_matched_decision import lower_mean, payout
from .kalshi_wallet_matched_demo import read_only
from .kalshi_wallet_copy_worker import signal_key, source_identity
from .kalshi_wallet_monitor import price_book
from .kalshi_wallet_profitability import fee

ID = 'kalshi_wallet_net_shadow_v1_20261205'
HASH = '89436c22e4f4dbab6131fb02838ad0f077a6dc5239673d56b7b0bce2a6d162e1'
FRESHNESS_ID = 'kalshi_wallet_freshness_shadow_v1_20261206'
FRESHNESS_HASH = '9e6641342a439df72b142492a94c104d9d46ce1641f25eeb85adeefa2eb1423c'


def finite(value, minimum, maximum):
    result = Decimal(str(value))
    if not result.is_finite() or not minimum <= result <= maximum:
        raise ValueError('shadow_amount_unavailable')
    return result


def cash(fill, side):
    if sum(Decimal(x['count_fp']) for x in fill['fills']) != 1:
        raise ValueError('whole_demo_fill_required')
    gross = finite(fill['gross_dollars'], 0, 1)
    return 100 * (gross if side == 'yes' else 1-gross), 100 * finite(fill['fees_dollars'], 0, 1)


def sell_comparison(journal, signal_db, wallet, trade, buy, settled, cutoff):
    """Compare the first attributable sell attempt at its recorded bid."""
    rows = journal.execute("""SELECT i.id,i.state,i.filled,q.detail,b.detail
      FROM intents i JOIN submission_quotes q ON q.client_id=i.id
      LEFT JOIN broker_evidence b ON b.client_id=i.id
      WHERE json_extract(i.payload,'$.ticker')=? AND i.id!=?
        AND json_extract(q.detail,'$.observed_at')>? AND json_extract(q.detail,'$.observed_at')<?
      ORDER BY json_extract(q.detail,'$.observed_at'),i.id LIMIT 21""",
      (wallet['ticker'], buy, wallet['received_at'], cutoff)).fetchall()
    if len(rows) > 20:
        return 'sell_join_bound', None
    for ident,state,filled,raw,receipt in rows:
        if not ident.startswith('wallet-copy-'):
            continue
        row = signal_db.execute('SELECT side,trade FROM signals WHERE id=?',
                                (signal_key(ident),)).fetchone()
        if not row or row[0] != 'SELL':
            continue
        source, frame = json.loads(row[1]), json.loads(raw)
        if source_identity(source) != source_identity(trade):
            continue
        if filled == 0 and state == 'terminal':
            return 'sell_unfilled', None
        if filled != 1 or state != 'terminal' or not receipt:
            return 'sell_unresolved', None
        owners = journal.execute("""SELECT id FROM intents WHERE filled>0
          AND json_extract(payload,'$.ticker')=? AND coalesce(json_extract(payload,'$.reduce_only'),0)=0
          LIMIT 2""", (wallet['ticker'],)).fetchall()
        if owners != [(buy,)]:
            return 'ambiguous_sell_owner', None
        basis = frame['fee_basis']
        ready = datetime.fromisoformat(basis['metadata_fetched_at']).timestamp()
        if (frame.get('environment') != 'demo' or frame.get('side') != wallet['side']
                or frame['wallet_signal_id'] != signal_key(ident)
                or frame['market']['event_ticker'] != wallet['event']
                or any(frame['market'].get(k) != v for k,v in wallet['rules'].items())
                or not trade['timestamp'] <= source['timestamp'] <= source['observed_at'] <= frame['observed_at']
                or not 0 <= ready-frame['observed_at'] <= 5 or ready >= cutoff):
            return 'sell_quote_unverified', None
        if settled is None:
            return 'settlement_missing', None
        sale = json.loads(receipt)
        sell_cash, sell_fee = cash(sale, wallet['side'])
        if any(not ready-5 <= datetime.fromisoformat(
                f['created_time'].replace('Z','+00:00')).timestamp() < cutoff for f in sale['fills']):
            return 'sell_fill_clock_unverified', None
        price, _, bid_depth, _ = price_book(frame, wallet['side'])
        bid = 100 * Decimal(price.numerator) / Decimal(price.denominator)
        if bid_depth < 1 or bid != 100*finite(frame['bid'],Decimal('.0001'),Decimal('.9999')):
            return 'sell_quote_unverified', None
        rounded = bid.to_integral_value(rounding=ROUND_FLOOR)
        quote_net = rounded - fee(rounded, basis['fee_multiplier'])
        return 'complete', (settled, quote_net, sell_cash-sell_fee)
    return 'no_owned_wallet_sell_attempt', None


def decision(groups, days, stopped, incomplete):
    if not stopped:
        return 'collecting'
    if incomplete or len(groups[1]) < 20 or len(days) < 3:
        return 'insufficient_evidence'
    for stress in (1, 2):
        events = groups[stress].values()
        if min(lower_mean([v[1] for v in events]),
               lower_mean([v[1]-v[0] for v in events])) <= 0:
            return 'rejected'
    return 'shadow_evidence_pass'


def retain_entry(trade, wallet, *, freshness):
    if freshness:
        lag = Decimal(str(wallet['received_at'])) - Decimal(str(trade['timestamp']))
        return Decimal(0) <= lag <= Decimal(30)
    src = 100 * finite(trade['price'],Decimal('.0001'),Decimal('.9999'))
    ask = finite(wallet['ask_cents'],1,99).to_integral_value(rounding=ROUND_CEILING)
    charge = finite(wallet['fee_cents'],0,100)
    return ask + charge + 1 - src <= 2


def capture_gap(archives, journal, signals, start, end, *, closed=False):
    """Keep submissions skipped by a prospective restart visible to the gate."""
    ranges = []
    for previous, successor in zip(archives, archives[1:]):
        stopped_at = previous.execute("SELECT value FROM cursors WHERE name='submit_quotes'").fetchone()
        resumed_at = successor.execute("SELECT value FROM cursors WHERE name='first_submission_cursor'").fetchone()
        if not stopped_at or not resumed_at or resumed_at < stopped_at:
            raise ValueError('invalid_capture_transition')
        ranges.append((*stopped_at, *resumed_at))
    newest = archives[-1]
    if closed or newest.execute("SELECT 1 FROM cursors WHERE name='capacity_stop'").fetchone():
        last = newest.execute("SELECT value FROM cursors WHERE name='submit_quotes'").fetchone()
        high = journal.execute('SELECT coalesce(max(rowid),0) FROM submission_quotes').fetchone()[0]
        ranges.append(((last or (0,))[0], high))
    missing = 0
    for low, high in ranges:
        rows = journal.execute("""SELECT client_id FROM submission_quotes
          WHERE rowid>? AND rowid<=? AND json_extract(detail,'$.observed_at')>=?
          AND json_extract(detail,'$.observed_at')<?""", (low, high, start, end))
        for (client,) in rows:
            source = signals.execute('SELECT side FROM signals WHERE id=?', (signal_key(client),)).fetchone()
            if source != ('SELL',):
                missing += 1
    return missing


def summarize(root, *, now=None, freshness=False):
    from .kalshi_wallet_targeted_control import DIRECTORY, SUCCESSOR

    now = time.time() if now is None else now
    experiment, expected_hash = (FRESHNESS_ID, FRESHNESS_HASH) if freshness else (ID, HASH)
    path = Path(__file__).resolve().parents[1] / 'configs' / experiment / 'registration.json'
    raw = path.read_bytes().replace(b'\r\n', b'\n')
    if hashlib.sha256(raw).hexdigest() != expected_hash:
        raise ValueError('shadow_registration_changed')
    protocol = json.loads(raw)
    start, end, cutoff = [datetime.fromisoformat(protocol[k]).timestamp() for k in
                          ('first_quote_utc','last_quote_utc_exclusive','receipt_cutoff_utc')]
    report = dict(registration=experiment, registration_sha256=expected_hash, orders_enabled=False,
                  first_quote_utc=protocol['first_quote_utc'], cutoff_utc=protocol['receipt_cutoff_utc'])
    if now < start:
        return dict(report, state='awaiting_start')
    root = Path(root)
    copy = root / 'ranked-wallet-copy-v1'
    entry, exits = Counter(), Counter()
    days, exit_days = set(), set()
    groups = {s: defaultdict(lambda: [Decimal(0),Decimal(0)]) for s in (1,2)}
    exit_groups = {s: defaultdict(lambda: [Decimal(0),Decimal(0)]) for s in (1,2)}
    actual_exit_delta = Decimal(0)
    with ExitStack() as stack:
        journal = stack.enter_context(closing(read_only(copy / 'journal.sqlite3')))
        signals = stack.enter_context(closing(read_only(copy / 'signals.sqlite3')))
        archives = [stack.enter_context(closing(read_only(root / DIRECTORY / 'quotes.sqlite3')))]
        successor = root / SUCCESSOR / 'quotes.sqlite3'
        if successor.is_file():
            next_archive = stack.enter_context(closing(read_only(successor)))
            if next_archive.execute("SELECT 1 FROM cursors WHERE name='first_submission_cursor'").fetchone():
                archives.append(next_archive)
        if journal.execute('SELECT environment FROM journal_scope').fetchone() != ('demo',):
            raise ValueError('demo_journal_required')
        for db in (*archives, journal, signals):
            db.execute('BEGIN')
        gap = capture_gap(archives, journal, signals, start, end, closed=now >= cutoff)
        rows = []
        for trial in archives:
            for at, ident, body in trial.execute("""SELECT json_extract(detail,'$.submitted_quote_at'),id,detail
              FROM pairs WHERE json_extract(detail,'$.submitted_quote_at')>=?
                AND json_extract(detail,'$.submitted_quote_at')<?
              ORDER BY 1,id LIMIT 101""", (start, end)):
                rows.append((at, ident, body, trial))
        rows.sort(key=lambda row: row[:2])
        if len({row[1] for row in rows}) != len(rows):
            raise ValueError('overlapping_capture_archives')
        for _, ident, body, trial in rows[:100]:
            try:
                pair = json.loads(body)
                wallet = pair['wallet']
                source = signals.execute('SELECT side,trade FROM signals WHERE id=?',
                                         (signal_key(ident),)).fetchone()
                if not source or source[0] != 'BUY':
                    raise ValueError('missing_original_buy')
                trade = json.loads(source[1])
                if not trade['timestamp'] <= trade['observed_at'] <= wallet['received_at'] <= wallet['ready_at']:
                    raise ValueError('noncausal_entry')
                keep = retain_entry(trade, wallet, freshness=freshness)
                quote_day = datetime.fromtimestamp(wallet['received_at'],timezone.utc).date().isoformat()
                if pair['baseline_state'] in ('ioc_no_fill','quarantined_zero_fill'):
                    entry['unfilled'] += 1
                    continue
                fill_row = journal.execute('SELECT detail FROM broker_evidence WHERE client_id=?',
                                           (ident,)).fetchone()
                if pair['baseline_state'] != 'filled' or not fill_row:
                    raise ValueError('missing_entry_fill')
                spent, buy_fee = cash(json.loads(fill_row[0]),wallet['side'])
                outcome_row = trial.execute('SELECT detail FROM outcomes WHERE ticker=?',
                                            (wallet['ticker'],)).fetchone()
                outcome = json.loads(outcome_row[0]) if outcome_row and outcome_row[0] else None
                settled = payout(wallet,outcome) if outcome and outcome['received_at'] < cutoff else None
                sale_state, sale = sell_comparison(journal,signals,wallet,trade,ident,settled,cutoff)
                exits[sale_state] += 1
                parent = wallet['parent']
                if sale and not freshness:
                    hold, modeled_sell, actual_sell = sale
                    actual_exit_delta += actual_sell-hold
                    exit_days.add(quote_day)
                    for stress,buckets in exit_groups.items():
                        values = buckets[parent]
                        values[0] += hold-spent-buy_fee-stress
                        values[1] += modeled_sell-spent-buy_fee-2*stress
                if sale:
                    net, legs = actual_sell-spent-buy_fee, 2
                elif settled is not None and pair.get('broker_join') == 'one_owned_contract_settled':
                    net, legs = Decimal(pair['baseline_settlement_net_cents']), 1
                else:
                    raise ValueError('baseline_close_unverified')
                entry['completed'] += 1
                entry['retained' if keep else 'skipped'] += 1
                if not keep:
                    stressed = net-legs
                    entry['missed_winners' if stressed > 0 else 'avoided_losses' if stressed < 0 else 'flat_skips'] += 1
                days.add(quote_day)
                for stress,buckets in groups.items():
                    adjusted = net-legs*stress
                    values = buckets[parent]
                    values[0] += adjusted
                    values[1] += adjusted if keep else 0
            except (ValueError, KeyError, TypeError, ArithmeticError):
                entry['unresolved'] += 1
    stopped, overflow = now >= cutoff, len(rows) > 100

    def totals(buckets):
        return {str(s): dict(baseline_cents=str(sum(v[0] for v in parents.values())),
                             challenger_cents=str(sum(v[1] for v in parents.values())),
                             delta_cents=str(sum(v[1]-v[0] for v in parents.values())))
                for s,parents in buckets.items()}

    no_exit = {'complete','no_owned_wallet_sell_attempt'}
    report.update(state='closed' if stopped else 'collecting', capacity_exceeded=overflow,
                  considered=min(len(rows),100),
                  entry=dict(counts=dict(entry), independent_events=len(groups[1]), days=len(days),
                             decision=decision(groups,days,stopped,overflow or gap or entry['unresolved']),
                             stress=totals(groups)))
    if gap:
        report['capture_gap_submissions'] = gap
    if not freshness:
        report['exit'] = dict(counts=dict(exits), independent_events=len(exit_groups[1]), days=len(exit_days),
                              actual_sale_vs_settlement_delta_cents=str(actual_exit_delta),
                              decision=decision(exit_groups,exit_days,stopped,overflow or
                                                gap or entry['unresolved'] or any(k not in no_exit for k in exits)),
                              stress=totals(exit_groups))
    return report
