from datetime import datetime
from decimal import Decimal
from collections import defaultdict
from contextlib import closing
import sqlite3

from opportunity_lab.kalshi_wallet_net_shadow import capture_gap, cash, decision, retain_entry, summarize


def test_shadow_will_not_read_archive_before_registration(tmp_path):
    at = datetime.fromisoformat('2026-12-05T19:59:59+00:00').timestamp()
    out = summarize(tmp_path, now=at)
    assert out['state'] == 'awaiting_start'
    assert out['orders_enabled'] is False


def test_decision_requires_complete_independent_events_and_two_cost_stresses():
    parents = {str(i): [Decimal(0), Decimal(1)] for i in range(20)}
    good = {1: parents, 2: parents}
    assert decision(good, {1,2,3}, False, False) == 'collecting'
    assert decision(good, {1,2,3}, True, True) == 'insufficient_evidence'
    assert decision(good, {1,2}, True, False) == 'insufficient_evidence'
    assert decision(good, {1,2,3}, True, False) == 'shadow_evidence_pass'
    bad = {1: parents, 2: {k: [Decimal(0),Decimal(-1)] for k in parents}}
    assert decision(bad, {1,2,3}, True, False) == 'rejected'


def test_no_fill_cash_uses_complement_and_real_fees():
    fills = dict(gross_dollars='0.40', fees_dollars='0.02',
                 fills=[dict(count_fp='0.25'),dict(count_fp='0.75')])
    assert cash(fills,'no') == (Decimal('60'),Decimal('2'))


def test_freshness_is_separate_and_never_reads_the_training_archive(tmp_path):
    now = datetime.fromisoformat('2026-12-06T23:59:59+00:00').timestamp()
    report = summarize(tmp_path, now=now, freshness=True)
    assert report['state'] == 'awaiting_start'
    assert report['orders_enabled'] is False
    assert report['registration'] == 'kalshi_wallet_freshness_shadow_v1_20261206'


def test_freshness_boundary_uses_source_not_poll_time_or_price():
    trade = {'timestamp': 100, 'observed_at': 129, 'price': '.50'}
    wallet = {'received_at': 130, 'ask_cents': 52, 'fee_cents': 2}
    assert retain_entry(trade, wallet, freshness=True)
    assert not retain_entry(trade, wallet, freshness=False)
    assert not retain_entry(trade, {**wallet, 'received_at': 130.000001}, freshness=True)


def test_capture_gap_counts_only_in_window_non_sell_receipts():
    with (closing(sqlite3.connect(':memory:')) as original,
          closing(sqlite3.connect(':memory:')) as successor,
          closing(sqlite3.connect(':memory:')) as journal,
          closing(sqlite3.connect(':memory:')) as signals):
        for db in (original, successor):
            db.execute('CREATE TABLE cursors (name TEXT, value INTEGER)')
        original.execute("INSERT INTO cursors VALUES ('submit_quotes',1)")
        successor.execute("INSERT INTO cursors VALUES ('first_submission_cursor',4)")
        successor.execute("INSERT INTO cursors VALUES ('submit_quotes',4)")
        journal.execute('CREATE TABLE submission_quotes (client_id TEXT, detail TEXT)')
        signals.execute('CREATE TABLE signals (id TEXT, side TEXT)')
        for rowid, key, at in ((1,'a',10), (2,'b',10), (3,'c',10), (4,'d',30), (5,'e',10)):
            journal.execute('INSERT INTO submission_quotes VALUES (?,?)',
                            ('wallet-copy-' + key*64, '{"observed_at":' + str(at) + '}'))
            signals.execute('INSERT INTO signals VALUES (?,?)', (key*64, 'SELL' if rowid == 3 else 'BUY'))
        assert capture_gap([original, successor], journal, signals, 10, 20) == 1
        assert capture_gap([original, successor], journal, signals, 10, 20, closed=True) == 2
