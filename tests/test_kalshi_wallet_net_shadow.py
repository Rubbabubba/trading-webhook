from datetime import datetime
from decimal import Decimal
from collections import defaultdict

from opportunity_lab.kalshi_wallet_net_shadow import cash, decision, retain_entry, summarize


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
