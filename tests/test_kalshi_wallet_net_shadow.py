from datetime import datetime
from decimal import Decimal
from collections import defaultdict

from opportunity_lab.kalshi_wallet_net_shadow import cash, decision, summarize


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
