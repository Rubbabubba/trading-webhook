import json

from opportunity_lab import kalshi_wallet_feed_shadow as shadow


def test_shadow_persists_same_contract_and_does_not_fetch_stale_signals(tmp_path):
    ticker = 'KXNBAGAME-26DEC04SASDAL-SAS'
    called = []
    def quote(symbol):
        called.append(symbol)
        return {'quotes': {symbol: {'yap': '0.55', 't': '2026-12-04T00:00:00Z'}}}
    frame = dict(ticker=ticker, environment='demo', observed_at=100,
                 ask='0.55', side='yes', orderbook_fp={'yes_dollars': [['0.40', '2'], ['0.48', '3']]})
    assert shadow.capture(tmp_path, 'signal', frame, read=quote, clock=lambda: 102)
    assert shadow.capture(tmp_path, 'stale', frame, read=quote, clock=lambda: 111)
    rows = [json.loads(row) for row in (tmp_path / shadow.DIRECTORY / 'paired-quotes.jsonl').read_text().splitlines()]
    assert called == [ticker]
    assert rows[0]['state'] == 'paired_quotes' and rows[0]['signal'] == shadow.identity('signal')
    assert rows[0]['kalshi_demo']['yes_dollars'] == ['0.48', '3']
    assert rows[1]['state'] == 'stale_or_invalid_signal' and 'alpaca' not in rows[1]


def test_summary_joins_only_exact_shadow_signal(tmp_path):
    ticker = 'KXNBAGAME-26DEC04SASDAL-SAS'
    row = {'ticker': ticker, 'state': 'paired_quotes', 'started_at': 10, 'finished_at': 11,
           'kalshi_demo': {'ask': '0.55'}, 'alpaca': {'quotes': {ticker: {'yap': '0.55'}}}}
    shadow.record(tmp_path, 'paired-quotes', dict(row, signal='linked'))
    shadow.record(tmp_path, 'paired-quotes', dict(row, signal='missing'))
    shadow.record(tmp_path, 'roster-filters', {'signal': 'linked', 'outside_settlement_hour': [['OTHER', 'no']]})
    shadow.record(tmp_path, 'final-match', {'signal': 'linked', 'result': 'missing_contemporaneous_control'})
    result = shadow.summary(tmp_path)
    assert result['observations'][0]['roster']['exclusions'] == {'outside_settlement_hour': 1}
    assert result['observations'][1]['roster']['exclusions'] == {}
    assert result['observations'][1]['match'] == {}
