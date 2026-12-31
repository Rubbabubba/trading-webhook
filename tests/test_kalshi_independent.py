import io
import json
import sqlite3
import pytest
from opportunity_lab import kalshi_independent as lab
from opportunity_lab import kalshi_research_score as scores
from opportunity_lab.kalshi_wallet_profitability import research_reader
from opportunity_lab.kalshi_wallet_sports import SOURCE


def quote(i,at=1000,age=30):
    t=f'KXNBAGAME-G{i}-X'
    return dict(modeled=True,actual_fill=False,trade=dict(timestamp=at-age),
        entry_cents=45,entry_fee_cents=2,entered_at=at,exit_kind=None,wallet='user',
        mapping=dict(side='yes',ticker=t,event_ticker='E'),
        entry_quote=dict(environment='production',observed_at=at-1,ticker=t,side='yes',
                market=dict(event_ticker='E'),orderbook_fp=dict(yes_dollars=[['0.40','1']],no_dollars=[['0.55','1']])),
        entry_fee_basis=dict(schema='kalshi_fee_basis_probe_v1',fee_multiplier='1',event_ticker='E'))


def test_ten_separate_decisions_and_limits():
    data=[lab.candidate(quote(i,1000+i,60)) for i in range(5)]
    data.append(lab.candidate(quote(6,1010)))
    tests,screen=lab.simulate(data,900,1100)
    assert all(s['seen']==6 for s in screen.values()) and len(tests)==10
    assert tests['A']['entries']==5 and screen['A']['decisions']['slots']==1
    assert tests['E']['entries']==1 and tests['G']['entries']==0
    assert not any(s['qualified'] for s in screen.values())
    data[0].update(sold=True,end=1008,net=.05,hold_at=1100,hold=-.47)
    tests,_=lab.simulate(data,900,1200)
    assert tests['A']['entries']==6 and tests['J']['entries']==5
    assert tests['A']['net_usd']==.05 and tests['J']['net_usd']==-.47


def test_no_copy_journal_and_no_backdating(tmp_path):
    folder=tmp_path/'wallet-profitability-v2'
    folder.mkdir()
    db=sqlite3.connect(folder/'research.sqlite3')
    db.execute('create table trades(id,phase,detail)')
    for i in range(2):
        db.execute('insert into trades values(?,?,?)',(i,'training',json.dumps(quote(i,1000+i*100))))
    db.commit()
    scores.save(tmp_path/'hermes-registration.json',dict(start=900,version=scores.VERSION,rules=scores.RULES))
    first=scores.report(tmp_path,1050)
    assert first['game_winner_comparison']['forward']['books']['all']['entries']==0
    assert first['quote_feed']['replay_candidates']==1
    assert first['tests']['A']['entries']==0
    for _ in range(2):
        packet=scores.report(tmp_path,1200)
        assert packet['tests']['E']['entries']==1
        assert packet['orders_enabled'] is False
        assert packet['quote_feed']['candidates']==1
        assert packet['game_winner_comparison']['forward']['books']['game_only']['entries']==1
        assert packet['game_winner_comparison']['forward']['delta_net_usd'] is None
        assert all(s['seen']==1 for s in packet['strategy_screen'].values())
    db.close()


def test_demo_market_reads_and_retained_counts():
    from opportunity_lab.kalshi_wallet_monitor import DEMO
    from opportunity_lab.kalshi_wallet_copy_worker import WalletCopy
    from opportunity_lab.kalshi_wallet_matched_demo import DEMO as control
    assert control==WalletCopy.market_base==DEMO=='https://external-api-read.demo.kalshi.co/trade-api/v2'
    db=sqlite3.connect(':memory:')
    db.executescript("""CREATE TABLE signals(side,at,state);
        INSERT INTO signals VALUES ('BUY',864000,'http_410'),('SELL',864001,'filled'),
            ('BUY',864002,'filled'),('BUY',863999,'stale');""")
    days=list(scores.recent_buys(db,864001).values())
    assert days[-1]=={'http_410':1} and days[-2]=={'stale':1}
    db.close()


def test_winners_separate_slots_and_net_costs():
    rows=[lab.candidate(quote(i,1000+i)) for i in range(6)]
    for r in rows[:5]:
        r.update(ticker=r['ticker'].replace('GAME','SPREAD'),net=-.47,end=1010)
    rows[-1].update(net=.53,end=1011)
    report=lab.compare_games(rows,1000,1020)
    assert report['books']['all']['net_usd']==-2.35
    assert report['books']['game_only']['stress_1c']==.52
    assert report['delta_net_usd']==2.88
    assert not report['orders_enabled']
    rows[-1]['gap']=True
    assert lab.compare_games(rows,1000,1020)['delta_net_usd'] is None


def test_missing_evidence_does_not_create_entries():
    d=quote(1)
    d['entry_quote']['observed_at']-=10
    with pytest.raises(ValueError):lab.candidate(d)
    r=lab.candidate(dict(quote(2),coverage_gap=True))
    _,s=lab.simulate([r],900,1200)
    assert 'exit_observation_gap' in s['A']['reasons']
    assert not s['J']['coverage_gaps']


def test_oversized_event_metadata_only(monkeypatch):
    import urllib.request
    calls=[]
    class Reader:
        def open(self,request,timeout):
            calls.append(request.full_url)
            return io.BytesIO(json.dumps([dict(slug='nba',title='game',markets=[
                dict(conditionId='yes',extra='b'*2100000)])]).encode())
    monkeypatch.setattr(urllib.request,'build_opener',lambda *a:Reader())
    read=research_reader()
    for _ in range(2):
        assert read(SOURCE,dict(slug='nba'))[0][0]['markets']==[{'conditionId':'yes'}]
    assert len(calls)==1
    read.reset()
    read(SOURCE,dict(slug='nba'))
    assert len(calls)==2
