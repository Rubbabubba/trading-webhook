import json
from opportunity_lab.kalshi_wallet_preflight import probe
from opportunity_lab.kalshi_forward_research import execution,assess
from opportunity_lab.kalshi_research_score import evaluate

BOOK=dict(orderbook_fp=dict(yes_dollars=[['0.40','2']],no_dollars=[['0.55','2']]))


def test_wallet_read_only_fresh_revalidation():
    market=dict(ticker='T',event_ticker='E',status='active',market_type='binary',exchange_index=3,
                yes_bid_dollars='0.4',yes_ask_dollars='0.45')
    series=dict(ticker='S',fee_type='quadratic_with_maker_fees',fee_multiplier=1,exchange_index=3)
    calls=[]
    def read(url,params):
        calls.append(url)
        result={'markets':dict(markets=[dict(market,yes_bid_dollars='0')]*10+[market]),
                'T':dict(market=market),'orderbook':BOOK,'E':dict(event=dict(event_ticker='E',series_ticker='S',exchange_index=3)),
                'S':dict(series=series)}[url.split('/')[-1]]
        return result,100,100,0,None
    p={}
    assert probe(p,read,lambda:100)
    assert len(calls)==5
    assert probe(p,read,lambda:100) and len(calls)==9
    series['exchange_index']=1
    assert not probe(p,read,lambda:100)
    series['exchange_index']=3
    assert not probe({},read,lambda:106)
    series['fee_type']='unknown'
    assert not probe({},read,lambda:100)
    assert not probe({},lambda *a:(*read(*a)[:3],9,None),lambda:100)


def test_execution_costs_are_directional():
    raw=json.dumps(dict(BOOK,ticker='T',side='yes',environment='demo',observed_at=100))
    assert round(execution(raw,'T','yes',.46,.01,101,True)['slip'],3)==.01
    assert round(execution(raw,'T','yes',.39,.01,101,False)['slip'],3)==.01
    assert execution(raw,'T','yes',.45,.01,106,True) is None
    assert execution(None,'T','yes',.45,.01,101,True) is None


def test_frozen_forward_only_screen():
    day=86400
    cost=dict(slip=.01,fee=.02,lag=1)
    rows=[dict(at=i//7*day+10+i,end=i//7*day+100+i,net=.1,hold=-.2,
               game=str(i),ticker='TEST-X-Y',wallet='abc',age=20,side='yes',
               sold=True,entry_cost=cost,exit_cost=cost,hold_at=i//7*day+120+i,copy_delta=0) for i in range(42)]
    s={}
    evaluate(rows,1,screen=s,now=6*day)
    assert set(s)==set('ABCDEFGHIJ') and s['E']['qualified'] and not s['J']['qualified']
    assert s['E']['fees_usd']==1.68 and s['J']['fees_usd']==.84
    assert s['E']['training']['resolved']==s['E']['holdout']['resolved']==21
    assert not assess(rows,day,6*day)['qualified']
    assert not assess(rows,1,6*day-1)['qualified']
    assert not assess([dict(r,net=.019) for r in rows],1,6*day)['qualified']
    assert not assess([dict(r,game='same') for r in rows],1,6*day)['qualified']
    rows[-1]['end']=6*day
    assert not assess(rows,1,6*day)['qualified']
    rows[-1]['end']-=1
    rows[-1]['exit_cost']=None
    assert assess(rows,1,6*day)['missing_costs']==1
