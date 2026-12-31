"""Ten isolated paper portfolios over public, timestamped quote observations."""
from collections import Counter
from contextlib import closing
import json
from .kalshi_forward_research import assess, POLICY
from .kalshi_wallet_monitor import price_book
from .kalshi_wallet_profitability import fee
from .kalshi_wallet_matched_demo import read_only
from .kalshi_research_storage import load, save
from .kalshi_research_score import RULES, eligible, alias, metrics, parent

NAMES = dict(RULES,A='All eligible signals')
LIMITS = dict(positions=5, daily_buys=10, debit=105, event=210, portfolio=500,
              daily_loss=500, total_loss=1000)
PROTOCOL = dict(POLICY,version='independent_public_books_v1',limits_cents=LIMITS,
                evidence='Modeled one contract at executable production quotes, never fills',
                rules=NAMES)


def leg(d, prefix):
    m=d['mapping']
    buying=prefix=='entry'
    q=d[prefix+'_quote']
    basis=d[prefix+'_fee_basis']
    at=d['entered_at' if buying else 'exited_at']
    signal=d['trade' if buying else 'exit_signal']
    age=at-q['observed_at']
    bid,ask,bd,ad=price_book(q,m['side'])
    px=d[prefix+'_cents']
    cost=d[prefix+'_fee_cents']
    exact=ask if buying else bid
    rounded=-(-100*exact//1) if buying else 100*exact//1
    if not (q['environment']=='production' and q['ticker']==m['ticker']
            and q['side']==m['side'] and q['market']['event_ticker']==m['event_ticker']==basis['event_ticker']
            and basis['schema']=='kalshi_fee_basis_probe_v1'
            and 0<=age<=5 and 0<=at-signal['timestamp']<=90
            and (ad if buying else bd)>=1 and px==rounded and 1<=px<=99
            and cost==fee(px,basis['fee_multiplier'])):
        raise ValueError('invalid_model_leg')
    return dict(fee=cost/100,lag=age,slip=(px/100-float(exact))*(1 if buying else -1))


def candidate(d):
    m=d['mapping']
    t=m['ticker']
    if d['actual_fill'] is not False or d['modeled'] is not True:
        raise ValueError('not_shadow')
    debit=d['entry_cents']+d['entry_fee_cents']
    at=d['entered_at']
    r=dict(at=at,ticker=t,side=m['side'],game=parent(t),wallet=alias(d['wallet']),
           age=d['entry_quote']['observed_at']-d['trade']['timestamp'],
           debit=debit,entry_cost=leg(d,'entry'),net=None,end=None,hold=None,hold_at=None,
           gap=bool(d.get('coverage_gap')))
    if r['age']<0:
        raise ValueError('future_signal')
    if d.get('settled_hold_net_cents') is not None:
        s=d['settlement']
        payout=100*int(s['result']==m['side'])
        if (s['status']!='finalized' or s['result'] not in ('yes','no') or s['ticker']!=t
                or s['event_ticker']!=m['event_ticker'] or d['settled_hold_net_cents']!=payout-debit):
            raise ValueError('invalid_settlement')
        when=(d.get('settlement_receipt') or {}).get('received_at')
        if when and when>=at:
            r.update(hold_at=when,hold=(payout-debit)/100)
    if d['exit_kind']=='wallet_sell':
        net=d['exit_cents']-debit-d['exit_fee_cents']
        if net!=d['net_cents'] or d['exited_at']<at:
            raise ValueError('invalid_exit')
        r.update(sold=True,exit_cost=leg(d,'exit'),net=net/100,end=d['exited_at'])
    elif d['exit_kind']=='settlement':
        r.update(net=r['hold'],end=r['hold_at'])
    return r


def block(book,r):
    at=r['at']
    day=at//86400
    opened=[x for x in book if not x['end'] or x['end']>=at]
    if len(opened)>=LIMITS['positions']:return 'slots'
    if any(x['ticker']==r['ticker'] for x in opened):return 'same_contract'
    if sum(x['at']//86400==day for x in book)>=LIMITS['daily_buys']:return 'daily_buys'
    if r['debit']>LIMITS['debit']:return 'order_cost'
    if sum(x['debit'] for x in opened if x['game']==r['game'])+r['debit']>LIMITS['event']:return 'event'
    risk=sum(x['debit'] for x in opened)+r['debit']
    if risk>LIMITS['portfolio']:return 'portfolio'
    closed=[x for x in book if x['end'] and x['end']<at]
    if risk-sum(round(x['net']*100) for x in closed if x['end']//86400==day)>LIMITS['daily_loss']:return 'daily_loss'
    if risk-sum(round(x['net']*100) for x in closed)>LIMITS['total_loss']:return 'total_loss'


def simulate(rows,start,now):
    history=[]
    books={k:[] for k in NAMES}
    counts={k:Counter() for k in NAMES}
    for r in rows:
        if r['at']>now:continue
        if r['at']>=start:
            choices=eligible(r,history)
            for k,book in books.items():
                reason=block(book,r) if choices[k] else 'filter'
                counts[k][reason or 'accepted']+=1
                if not reason:
                    entry=r.copy()
                    if k=='J':
                        entry.update(net=r['hold'],end=r['hold_at'],sold=False,gap=False)
                    book.append(entry)
        if not r['gap'] and r['end']:
            history.append(r)
    tests={}
    screens={}
    for k,book in books.items():
        tests[k]=dict(metrics(book,start),name=NAMES[k]+' (simulated)')
        s=assess(book,start,now)
        s.update(decisions=dict(counts[k]),seen=sum(counts[k].values()),
                 coverage_gaps=sum(x['gap'] for x in book),actual_fills=False)
        if s['coverage_gaps']:
            s['qualified']=False
            s['reasons'].append('exit_observation_gap')
        screens[k]=s
    return tests,screens


WINNERS = ('KXNBAGAME','KXNFLGAME')
GAME_POLICY = dict(version='game_winner_demo_v1', series=list(WINNERS), limits=LIMITS,
                   exits='copy',authority='research only', baseline='all eligible')


def paired_fills(rows,start):
    # Diagnostic subset only. A skip never implies an alternate fill.
    game=[r for r in rows if r['ticker'].split('-')[0] in WINNERS]
    return dict(all_fills=metrics(rows,start),game_only=metrics(game,start),
                replacements=False,scope='retrospective Demo ledger subset')


def compare_games(rows,start,now):
    books={'all':[], 'game_only':[]}
    decisions={k:Counter() for k in books}
    for r in rows:
        if not start<=r['at']<=now:
            continue
        for key,book in books.items():
            if key=='game_only' and r['ticker'].split('-')[0] not in WINNERS:
                decisions[key]['excluded_series']+=1
                continue
            reason=block(book,r)
            decisions[key][reason or 'accepted']+=1
            if not reason:
                book.append(r)
    result={}
    for key,book in books.items():
        result[key]=dict(metrics(book,start),decisions=dict(decisions[key]),
                         gaps=sum(bool(r['gap']) for r in book),screen=assess(book,start,now))
    complete=all(b['closed'] and not b['pending'] and not b['gaps'] for b in result.values())
    return dict(books=result,actual_fills=False,orders_enabled=False,start=start,
                delta_net_usd=round(result['game_only']['net_usd']-result['all']['net_usd'],6)
                if complete else None)


def report(root,registration,now):
    path=root/'independent-registration.json'
    if not path.exists():
        save(path,dict(start=now,protocol=PROTOCOL))
    reg=load(path)
    if reg['protocol']!=PROTOCOL or not registration<=reg['start']<=now:
        raise ValueError('screen_registration_changed')
    start=reg['start']
    rows=[]
    invalid=Counter()
    with closing(read_only(root/'wallet-profitability-v2'/'research.sqlite3')) as db:
        for raw, in db.execute("SELECT detail FROM trades WHERE phase!='coverage' ORDER BY json_extract(detail,'$.entered_at'),id"):
            d=json.loads(raw)
            try:
                rows.append(candidate(d))
            except (TypeError,KeyError,ArithmeticError,IndexError,ValueError):
                invalid['current' if d['entered_at']>=start else 'prior']+=1
    tests,screen=simulate(rows,start,now)
    # Keep the original A-J registration immutable across deploys.
    game_path=root/'game-winner-registration.json'
    if not game_path.exists():
        save(game_path,dict(start=now,policy=GAME_POLICY))
    game=load(game_path)
    if game['policy']!=GAME_POLICY or not start<=game['start']<=now:
        raise ValueError('game_registration_changed')
    comparison=dict(policy=GAME_POLICY,forward=compare_games(rows,game['start'],now),
                    replay=compare_games([r for r in rows if r['at']<game['start']],start,now))
    replay,replay_screen=simulate([r for r in rows if r['at']<start],registration,now)
    return dict(registered=start,tests=tests,strategy_screen=screen,forward_policy=PROTOCOL,
                game_winner_comparison=comparison,
                prior_quote_replay={k:v['entries'] for k,v in replay.items()},
                prior_decisions={k:v['decisions'] for k,v in replay_screen.items()},
                quote_feed=dict(rejected=dict(invalid),last_entry=max((r['at'] for r in rows),default=None),
                    candidates=sum(start<=r['at']<=now for r in rows),
                    replay_candidates=sum(registration<=r['at']<start for r in rows)))
