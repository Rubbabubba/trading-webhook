"""Hermes Kalshi demo comparisons. Never submits orders or modifies broker records."""
from collections import Counter,defaultdict
from contextlib import closing
from datetime import datetime
import hashlib
import json
import logging
import time

from .kalshi_research_storage import ENV,save,load,send,space,MB
from .kalshi_research_windows import active,FILES
from .kalshi_wallet_matched_demo import read_only,TICKER
from .kalshi_wallet_monitor import DEMO,public_get
from .kalshi_forward_research import execution, assess, POLICY

RULES=dict(zip('ABCDEFGHIJ',['Current copied fills','Age <35s','Age <45s','No spreads',
    'Age <35s, no spreads','Age <45s, no spreads','Prior profitable wallet',
    'G + age <45s, no spreads','Positive prior net after stress','Hold to settlement']))
VERSION='wallet_demo_forward_20261226_v1'


def ts(value):
    return datetime.fromisoformat(value.replace('Z','+00:00')).timestamp()


def alias(wallet):
    return hashlib.sha256(wallet.encode()).hexdigest()[:12]


def parent(ticker):
    return ticker.split('-')[1]


def ledger(root):
    folder=root/'ranked-wallet-copy-v1'
    rows=[]
    positions={}
    unlinked=[]
    with closing(read_only(folder/'journal.sqlite3')) as db, closing(read_only(folder/'signals.sqlite3')) as signals:
        db.execute('BEGIN')
        if db.execute('SELECT environment FROM journal_scope').fetchone()!=('demo',):
            raise ValueError('demo_required')
        receipts=db.execute("""SELECT b.detail,i.detail,q.detail FROM broker_evidence b
            JOIN economic_intents i ON i.id=b.client_id LEFT JOIN submission_quotes q ON q.client_id=b.client_id
            ORDER BY json_extract(b.detail,'$.order.created_time'),b.client_id""")
        for raw,detail,quote in receipts:
            e=json.loads(raw)
            o=e['order']
            if not float(o['fill_count_fp']):
                continue
            i=json.loads(detail)
            if float(o['fill_count_fp'])!=1 or i['outcome'] not in ('yes','no'):
                raise ValueError('unexpected_fill')
            t=o['ticker']
            at=ts(o['created_time'])
            price=float(e['gross_dollars'])
            if i['outcome']=='no':
                price=1-price
            fee=float(e['fees_dollars'])
            if i['action']=='buy':
                if t in positions:
                    raise ValueError('overlapping_positions')
                q=json.loads(quote)
                trade=json.loads(signals.execute('SELECT trade FROM signals WHERE id=?',
                    (q['wallet_signal_id'],)).fetchone()[0])
                age=q['observed_at']-trade['timestamp']
                if age<0 or q['ticker']!=t or q['environment']!='demo':
                    raise ValueError('invalid_entry_reference')
                r=dict(ticker=t,game=parent(t),wallet=alias(trade['proxy_wallet']),at=at,
                       age=age,price=price,side=i['outcome'],basis=price+fee,net=None,
                       hold=None,end=None,copy_delta=price-float(trade['price']))
                r['entry_cost']=execution(quote,t,i['outcome'],price,fee,at,True)
                rows.append(r)
                positions[t]=r
            elif i['action']=='sell':
                r=positions.pop(t)
                if r['side']!=i['outcome']:
                    raise ValueError('exit_outcome')
                r.update(end=at,net=price-fee-r['basis'],sold=True)
                r['exit_cost']=execution(quote,t,i['outcome'],price,fee,at,False)
                if not quote:
                    external=(i.get('order_mode')==e.get('origin')=='external_broker_close'
                              and bool(o.get('order_id')))
                    unlinked.append(dict(ticker=t,at=at,order_id=o.get('order_id'),
                        reason='external_broker_close' if external else 'broker_sale_without_signal_receipt'))
            else:
                raise ValueError('invalid_intent')
        for t,raw in db.execute('SELECT ticker,detail FROM settlements'):
            r=positions.pop(t)
            s=json.loads(raw)
            if abs(r['price']-float(s[r['side']+'_total_cost_dollars']))>1e-6:
                raise ValueError('settlement_mismatch')
            net=s['revenue']/100-r['basis']
            r.update(net=net,hold=net,end=ts(s['settled_time']))
        from .kalshi_research_storage import signal_counts
        rejected={state:n for side,state,n in signal_counts(signals) if side=='BUY' and state!='filled'}
    return rows,unlinked,rejected


def prior_positive(history):
    return (len({r['game'] for r in history})>=20 and
            len({int(r['end']//86400) for r in history})>=3 and
            sum(r['net'] for r in history)>.02*len(history))


def segment(r):
    return (r['ticker'].split('-')[0],r['side'],r['age']<45)


def eligible(r,history):
    # Decisions use only completed earlier UTC sessions and exclude the same game.
    past=[v for v in history if v['end'] and v['end']<r['at']//86400*86400 and v['game']!=r['game']]
    wallet=prior_positive([v for v in past if v['wallet']==r['wallet']])
    edge=prior_positive([v for v in past if segment(v)==segment(r)])
    fast=r['age']<35
    timely=r['age']<45
    allowed='SPREAD' not in r['ticker'].split('-')[0]
    return dict(zip(RULES,[True,fast,timely,allowed,fast and allowed,timely and allowed,
                           wallet,wallet and timely and allowed,edge,True]))


def metrics(rows,start,field='net'):
    closed=[r for r in rows if r[field] is not None]
    forward=[r for r in closed if r['at']>=start]
    net=round(sum(r[field] for r in closed),6)
    legs=len(closed)+sum(bool(r.get('sold')) for r in closed if field=='net')
    return dict(entries=len(rows),closed=len(closed),pending=len(rows)-len(closed),
                wins=sum(r[field]>0 for r in closed),games=len({r['game'] for r in closed}),
                net_usd=net,stress_1c=round(net-.01*legs,6),stress_2c=round(net-.02*legs,6),
                forward_entries=sum(r['at']>=start for r in rows),forward_closed=len(forward),
                forward_net_usd=round(sum(r[field] for r in forward),6))


def evaluate(rows,start,*,screen=None,now=None):
    groups={k:[] for k in RULES}
    wallets=defaultdict(list)
    history=[]
    for r in sorted(rows,key=lambda r:r['at']):
        for key,keep in eligible(r,history).items():
            if keep:
                groups[key].append(r)
        history.append(r)
        wallets[r['wallet']].append(r)
    tests={k:dict(metrics(v,start,'hold' if k=='J' else 'net'),name=RULES[k]) for k,v in groups.items()}
    if screen is not None:
        screen.update({k:assess(v,start,now,k=='J') for k,v in groups.items()})
    cards={}
    for key,items in wallets.items():
        done=[r for r in items if r['end']]
        recent=sorted(done,key=lambda r:r['end'])[-10:]
        cards[key]=dict(metrics(items,start),mean_age_s=round(sum(r['age'] for r in items)/len(items),2),
            copy_difference_usd=round(sum(r['copy_delta'] for r in items),5),
            recent_ten_usd=round(sum(r['net'] for r in recent),5),
            markets=dict(Counter(r['ticker'].split('-')[0] for r in items)))
    return tests,cards


def outcomes(root,rows,now,read=public_get):
    path=root/'hermes-demo-outcomes.json'
    evidence=load(path)
    sold={r['ticker'] for r in rows if r.get('sold')}
    due=set()
    for r in rows:
        t=r['ticker']
        if r['hold'] is None and (r.get('sold') or r.get('missed')) and not evidence.get(t,{}).get('result'):
            due.add(t)
    for t in sorted(due,key=lambda t:(t not in sold,evidence.get(t,{}).get('checked',0)))[:12]:
        if not TICKER.fullmatch(t) or evidence.get(t,{}).get('checked',0)>now-600:
            continue
        item=evidence[t]=dict(checked=now)
        try:
            body,sent,received,_,_=read(DEMO+'/markets/'+t)
            market=body['market']
            if market['ticker']!=t or not now<=sent<=received<=time.time():
                raise ValueError('invalid_outcome_receipt')
            if market['status']=='finalized' and market['result'] in ('yes','no'):
                item.update(result=market['result'],received=received)
            else:
                item['state']='awaiting_final'
        except Exception as exc:
            from .kalshi_wallet_copy_worker import error_code
            item['error']=error_code(exc)
    save(path,evidence)
    for r in rows:
        item=evidence.get(r['ticker'],{})
        if (r.get('sold') or r.get('missed')) and item.get('result'):
            r['hold_at']=item['received']
            r['hold']=int(item['result']==r['side'])-r['basis']
            if r.get('missed'):
                r.update(net=r['hold'],end=item['received'])
    return Counter(item.get('error','ok') for item in evidence.values())


def missed(root):
    from .kalshi_wallet_profitability import fee
    results=[]
    seen=set()
    for folder in [root/'wallet-occupancy-shadow-v1',*sorted(root.glob('hermes-window-occupancy-*'))]:
        path=folder/'research.sqlite3'
        if not path.exists():
            continue
        with closing(read_only(path)) as db:
            for ident,raw in db.execute("SELECT id,detail FROM captures WHERE json_extract(detail,'$.state')='executable_quote'"):
                if ident in seen:
                    continue
                d=json.loads(raw)
                t=d['mapping']['ticker']
                tr=d['trade']
                price=d['price_cents']
                cost=fee(price,d['fee_basis']['fee_multiplier'])
                results.append(dict(ticker=t,side=d['mapping']['side'],game=parent(t),
                    at=d['completed_at'],age=d['completed_at']-tr['timestamp'],wallet=alias(tr['proxy_wallet']),
                    basis=(price+cost)/100,net=None,end=None,hold=None,missed=True))
                seen.add(ident)
    return results

def capacity_tests(rows,blocked,start):
    # Additional comparison with independent slots. Never infer hypothetical
    # executions from unquoted rejects. Exposure released only on known receipts.
    books={key:[] for key in RULES}
    history=[]
    limits=defaultdict(Counter)
    for r in sorted(rows+blocked,key=lambda r:r['at']):
        day=int(r['at']//86400)
        for key,keep in eligible(r,history).items():
            if not keep:
                continue
            book=books[key]
            open_rows=[v for v in book if not v.get('end') or v['end']>=r['at']
                       or (key=='J' and v.get('sold') and v.get('hold_at',float('inf'))>=r['at'])]
            if (len(open_rows)>=5 or limits[key][day]>=10 or r['basis']>1.05
                or sum(v['basis'] for v in open_rows)+r['basis']>5
                or any(v['ticker']==r['ticker'] for v in open_rows)):
                continue
            field='hold' if key=='J' else 'net'
            if sum(min(0,v[field]) for v in book if v[field] is not None
                   for when in [v.get('hold_at') if key=='J' and v.get('sold') else v['end']]
                   if when and when<r['at'] and int(when//86400)==day)<=-5:
                continue
            limits[key][day]+=1
            book.append(r)
        if not r.get('missed'):
            history.append(r)
    return {key:dict(metrics(v,start,'hold' if key=='J' else 'net'),
                     modeled_replacements=sum(bool(r.get('missed')) for r in v)) for key,v in books.items()}


def report(root,now):
    reg=root/'hermes-registration.json'
    if not reg.exists():
        save(reg,dict(start=now,version=VERSION,rules=RULES))
    registration=load(reg)
    if registration['version']!=VERSION or registration['rules']!=RULES:
        raise ValueError('registration_changed')
    start=registration['start']
    from .kalshi_independent import report as portfolios
    result=portfolios(root,start,now)
    storage=load(root/'hermes-storage.json')
    selected=load(root/'wallet-profitability-v2'/'status.json')
    try:
        extra=diagnostics(root,start,now,storage,selected)
    except Exception as exc:
        logging.exception('Demo diagnostics unavailable')
        extra=dict(faults=['demo_diagnostics_'+type(exc).__name__])
    faults=extra['faults']
    if result['quote_feed']['rejected'].get('current'):
        faults.append('invalid_quote_evidence')
    if selected.get('state')!='observed' or selected.get('errors'):
        faults.append('signal_collection')
    collection=selected.get('collection',{})
    if not 0<=time.time()-collection.get('at',0)<=180 or not collection.get('polled_wallets'):
        faults.append('independent_feed_stalled')
    result['quote_feed'].update(collection=collection,
                                signal_totals=selected.get('observation_state_counts_lifetime',{}),
                                status='evaluating' if result['quote_feed']['candidates'] else 'waiting_for_executable_quote',
                                errors=selected.get('errors',[])[:8])
    if faults:
        for item in result['strategy_screen'].values():
            item['qualified']=False
            item['reasons'].append('research_health')
    for phase in ('forward','replay'):
        comparison=result['game_winner_comparison'][phase]
        for book in comparison['books'].values():
            if faults or book['gaps'] or book['pending']:
                book['screen']['qualified']=False
                book['screen']['reasons'].append('research_health_or_incomplete')
        if faults:
            comparison['delta_net_usd']=None
    return dict(ENV,kind='status',at=time.time(),version=result['forward_policy']['version'],
                storage=storage,copy_registered=start,**result,**extra)


def recent_buys(db, now):
    # Retained events, not the lifetime counters. Include quiet UTC days.
    from datetime import timezone
    days = {}
    for offset in range(6, -1, -1):
        start = (int(now)//86400-offset)*86400
        day = datetime.fromtimestamp(start,timezone.utc).date().isoformat()
        days[day] = dict(db.execute(
            "SELECT state,count(*) FROM signals WHERE side='BUY' AND at>=? AND at<? GROUP BY state",
            (start,min(start+86400,int(now)+1))))
    return days


def diagnostics(root,start,now,storage,selected):
    rows,unlinked,rejected=ledger(root)
    from .kalshi_independent import paired_fills
    with closing(read_only(root/'ranked-wallet-copy-v1'/'signals.sqlite3')) as signals:
        days=recent_buys(signals,now)
    blocked=missed(root)
    errors=outcomes(root,rows+blocked,now)
    tests,wallets=evaluate(rows,start)
    status=load(root/'ranked-wallet-copy-v1'/'status.json')
    life=status.get('lifecycle') or {}
    faults=[]
    if (life.get('state')!='reconciled' or life.get('unresolved_orders')!=0 or
        abs(float(life.get('realized_net_usd',0))-tests['A']['net_usd'])>.0001 or
        tests['A']['pending']!=status.get('open_positions') or now-ts(status['at'])>180):
        faults.append('demo_ledger')
    if now-storage.get('at',0)>300 or storage.get('state')=='reserve' or any(
            now-t>180 for t in storage.get('errors_since',{}).values()):
        faults.append('archive_or_reserve')
    windows={}
    for kind in FILES:
        folder=active(root,kind)
        current=load(folder/'status.json')
        windows[kind]=dict(window=folder.name,**{k:v for k,v in current.items() if k in (
            'at','state','control_quotes','latest_control','pairs','capture_reasons','settlements','pending_settlements',
            'counts','quotes','latest_quote_at','polls','public_trades','last_error','settlement_error','capture_error')})
        if (now-current.get('at',0)>300 or current.get('state') in ('capacity_stop','blocked',
            'capacity_insufficient_coverage','reconciliation_hold') or current.get('settlement_error')
            or current.get('capture_error')):
            faults.append(kind)
    recovered=load(root/'hermes-settlements.json')
    if now-recovered.get('at',0)>600:
        faults.append('legacy_settlements')
    if not selected or now-ts(selected['at'])>300:
        faults.append('wallet_research')
    return dict(copy_baseline=tests['A'],wallets=wallets,windows=windows,faults=faults,
                retained_buy_decisions_utc=days,game_winner_copy_history=paired_fills(rows,start),
                prior_trials=recovered,unlinked_sales=unlinked[-20:],rejected_counts=rejected,
                outcome_lookups=dict(errors),blocked_quotes=metrics(blocked,start),
                separate_slot_simulations=capacity_tests(rows,blocked,start),
                signal_linked_sales=sum(r.get('sold',False) for r in rows)-len(unlinked),
                actual_sales=sum(r.get('sold',False) for r in rows),
                eligible_wallets=len(selected.get('selected_wallets',[])))


def supervise(root):
    while True:
        try:
            packet=report(root,time.time())
            if not send(packet).get('accepted'):
                raise ValueError('research_report_rejected')
            save(root/'hermes-research.json',packet)
        except Exception as exc:
            logging.exception('Kalshi demo research failed: %s',type(exc).__name__)
        time.sleep(60)
