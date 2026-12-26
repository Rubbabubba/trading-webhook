"""Independent research evidence only. No grants, strategy selection or orders."""
from math import isfinite
from .wallet_qualification import score, POLICY as WALLET

POLICY = dict(version='demo_fill_screen_v1', minimum_days=3, minimum_events=10,
              minimum_resolved=20, stress_cents_per_leg=1, confidence_multiplier=3.5,
              split='whole UTC entry days, first eligible block then all later days',
              evidence='demo fills only, prior complete UTC days, no replacements',
              authority='research only')


def execution(raw, ticker, side, price, fee, created, buy):
    """Adverse price difference to the submitted executable side, already reflected in P&L."""
    import json
    from .kalshi_wallet_monitor import price_book
    try:
        q = json.loads(raw)
        bid,ask,bd,ad = price_book(q,side)
        lag = created-q['observed_at']
        if (q['environment']!='demo' or q['ticker']!=ticker or q['side']!=side
                or not 0<=lag<=5 or (ad if buy else bd)<1
                or not 0<price<1 or not isfinite(fee) or fee<0):
            return None
        return dict(fee=fee, lag=lag, slip=price-float(ask) if buy else float(bid)-price)
    except (ValueError, KeyError, TypeError, ArithmeticError):
        return None


def assess(rows,start,now,hold=False):
    # Freeze the split from entry counts, never from winners or the order of exits.
    cutoff = now//86400*86400
    forward = sorted((r for r in rows if start<=r['at']<cutoff),key=lambda r:r['at'])
    days,events=set(),set()
    boundary=None
    evidence=[]
    costs=[]
    missing=pending=0
    for i,r in enumerate(forward,1):
        day=int(r['at']//86400)
        days.add(day)
        events.add(r['game'])
        if boundary is None and i>=POLICY['minimum_resolved'] and len(days)>=POLICY['minimum_days'] and len(events)>=POLICY['minimum_events']:
            boundary=day
        sale=bool(r.get('sold')) and not hold
        end=r.get('hold_at') if hold and r.get('sold') else r['end']
        net=r['hold' if hold else 'net']
        value=None
        if net is None or not end or not r['at']<=end<cutoff:
            pending+=1
        else:
            legs=[r.get('entry_cost')]
            if sale:
                legs.append(r.get('exit_cost'))
            if None in legs or not isfinite(net):
                missing+=1
            else:
                costs.extend(legs)
                value=round(net*100,6)
        evidence.append(dict(event=r['game'],day=day,net_cents=value,
                             phase='training' if boundary is None or day<=boundary else 'holdout',
                             exit_kind='wallet_sell' if sale else 'settlement'))
    result=score(evidence)
    for phase in ('training','holdout'):
        block=result[phase]
        if block['event_standard_error_cents'] is not None:
            lower=block['event_mean_cents']-POLICY['confidence_multiplier']*block['event_standard_error_cents']
            block['screen_lower_cents']=round(lower,6)
            if lower<=0:
                result['reasons'].append(phase+':ten_strategy_confidence')
    if any(POLICY[k]!=WALLET[k] for k in ('minimum_days','minimum_events','minimum_resolved','stress_cents_per_leg')):
        result['reasons'].append('policy_changed')
    if missing:
        result['reasons'].append('execution_evidence_missing')
    result.update(qualified=not result['reasons'], pending=pending, missing_costs=missing,
                  evaluated_entries=len(evidence), verified_legs=len(costs),
                  fees_usd=round(sum(c['fee'] for c in costs),6),
                  adverse_slippage_usd=round(sum(c['slip'] for c in costs),6),
                  max_quote_to_order_s=round(max((c['lag'] for c in costs),default=0),4))
    return result
