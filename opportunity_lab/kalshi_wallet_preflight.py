"""Public wallet IOC readiness probe. Cache only candidate identities, never proofs."""
from collections import Counter
import json
import logging
from pathlib import Path
import time
from urllib.error import HTTPError, URLError

from .kalshi_wallet_monitor import _read_quote, public_get, read_fee, TICKER

BASE = 'https://external-api.kalshi.com/trade-api/v2'


def candidates(rows):
    ranked = []
    for m in rows:
        try:
            bid, ask = float(m['yes_bid_dollars']), float(m['yes_ask_dollars'])
            if not (m['market_type'] == 'binary' and m['status'] == 'active'
                    and 0 < bid < ask < 1 and TICKER.fullmatch(m['ticker'])
                    and TICKER.fullmatch(m['event_ticker'])):
                continue
            ranked.append((float(m.get('volume_24h_fp') or 0), bid - ask, m))
        except (KeyError, TypeError, ValueError):
            continue
    for _, _, m in sorted(ranked, key=lambda x:x[:2], reverse=True):
        yield dict(ticker=m['ticker'], event_ticker=m['event_ticker'],
                   exchange_index=m.get('exchange_index',0), side='yes', kalshi_rules={})


def probe(progress, read=public_get, clock=time.time):
    errors = Counter()
    started = clock()
    def fresh(url, params=None):
        result = read(url, params)
        _, sent, received, age, _ = result
        if not (started <= sent <= received <= clock() and received-sent <= 2
                and (age is None or 0 <= float(age) <= 2)):
            raise ValueError('stale_transport')
        return result
    def choices():
        if progress.get('candidate'):
            yield progress.pop('candidate')
        for _ in range(2):
            params = dict(status='open', limit=200, mve_filter='exclude')
            if progress.get('cursor'):
                params['cursor'] = progress['cursor']
            try:
                page = fresh(BASE+'/markets', params)[0]
            except HTTPError as e:
                if e.code == 400:
                    progress.clear()
                raise
            cursor = page.get('cursor','')
            if not isinstance(cursor,str) or len(cursor)>4096 or len(page['markets'])>200:
                raise ValueError('invalid_catalog')
            progress.update(cursor=cursor)
            yield from candidates(page['markets'])
            if not cursor:
                break
    seen = set()
    try:
        for mapping in choices():
            if mapping['ticker'] in seen:
                continue
            seen.add(mapping['ticker'])
            try:
                quote = _read_quote(mapping, BASE, fresh, environment='production')
                if float(quote['depth']) < 1:
                    raise ValueError('insufficient_depth')
                fee = read_fee(quote, BASE, fresh)
                if not 0 <= clock()-quote['observed_at'] <= 5:
                    raise ValueError('stale_quote')
                progress['candidate'] = mapping
                logging.info('Wallet preflight verified fresh book and %s taker model',fee['fee_type'])
                return True
            except HTTPError as e:
                errors[str(e.code)] += 1
                if e.code == 429:
                    break
            except (ValueError, KeyError, TypeError, URLError, TimeoutError) as e:
                errors[str(e)[:64] if type(e) is ValueError else type(e).__name__] += 1
            if len(seen)>=4 or clock()-started>15:
                break
    except (ValueError, KeyError, TypeError, URLError, TimeoutError) as e:
        errors[type(e).__name__] += 1
    logging.warning('Wallet preflight unverified candidates=%d failures=%s',len(seen),dict(errors))
    return False


def run(key_id, key_path, *, progress_file):
    from .kalshi_account_monitor import AccountClient, collect
    from .kalshi_live_preflight import receipt
    client = AccountClient(key_id,key_path)
    snapshot = collect(client)
    path = Path(progress_file)
    progress = json.loads(path.read_text()) if path.exists() else {}
    verified = probe(progress)
    tmp = path.with_suffix('.tmp')
    tmp.write_text(json.dumps(progress),encoding='utf-8')
    tmp.replace(path)
    return receipt(client,snapshot,verified,verified)
