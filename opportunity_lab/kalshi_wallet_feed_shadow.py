"""Bounded paired quote capture. The copier only offers an in-memory observation."""
import hashlib
import json
import os
from pathlib import Path
from queue import Full, Queue
import shutil
import time
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, build_opener

from .kalshi_wallet_monitor import NoRedirect


DIRECTORY = 'wallet-feed-shadow-20261204'
BYTE_LIMIT = 4 * 1024 * 1024
FREE_FLOOR = 128 * 1024 * 1024
pending = Queue(maxsize=1)
dropped = 0


def identity(client):
    return hashlib.sha256(client.encode()).hexdigest()


def offer(client, frame):
    global dropped
    try:
        pending.put_nowait((client, frame))
    except Full:
        dropped += 1


def available(root, path, extra=0):
    used = path.stat().st_size if path.exists() else 0
    return extra + used < BYTE_LIMIT and shutil.disk_usage(root).free >= FREE_FLOOR


def record(root, name, value):
    data = json.dumps(value, allow_nan=False, separators=(',', ':'), sort_keys=True).encode() + b'\n'
    folder = Path(root) / DIRECTORY
    path = folder / (name + '.jsonl')
    if not available(root, path, len(data)):
        return False
    folder.mkdir(exist_ok=True)
    with path.open('ab') as stream:
        stream.write(data)
    return True


def alpaca(ticker):
    target = urlsplit(os.getenv('LIFE_OS_KALSHI_INGEST_URL', ''))
    secret = os.getenv('LIFE_OS_KALSHI_INGEST_TOKEN', '')
    if (not secret or target.scheme != 'https' or target.path != '/ingest/kalshi'
            or target.username or target.password):
        raise ValueError('shadow_relay_unconfigured')
    url = target._replace(path='/research/kalshi/shadow-quote',
                          query=urlencode({'symbols': ticker}), fragment='').geturl()
    request = Request(url, headers={'Authorization': 'Bearer ' + secret})
    with build_opener(NoRedirect()).open(request, timeout=7) as response:
        raw = response.read(16385)
    if len(raw) > 16384:
        raise ValueError('shadow_quote_response_limit')
    return json.loads(raw)


def capture(root, client, frame, read=alpaca, clock=time.time):
    if not available(root, Path(root) / DIRECTORY / 'paired-quotes.jsonl', 16384):
        return False
    ticker = frame['ticker']
    started = clock()
    row = {'signal': identity(client), 'ticker': ticker, 'started_at': started,
           'queue_drops': dropped,
           'kalshi_demo': {k: frame[k] for k in ('observed_at', 'side', 'bid', 'ask',
                         'depth', 'http_age', 'http_date', 'orderbook_fp') if k in frame}}
    # Keep only the top of each direct book and its size.
    for side, ladder in row['kalshi_demo'].pop('orderbook_fp', {}).items():
        if side in ('yes_dollars', 'no_dollars') and ladder:
            from decimal import Decimal
            row['kalshi_demo'][side] = max(ladder, key=lambda level: Decimal(level[0]))
    if frame.get('environment') != 'demo' or not 0 <= started - frame['observed_at'] <= 10:
        row['state'] = 'stale_or_invalid_signal'
    else:
        try:
            row['alpaca'] = read(ticker)
            row['state'] = 'paired_quotes' if ticker in row['alpaca']['quotes'] else 'alpaca_quote_missing'
        except (OSError, ValueError, TypeError, KeyError) as error:
            row['state'] = 'alpaca_read_failed'
            row['error'] = type(error).__name__
    row['finished_at'] = clock()
    return record(root, 'paired-quotes', row)


def run(root):
    while True:
        client, frame = pending.get()
        try:
            if not capture(root, client, frame):
                print('Wallet quote shadow evidence capacity reached', flush=True)
        except (OSError, ValueError, TypeError, KeyError) as error:
            print('Wallet quote shadow capture failed: ' + type(error).__name__, flush=True)
