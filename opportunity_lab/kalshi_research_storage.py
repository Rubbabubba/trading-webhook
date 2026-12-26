"""Verified research rotation. No order database is opened writable."""
import base64
from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import time
from urllib.parse import urlparse
from urllib.request import Request, build_opener, HTTPRedirectHandler
import zlib

MB=1024*1024
FLOOR=128*MB
PREFIX='hermes-window-'
ENV=dict(environment='demo',orders_enabled=False)


class Direct(HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        return None


def send(packet):
    url=os.environ['LIFE_OS_KALSHI_INGEST_URL']
    p=urlparse(url)
    if (p.scheme!='https' or p.path!='/ingest/kalshi' or p.username or p.password
            or p.query or p.fragment or not p.hostname):
        raise ValueError('invalid_hermes_origin')
    body=json.dumps(dict(packet,**ENV),separators=(',',':'),allow_nan=False).encode()
    if len(body)>195000:
        raise ValueError('continuity_size')
    req=Request(url+'/continuity',body,{'Content-Type':'application/json',
                'Authorization':'Bearer '+os.environ['LIFE_OS_KALSHI_INGEST_TOKEN']})
    with build_opener(Direct()).open(req,timeout=12) as res:
        return json.loads(res.read(1024))


def archive(raw,post=send):
    key=hashlib.sha256(raw).hexdigest()
    payload=base64.b64encode(zlib.compress(raw,5)).decode()
    if len(raw)>MB or len(payload)>190000:
        if len(raw)<2:
            raise ValueError('page_size')
        i=len(raw)//2
        children=[archive(piece,post) for piece in (raw[:i],raw[i:])]
        return archive(json.dumps(dict(parts=children,sha256=key,bytes=len(raw))).encode(),post)
    ack=post(dict(kind='archive',sha256=key,body=payload))
    if ack.get('verified')!=key or ack.get('bytes')!=len(raw):
        raise ValueError('unverified_archive')
    return key


def save(path,value):
    tmp=path.with_suffix('.new')
    tmp.write_text(json.dumps(value,allow_nan=False))
    tmp.replace(path)


def load(path):
    return json.loads(path.read_bytes()) if path.exists() else {}


# Retain every identity, clock and outcome. Only terminal details are replaced
# after a committed, decompressed readback. Never compact owner or fill rows.
TABLES={
    'observations':('wallet-profitability-v2/research.sqlite3','detail',
        "state NOT IN ('observed','modeled_entry','modeled_exit','modeled_coverage_entry')"),
    'signals':('ranked-wallet-copy-v1/signals.sqlite3','trade',
        "side='BUY' AND state IN ('demo_entry_limit','stale','unsupported_sports_event','wallet_outside_current_cohort')"),
    'decisions':('wallet-profitability-v2/research.sqlite3','detail','1=1')}


def rotate(root,name,now,post=send):
    path,column,condition=TABLES[name]
    if not (root/path).is_file():
        return 0
    with closing(sqlite3.connect(root/path,timeout=9)) as db:
        key='at' if name=='decisions' else 'id'
        db.execute('CREATE TABLE IF NOT EXISTS hermes_receipts(name TEXT PRIMARY KEY,cursor INTEGER)')
        cursor=db.execute('SELECT cursor FROM hermes_receipts WHERE name=?',(name,)).fetchone()
        rows=db.execute(f'SELECT rowid,{key},at,{column} FROM {name} WHERE rowid>? AND at<? AND ({condition}) '
                        f'AND length({column})>100 ORDER BY rowid LIMIT 400',
                        (cursor[0] if cursor else 0,now-2*86400)).fetchall()
        if not rows:
            return 0
        batch=[]
        size=0
        for r in rows:
            if batch and size+len(r[3])>520000:
                break
            size+=len(r[3])
            batch.append(r)
        ref=archive(json.dumps(dict(table=name,rows=batch),separators=(',',':')).encode(),post)
        with db:
            for i,(rid,identity,at,original) in enumerate(batch):
                pointer=json.dumps(dict(archive=ref,index=i),separators=(',',':'))
                updated=db.execute(f'UPDATE {name} SET {column}=? WHERE rowid=? AND {key}=? AND at=? '
                                   f'AND {column}=? AND ({condition})',(pointer,rid,identity,at,original))
                if updated.rowcount!=1:
                    raise ValueError('archive_source_changed')
            db.execute('INSERT OR REPLACE INTO hermes_receipts VALUES(?,?)',(name,batch[-1][0]))
        return size


def space(root,now):
    info=shutil.disk_usage(root)
    path=root/'hermes-capacity.json'
    old=load(path)
    sample=[p for p in old.get('samples',[]) if now-p[0]<=86400]
    if not sample or now-sample[-1][0]>=300:
        sample.append([now,info.free])
    span=now-sample[0][0]
    rate=max(0,(sample[0][1]-info.free)*86400/span) if span>=1800 else None
    forecast=round((info.free-FLOOR)/rate,2) if rate else None
    urgent=info.free<256*MB or (forecast is not None and forecast<7)
    save(path,dict(samples=sample,archived=old.get('archived',0)))
    return dict(free_mib=round(info.free/MB,1),reserve_mib=128,days_to_reserve=forecast,
                daily_growth_mib=round(rate/MB,2) if rate is not None else None,
                state='reserve' if info.free<FLOOR else 'accelerated' if urgent else 'normal',
                raw_bytes_archived=old.get('archived',0))


def rotate_sources(root,now):
    amount=0
    errors={}
    for name in TABLES:
        if shutil.disk_usage(root).free<16*MB:
            errors[name]='disk_floor'
            break
        try:
            amount+=rotate(root,name,now)
        except Exception as exc:
            errors[name]=type(exc).__name__
    return amount,errors


def maintain(root):
    import logging
    while True:
        try:
            info=space(root,time.time())
            amount,errors=rotate_sources(root,time.time())
            prior=load(root/'hermes-storage.json').get('errors_since',{})
            info.update(errors=errors,errors_since={k:prior.get(k,time.time()) for k in errors})
            path=root/'hermes-capacity.json'
            data=load(path)
            data['archived']+=amount
            save(path,data)
            save(root/'hermes-storage.json',dict(info,at=time.time(),archived_batch=amount))
            time.sleep((2 if info['state']!='normal' else 6) if amount else (12 if errors else 120))
        except Exception as exc:
            logging.warning('Kalshi demo archive: %s',type(exc).__name__)
            time.sleep(45)
