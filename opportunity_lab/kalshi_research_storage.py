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


def send(packet,timeout=12):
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
    with build_opener(Direct()).open(req,timeout=timeout) as res:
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


def growth(samples):
    # Each retained allocation already reduces free space. A single restore
    # or cleanup must not be extrapolated as a recurring daily change.
    from statistics import median
    if len(samples)<5 or samples[-1][0]-samples[0][0]<1800:
        return None
    def trend(rows):
        # Median slopes over separated samples resist a startup step.
        return median((v-w)*86400/(b-a) for i,(a,v) in enumerate(rows)
                      for b,w in rows[i+1:] if b>a)
    return max(0,trend(samples),trend(samples[-7:]))


def compact_research(root):
    # Only the demo research DB. SQLite owns the rollback journal and
    # atomic commit. Run before the observation writer or archive cursors.
    path=root/TABLES['observations'][0]
    if not path.is_file():
        return
    before=path.stat().st_size
    with closing(sqlite3.connect(path,timeout=5,isolation_level=None)) as db:
        if db.execute('PRAGMA auto_vacuum').fetchone()[0]==2:
            return
        if shutil.disk_usage(root).free<2*before+FLOOR+128*MB:
            raise ValueError('compaction_reserve')
        from .wallet_qualification import POLICY_HASH
        if db.execute('SELECT hash FROM protocol WHERE id=1').fetchone()!=(POLICY_HASH,):
            raise ValueError('unexpected_protocol')
        if db.execute('PRAGMA journal_mode').fetchone()[0]!='delete':
            raise ValueError('unexpected_journal')
        def counts():
            return [db.execute('SELECT count(*) FROM '+t).fetchone()[0]
                    for t in ('observations','decisions','trades')]
        baseline=counts()
        db.execute('PRAGMA synchronous=FULL')
        db.execute('PRAGMA auto_vacuum=INCREMENTAL')
        db.execute('VACUUM')
        if counts()!=baseline or db.execute('PRAGMA quick_check').fetchall()!=[('ok',)]:
            raise ValueError('verification_failed')
        if db.execute('PRAGMA auto_vacuum').fetchone()[0]!=2:
            raise ValueError('incremental_unavailable')
        # Numeric progress hints may change in a rebuild. Recheck eligibility
        # once. Already archived pointers are shorter than the size filter.
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='hermes_receipts'").fetchone():
            db.execute("UPDATE hermes_receipts SET cursor=0 WHERE name in ('decisions','observations')")
    save(root/'hermes-compaction.json',dict(at=time.time(),before=before,after=path.stat().st_size,
         verified_counts=baseline,incremental=True))


def trim(root):
    path=root/TABLES['observations'][0]
    if not path.is_file() or shutil.disk_usage(root).free<24*MB:
        return
    with closing(sqlite3.connect(path,timeout=2,isolation_level=None)) as db:
        if db.execute('PRAGMA auto_vacuum').fetchone()[0]==2 and db.execute(
                'PRAGMA freelist_count').fetchone()[0]>1024:
            db.execute('PRAGMA incremental_vacuum(256)').fetchall()


def reusable(root):
    result={}
    for name in ('observations','signals'):
        path=root/TABLES[name][0]
        if not path.exists():
            continue
        with closing(sqlite3.connect(path.resolve().as_uri()+'?mode=ro',uri=True,timeout=2)) as db:
            pages=db.execute('pragma freelist_count').fetchone()[0]
            size=db.execute('pragma page_size').fetchone()[0]
            result[name]=round(pages*size/MB,2)
    return result


def offload(root):
    path=root/'hermes-tier.json'
    result={}
    while True:
        try:
            result=send(dict(kind='tier'),timeout=75)
            result.update(checked=time.time())
            save(path,result)
            time.sleep(90 if result['buffer_bytes']>=32*MB else 300)
        except Exception as exc:
            result.update(error=type(exc).__name__,failed_since=result.get('failed_since',time.time()))
            save(path,result)
            time.sleep(90)


def space(root,now):
    info=shutil.disk_usage(root)
    path=root/'hermes-capacity.json'
    old=load(path)
    sample=[p for p in old.get('samples',[]) if now-p[0]<=86400]
    if not sample or now-sample[-1][0]>=300:
        sample.append([now,info.free])
    span=now-sample[0][0]
    rate=growth(sample)
    raw=(sample[0][1]-info.free)*86400/span if span>=1800 else None
    tier=load(root/'hermes-tier.json')
    forecast=0 if info.free<=FLOOR else round((info.free-FLOOR)/rate,2) if rate else None
    urgent=info.free<256*MB or (forecast is not None and forecast<7)
    save(path,dict(samples=sample,archived=old.get('archived',0)))
    return dict(free_mib=round(info.free/MB,1),reserve_mib=128,days_to_reserve=forecast,
                daily_growth_mib=round(rate/MB,2) if rate is not None else None,
                state='reserve' if info.free<FLOOR else 'accelerated' if urgent else 'normal',
                raw_daily_growth_mib=round(raw/MB,2) if raw is not None else None,
                sampling_minutes=int(span/60),headroom_mib=round((info.free-FLOOR)/MB,1),
                backup=tier,sqlite_reuse_mib=reusable(root),
                compaction=load(root/'hermes-compaction.json'),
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
            try:
                trim(root)
            except sqlite3.Error as exc:
                errors['trim']=type(exc).__name__
            if info['compaction'].get('error'):
                errors['compaction']=info['compaction']['error']
            tier=info['backup']
            if (tier.get('error') or tier.get('buffer_bytes',0)>600*MB or
                    time.time()-tier.get('checked',time.time())>900):
                errors['encrypted_backup']=tier.get('error','stale_or_full')
            if info['headroom_mib']<32 or (info['days_to_reserve'] is not None and info['days_to_reserve']<1):
                errors['capacity']='reserve_at_risk'
            prior=load(root/'hermes-storage.json').get('errors_since',{})
            info.update(errors=errors,errors_since={k:prior.get(k,time.time()) for k in errors})
            path=root/'hermes-capacity.json'
            data=load(path)
            data['archived']+=amount
            save(path,data)
            save(root/'hermes-storage.json',dict(info,at=time.time(),archived_batch=amount))
            time.sleep((2 if info['state']!='normal' else 6) if amount or info['sqlite_reuse_mib'].get('observations',0)>4 else (12 if errors else 120))
        except Exception as exc:
            logging.warning('Kalshi demo archive: %s',type(exc).__name__)
            time.sleep(45)
