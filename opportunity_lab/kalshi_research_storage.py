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


# Batch identifiers are durable even if a process dies between upload and
# commit. Every table uses an explicit list of fields and a separate gate.
RESEARCH='wallet-profitability-v2/research.sqlite3'
TABLES={
 'observations':(RESEARCH,('id','wallet','at','state','detail'),
   "state NOT IN ('observed','modeled_entry','modeled_exit','modeled_coverage_entry') "
   "AND NOT EXISTS (SELECT 1 FROM trades WHERE trades.id=observations.id)"),
 'signals':('ranked-wallet-copy-v1/signals.sqlite3',('id','at','side','trade','state','mapping'),
   "mapping IS NULL AND state IN ('demo_entry_limit','stale','unsupported_sports_event',"
   "'wallet_outside_current_cohort','daily_filled_entry_limit','no_owned_contract_for_wallet_sell',"
   "'sports_game_date_mismatch','wallet_market_already_held','outside_five_cent_band',"
   "'public_response_too_large','sports_market_missing_or_ambiguous','wallet_book_unavailable',"
   "'wallet_signal_expired','daily_attempt_limit','insufficient_wallet_copy_depth') "
   "AND NOT EXISTS (SELECT 1 FROM buy_attempts WHERE signal_id=signals.id) "
   "AND NOT EXISTS (SELECT 1 FROM submission_failures WHERE signal_id=signals.id)"),
 'decisions':(RESEARCH,('at','detail'),'1=1')
}


def schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS hermes_totals(
        source TEXT,owner TEXT,state TEXT,n INTEGER,first_at REAL,last_at REAL,
        PRIMARY KEY(source,owner,state)) WITHOUT ROWID""")
    db.execute("""CREATE TABLE IF NOT EXISTS hermes_batches(
        ref TEXT PRIMARY KEY,source TEXT,first_at REAL,last_at REAL,n INTEGER,raw_bytes INTEGER,
        archived_at REAL) WITHOUT ROWID""")


def has_totals(db):
    return bool(db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='hermes_totals'").fetchone())


def sell_count(db):
    sql="SELECT count(*) FROM signals WHERE side='SELL'"
    if has_totals(db):
        sql="SELECT ("+sql+")+(SELECT coalesce(sum(n),0) FROM hermes_totals WHERE source='signals' AND owner='SELL')"
    return db.execute(sql).fetchone()[0]


def signal_counts(db):
    sql='SELECT side,state,count(*) n FROM signals GROUP BY side,state'
    if has_totals(db):
        sql="""SELECT side,state,sum(n) FROM ("""+sql+"""
             UNION ALL SELECT owner,state,n FROM hermes_totals WHERE source='signals')
             GROUP BY side,state"""
    return db.execute(sql).fetchall()


def archived_through(db,source):
    if not has_totals(db):
        return -1
    return db.execute('SELECT coalesce(max(last_at),-1) FROM hermes_totals WHERE source=?',(source,)).fetchone()[0]


def rotate(root,name,now,post=send,days=7):
    path,cols,condition=TABLES[name]
    target=root/path
    if not target.is_file():
        return 0
    if target.is_symlink() or root.resolve() not in target.resolve().parents:
        raise ValueError('unexpected_storage_path')
    if name=='signals':
        from .kalshi_wallet_matched_demo import read_only
        with closing(read_only(target.parent/'journal.sqlite3')) as journal:
            if journal.execute('SELECT environment FROM journal_scope').fetchall()!=[('demo',)]:
                raise ValueError('demo_required')
    cutoff=now-max(2,days)*86400
    with closing(sqlite3.connect(target,timeout=3)) as db:
        schema(db)
        fields=','.join(cols)
        # No offset cursor. Failed or delayed rows stay eligible for the next sweep.
        query=f'SELECT rowid,{fields} FROM {name} WHERE at<? AND ({condition}) ORDER BY rowid LIMIT 1200'
        batch=[]
        amount=0
        with closing(db.execute(query,(cutoff,))) as cursor:
            for row in cursor:
                size=sum(len(x) for x in row if isinstance(x,str))
                if batch and amount+size>480000:
                    break
                amount+=size
                batch.append(row)
        if not batch:
            return 0
        body=json.dumps(dict(schema='demo_retention_v1',table=name,columns=['rowid',*cols],
                             rows=batch),separators=(',',':'),allow_nan=False).encode()
        ref=archive(body,post)
        # Compare every original field and recheck all exclusions under a
        # writer transaction. The archive may contain v1 detail references.
        match=' AND '.join(c+' IS ?' for c in cols)
        delete=f'DELETE FROM {name} WHERE rowid=? AND {match} AND ({condition})'
        totals={}
        times=[]
        with db:
            db.execute('BEGIN IMMEDIATE')
            for row in batch:
                if db.execute(delete,row).rowcount!=1:
                    raise ValueError('archive_source_changed')
                values=dict(zip(cols,row[1:]))
                at=values['at']
                times.append(at)
                key=(values.get('wallet',values.get('side','')),values.get('state',''))
                totals.setdefault(key,[]).append(at)
            db.executemany("""INSERT INTO hermes_totals VALUES(?,?,?,?,?,?)
                ON CONFLICT(source,owner,state) DO UPDATE SET n=n+excluded.n,
                first_at=min(first_at,excluded.first_at),last_at=max(last_at,excluded.last_at)""",
                [(name,owner,state,len(a),min(a),max(a)) for (owner,state),a in totals.items()])
            db.execute('INSERT INTO hermes_batches VALUES(?,?,?,?,?,?,?)',
                       (ref,name,min(times),max(times),len(batch),len(body),now))
        return len(body)


SPORTS='sports-challenger/sports_shadow.sqlite3'


def sports_history(root,now,days=7,post=send):
    """Keep the unique signature and game state even if the feed reopens a game."""
    target=root/SPORTS
    if not target.is_file():
        return 0
    if target.is_symlink() or root.resolve() not in target.resolve().parents:
        raise ValueError('unexpected_storage_path')
    with closing(sqlite3.connect(target,timeout=3)) as db:
        schema(db)
        db.execute('CREATE INDEX IF NOT EXISTS hermes_sports_decision ON decisions(observation_id)')
        query="""SELECT o.id,o.slug,o.at,o.signature,o.detail,d.rowid,d.detail
            FROM observations o JOIN games g ON g.slug=o.slug
            JOIN decisions d ON d.observation_id=o.id
            WHERE g.active=0 AND length(o.detail)>128
              AND julianday(o.at)<julianday(?,'unixepoch') ORDER BY o.id LIMIT 300"""
        rows=[]
        size=0
        with closing(db.execute(query,(now-max(2,days)*86400,))) as cursor:
            for row in cursor:
                n=len(row[4])+len(row[6])
                if rows and size+n>480000:
                    break
                size+=n
                rows.append(row)
        if not rows:
            return 0
        body=json.dumps(dict(schema='demo_sports_history_v1',columns=[
            'id','slug','at','signature','observation','decision_rowid','decision'],rows=rows),
            separators=(',',':')).encode()
        ref=archive(body,post)
        with db:
            db.execute('BEGIN IMMEDIATE')
            for i,(ident,slug,at,signature,detail,rid,decision) in enumerate(rows):
                pointer=json.dumps(dict(archive=ref,index=i),separators=(',',':'))
                a=db.execute("""UPDATE observations SET detail=? WHERE id=? AND slug=? AND at=?
                    AND signature=? AND detail=? AND EXISTS(SELECT 1 FROM games WHERE slug=? AND active=0)""",
                    (pointer,ident,slug,at,signature,detail,slug))
                b=db.execute('UPDATE decisions SET detail=? WHERE rowid=? AND observation_id=? AND detail=?',
                             (pointer,rid,ident,decision))
                if a.rowcount!=1 or b.rowcount!=1:
                    raise ValueError('archive_source_changed')
            db.execute('INSERT INTO hermes_batches VALUES(?,?,?,?,?,?,?)',
                       (ref,'sports',rows[0][2],rows[-1][2],len(rows),len(body),now))
        return len(body)


def inventory(root):
    stats={}
    for path in (RESEARCH,TABLES['signals'][0],SPORTS):
        f=root/path
        if not f.is_file():
            continue
        with closing(sqlite3.connect(f.resolve().as_uri()+'?mode=ro',uri=True,timeout=3)) as db:
            if has_totals(db):
                for name,n,amount,last in db.execute(
                        'SELECT source,sum(n),sum(raw_bytes),max(archived_at) FROM hermes_batches GROUP BY source'):
                    stats[name]=dict(rows=n,bytes=amount,last=last)
    return stats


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
    save(root/'hermes-compaction.json',dict(at=time.time(),before=before,after=path.stat().st_size,
         verified_counts=baseline,incremental=True))


def trim(root):
    path=root/TABLES['observations'][0]
    if not path.is_file() or shutil.disk_usage(root).free<24*MB:
        return
    with closing(sqlite3.connect(path,timeout=2,isolation_level=None)) as db:
        if db.execute('PRAGMA auto_vacuum').fetchone()[0]==2 and db.execute(
                'PRAGMA freelist_count').fetchone()[0]>1024:
            db.execute('PRAGMA incremental_vacuum(512)').fetchall()


def reusable(root):
    result={}
    for name,file in (('observations',RESEARCH),('signals',TABLES['signals'][0]),('sports',SPORTS)):
        path=root/file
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
    urgent=info.free<1024*MB or (forecast is not None and forecast<30)
    save(path,dict(samples=sample,archived=old.get('archived',0)))
    return dict(free_mib=round(info.free/MB,1),reserve_mib=128,days_to_reserve=forecast,
                daily_growth_mib=round(rate/MB,2) if rate is not None else None,
                state='reserve' if info.free<FLOOR else 'accelerated' if urgent else 'normal',
                raw_daily_growth_mib=round(raw/MB,2) if raw is not None else None,
                sampling_minutes=int(span/60),headroom_mib=round((info.free-FLOOR)/MB,1),
                backup=tier,sqlite_reuse_mib=reusable(root),
                compaction=load(root/'hermes-compaction.json'),
                raw_bytes_archived=old.get('archived',0))


def rotate_sources(root,now,days=7):
    amount=0
    errors={}
    for name in TABLES:
        if shutil.disk_usage(root).free<16*MB:
            errors[name]='disk_floor'
            break
        try:
            amount+=rotate(root,name,now,days=days)
        except Exception as exc:
            errors[name]=type(exc).__name__
    return amount,errors


def maintain(root):
    import logging
    while True:
        try:
            info=space(root,time.time())
            days=7 if info['state']=='normal' else 2
            amount,errors=rotate_sources(root,time.time(),days)
            if shutil.disk_usage(root).free>=16*MB:
                try:
                    amount+=sports_history(root,time.time(),days)
                except Exception as exc:
                    errors['sports']=type(exc).__name__
            info.update(retention_days=days,retired=inventory(root))
            if info['headroom_mib']<384 or (info['days_to_reserve'] is not None and info['days_to_reserve']<7):
                errors['capacity']='reserve_at_risk'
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
            prior=load(root/'hermes-storage.json').get('errors_since',{})
            info.update(errors=errors,errors_since={k:prior.get(k,time.time()) for k in errors})
            path=root/'hermes-capacity.json'
            data=load(path)
            data['archived']+=amount
            save(path,data)
            save(root/'hermes-storage.json',dict(info,at=time.time(),archived_batch=amount))
            time.sleep((1 if info['state']!='normal' else 3) if amount or info['sqlite_reuse_mib'].get('observations',0)>4 else (12 if errors else 120))
        except Exception as exc:
            logging.warning('Kalshi demo archive: %s',type(exc).__name__)
            time.sleep(45)
