"""Continue stopped experiments in separate, numbered demo windows."""
from contextlib import closing
from pathlib import Path
import json
import sqlite3
import time
import shutil

from .kalshi_research_storage import PREFIX, load, save, MB, FLOOR, archive
from .kalshi_wallet_matched_demo import read_only

FILES={'control':'quotes.sqlite3','matched':'quotes.sqlite3','occupancy':'research.sqlite3',
       'capture':'capture.sqlite3'}


def active(root,kind):
    path=Path(root)/(PREFIX+kind+'.json')
    index=load(path).get('index',1)
    return Path(root)/(PREFIX+kind+'-'+str(index))


def advance(root,kind,folder):
    if folder!=active(root,kind):
        raise ValueError('window_changed')
    save(folder/'sealed.json',dict(kind=kind,at=time.time()))
    save(Path(root)/(PREFIX+kind+'.json'),dict(index=int(folder.name.split('-')[-1])+1))


def prepare(root,kind):
    if shutil.disk_usage(root).free<FLOOR+16*MB:
        raise ValueError('demo_reserve')
    folder=active(root,kind)
    folder.mkdir(exist_ok=True)
    if (folder/'sealed.json').exists():
        advance(root,kind,folder)
        return prepare(root,kind)
    return folder


class Capture:
    def __init__(self,root):
        self.root=root
        self.current=None
        if shutil.disk_usage(root).free>=FLOOR+16*MB:
            self.refresh()

    def refresh(self):
        from .kalshi_continuing_capture import Recorder
        if not self.current:
            self.folder=prepare(self.root,'capture')
            self.current=Recorder(self.folder/FILES['capture'])

    def quote(self,*args,**kwargs):
        self.refresh()
        return self.current.quote(*args,**kwargs)

    def poll(self,*args,**kwargs):
        self.refresh()
        return self.current.poll(*args,**kwargs)

    def fault(self,code):
        if self.current:
            self.current.fault(code)

    def status(self,*args,**kwargs):
        if not self.current and shutil.disk_usage(self.root).free<FLOOR+16*MB:
            from .kalshi_continuing_capture import unavailable_status
            return unavailable_status("demo_reserve")
        self.refresh()
        state=self.current.status(*args,**kwargs)
        save(self.folder/'status.json',dict(state,at=time.time()))
        if state.get('last_error') in {'capture_record_capacity','capture_accounted_capacity','capture_compressed_capacity'}:
            self.close()
            advance(self.root,'capture',self.folder)
        return state

    def close(self):
        if self.current:
            self.current.close()
            self.current=None


def cold_receipt(path):
    return path.with_name(path.name+'.verified.json')


def retire_copy(path,summary,post=None):
    # Only finished research copies qualify. No open journal, positions or
    # mutable research source can use this cleanup path.
    import hashlib,os
    if not (path.name.startswith('hermes-settlement-') and path.suffix=='.db'
            and summary.get('pending')==0 and summary.get('resolved',0)>0):
        raise ValueError('unsealed_research')
    def check():
        if path.is_symlink() or any(Path(str(path)+s).exists() for s in ('-journal','-wal','-shm')):
            raise ValueError('active_research')
        st=path.stat()
        return st.st_ino,st.st_size,st.st_mtime_ns
    before=check()
    with closing(read_only(path)) as db:
        if db.execute('PRAGMA quick_check').fetchone()!=('ok',):
            raise ValueError('corrupt_research')
    upload=post or archive
    pages=[]
    digest=hashlib.sha256()
    with path.open('rb') as src:
        while chunk:=src.read(128*1024):
            digest.update(chunk)
            pages.append(upload(chunk))
    manifest=dict(file=path.name,pages=pages,sha256=digest.hexdigest(),size=before[1],summary=summary)
    key=upload(json.dumps(manifest,sort_keys=True).encode())
    if check()!=before:
        raise ValueError('changed_research')
    dest=cold_receipt(path)
    save(dest,dict(manifest,receipt=key))
    with dest.open('rb') as stored:
        os.fsync(stored.fileno())
    directory=os.open(str(path.parent),os.O_RDONLY)
    try:
        os.fsync(directory)
        if load(dest).get('receipt')!=key or check()!=before:
            raise ValueError('changed_research')
        path.unlink()
        os.fsync(directory)
    finally:
        os.close(directory)


def cleanup(root):
    from .kalshi_wallet_targeted_control import DIRECTORY,SUCCESSOR
    from .kalshi_wallet_matched_demo import DIRECTORY as MATCHED
    for name in (MATCHED,DIRECTORY,SUCCESSOR):
        path=root/('hermes-settlement-'+name+'.db')
        result=load(root/'hermes-settlements.json').get('trials',{}).get(name,{})
        if path.exists() and result.get('pending')==0 and result.get('resolved',0)>0:
            retire_copy(path,result)


def collect_old(root):
    """Recover delayed settlement receipts in copies, never thaw a finished study."""
    from . import kalshi_wallet_matched_demo as trial
    from .kalshi_wallet_targeted_control import DIRECTORY,SUCCESSOR
    result={}
    for source in (trial.DIRECTORY,DIRECTORY,SUCCESSOR):
        path=root/source/'quotes.sqlite3'
        if not path.exists():
            continue
        target=root/('hermes-settlement-'+source+'.db')
        if not target.exists() and cold_receipt(target).exists():
            evidence=load(cold_receipt(target))
            result[source]=dict(evidence['summary'],receipt=evidence['receipt'])
            continue
        if not target.exists():
            if shutil.disk_usage(root).free<FLOOR+path.stat().st_size+8*MB:
                raise ValueError('settlement_reserve')
            temp=target.with_suffix('.part')
            with closing(read_only(path)) as src,closing(sqlite3.connect(temp)) as dst:
                src.backup(dst)
            temp.replace(target)
        with closing(sqlite3.connect(target,isolation_level=None)) as db:
            trial.join_broker_settlements(root,db)
            trial.observe_settlement(db,read=trial.public_get,clock=time.time)
            result[source]=dict(pending=db.execute('SELECT count(*) FROM outcomes WHERE detail IS NULL').fetchone()[0],
                 resolved=db.execute('SELECT count(detail) FROM outcomes').fetchone()[0],
                 matched=db.execute("SELECT count(*) FROM pairs WHERE json_extract(detail,'$.state')='matched'").fetchone()[0])
    return result


def seal_one(root):
    # Only numbered windows owned by this service are retired. A partial
    # transfer leaves the entire original database available for retry.
    for seal in sorted(root.glob(PREFIX+'*/sealed.json')):
        folder=seal.parent
        kind=load(seal)['kind']
        dbfile=folder/FILES[kind]
        if not dbfile.exists() or folder==active(root,kind):
            continue
        if kind in ('control','matched'):
            from .kalshi_wallet_matched_demo import observe_settlement,join_broker_settlements,public_get
            with closing(sqlite3.connect(dbfile,isolation_level=None)) as db:
                join_broker_settlements(root,db)
                observe_settlement(db,read=public_get,clock=time.time)
                if db.execute('SELECT 1 FROM outcomes WHERE detail IS NULL').fetchone():
                    continue
                parents=[p for p, in db.execute("SELECT json_extract(detail,'$.control.parent') FROM pairs") if p]
                save(folder/'parents.json',parents)
        with closing(sqlite3.connect(dbfile)) as db:
            if db.execute('pragma wal_checkpoint(TRUNCATE)').fetchone()[0]!=0:
                continue
            if db.execute('pragma quick_check').fetchone()[0]!='ok':
                raise ValueError('window_corrupt')
        import hashlib
        checksum=hashlib.sha256()
        pages=[]
        with dbfile.open('rb') as src:
            while chunk:=src.read(128*1024):
                checksum.update(chunk)
                pages.append(archive(chunk))
        manifest=dict(file=str(dbfile.relative_to(root)),pages=pages,sha256=checksum.hexdigest())
        key=archive(json.dumps(manifest).encode())
        save(folder/'archive.json',dict(manifest,receipt=key))
        dbfile.unlink()
        return key

def parents(root,kind):
    seen=set()
    for folder in root.glob(PREFIX+kind+'-*'):
        if not (folder/'sealed.json').exists():
            continue
        if (folder/'parents.json').exists():
            seen.update(load(folder/'parents.json'))
        elif (folder/'quotes.sqlite3').exists():
            with closing(read_only(folder/'quotes.sqlite3')) as db:
                seen.update(v for v, in db.execute("SELECT json_extract(detail,'$.control.parent') FROM pairs") if v)
    return seen


def sweep(root):
    import logging
    while True:
        try:
            results=collect_old(root)
            save(root/'hermes-settlements.json',dict(at=time.time(),trials=results))
            seal_one(root)
            if not (root/'hermes-cleanup.json').exists():
                cleanup(root)
                if results and all(
                        'receipt' in value for value in results.values()):
                    save(root/'hermes-cleanup.json',dict(at=time.time()))
        except Exception as exc:
            logging.warning('Kalshi settlement sweep: %s',type(exc).__name__)
        time.sleep(75)
