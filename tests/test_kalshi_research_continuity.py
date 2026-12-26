import base64,hashlib,json,sqlite3,time,zlib
from contextlib import closing
import pytest
from opportunity_lab import kalshi_research_storage as storage
from opportunity_lab import kalshi_research_windows as windows
from opportunity_lab import kalshi_research_score as score


def test_verified_rotation_keeps_pending_and_receipts(tmp_path):
    path=tmp_path/storage.TABLES['observations'][0]
    path.parent.mkdir()
    raw=json.dumps(dict(content='a'*512))
    with closing(sqlite3.connect(path,isolation_level=None)) as db:
        db.execute('CREATE TABLE observations(id TEXT PRIMARY KEY,wallet TEXT,at REAL,state TEXT,detail TEXT)')
        db.execute('CREATE TABLE trades(id TEXT PRIMARY KEY)')
        db.executemany('INSERT INTO observations VALUES(?,?,?,?,?)',
            [(s,'wallet',0,s,raw) for s in ('observed','late','modeled_entry')])
        with pytest.raises(ValueError):
            storage.rotate(tmp_path,'observations',800000,lambda _:dict(verified='bad'))
        assert db.execute('SELECT count(*) FROM observations WHERE detail=?',(raw,)).fetchone()[0]==3
        saved={}
        def ack(request):
            data=zlib.decompress(base64.b64decode(request['body']))
            key=hashlib.sha256(data).hexdigest()
            saved[key]=json.loads(data)
            return dict(verified=key,bytes=len(data))
        assert storage.rotate(tmp_path,'observations',800000,ack)>len(raw)
        assert storage.rotate(tmp_path,'observations',800000,ack)==0
        ref,n=db.execute('SELECT ref,n FROM hermes_batches').fetchone()
        assert n==1 and db.execute('select n from hermes_totals').fetchone()==(1,)
        assert saved[ref]['rows'][0][1:]==['late','wallet',0,'late',raw]
        assert db.execute('SELECT count(*) FROM observations WHERE detail=?',(raw,)).fetchone()[0]==2


def test_numbered_window_after_durable_stop(tmp_path):
    folder=windows.prepare(tmp_path,'occupancy')
    windows.advance(tmp_path,'occupancy',folder)
    assert windows.prepare(tmp_path,'occupancy')!=folder
    assert (folder/'sealed.json').exists()


def test_ten_rules_no_future_evidence():
    r=dict(at=30*86400,age=35,game='unique',ticker='KXNBAGAME-26DEC26-TEAM',side='yes',
           net=.2,hold=-.1,wallet='a',end=31*86400,basis=.5,copy_delta=.01)
    old=[dict(r,at=i*86400,end=i*86400+200,game=str(i)) for i in range(20)]
    checks=score.eligible(r,old)
    assert checks['G'] and checks['H'] and checks['I'] and not checks['B'] and checks['C']
    assert not score.eligible(r,[dict(v,end=31*86400) for v in old])['G']
    assert not score.eligible(dict(r,ticker='KXNBASPREAD-AB-C'),old)['F']
    tests,cards=score.evaluate(old+[r],r['at'])
    assert len(tests)==10 and tests['J']['forward_net_usd']==-.1
    assert tests['A']['forward_net_usd']==.2 and cards['a']['games']==21
    assert score.capacity_tests([dict(r,ticker=str(i),end=None,net=None,hold=None)
                                for i in range(9)],[],0)['A']['entries']==5


def test_locked_database_independent(tmp_path,monkeypatch):
    def rotate(root,name,now,days):
        if name=='observations':
            raise sqlite3.OperationalError('database is locked')
        return 4
    monkeypatch.setattr(storage,'rotate',rotate)
    assert storage.rotate_sources(tmp_path,0)==(8,{'observations':'OperationalError'})


def test_recover_old_study(tmp_path,monkeypatch):
    from opportunity_lab import kalshi_wallet_matched_demo as trial
    folder=tmp_path/trial.DIRECTORY
    folder.mkdir()
    with closing(sqlite3.connect(folder/'quotes.sqlite3')) as db:
        db.executescript('CREATE TABLE outcomes(ticker TEXT,checked REAL,detail TEXT);CREATE TABLE pairs(detail TEXT);')
    monkeypatch.setattr(trial,'join_broker_settlements',lambda *args:None)
    assert windows.collect_old(tmp_path)[trial.DIRECTORY]==dict(pending=0,resolved=0,matched=0)


def test_archived_failures_cannot_reenter_discovery(tmp_path):
    from opportunity_lab.kalshi_wallet_profitability import Research
    from opportunity_lab.kalshi_wallet_pool import discover,admit,summary
    with closing(Research(tmp_path).db) as db:
        now=time.time()
        wallets=['0x'+format(i,'040x') for i in range(105)]
        db.executemany("INSERT INTO wallet_pool(wallet,first_seen,last_seen,rank,sources) VALUES(?,?,?,1,'[]')",
                       [(w,now,now) for w in wallets])
        db.execute("INSERT INTO wallet_pool_discovery VALUES(1,?,?)",(now,'{}'))
        def read(url,params):
            return [dict(data=[dict(user_id=wallets[0],rank=1)])]
        discover(db,read,now)
        admit(db,now,{w:dict(coverage_gaps=1) for w in wallets[1:]})
        report=summary(db,now)
        assert report['total_wallets']==1 and report['archived_wallets']==104


def test_growth_ignores_restore_but_handles_recent_pressure():
    m=storage.MB
    samples=[[i*300,(480-i)*m] for i in range(13)]
    samples[0][1]+=100*m
    assert storage.growth(samples)==288*m
    assert storage.growth(samples[:4]) is None
    assert storage.growth(samples+[[i*300,(468-3*(i-12))*m] for i in range(13,20)])==864*m


def test_no_cleanup_without_complete_archive(tmp_path):
    import os
    path=tmp_path/'hermes-settlement-closed.db'
    with closing(sqlite3.connect(path)) as db:
        db.execute('create table test(id)')
    before=path.read_bytes()
    def broken(data):
        raise ValueError('upload')
    with pytest.raises(ValueError,match='unsealed'):
        windows.retire_copy(path,dict(pending=1,resolved=4),broken)
    with pytest.raises(ValueError,match='upload'):
        windows.retire_copy(path,dict(pending=0,resolved=4),broken)
    assert path.read_bytes()==before
    if os.name=='posix':
        stored={}
        def upload(data):
            key=hashlib.sha256(data).hexdigest()
            stored[key]=data
            return key
        windows.retire_copy(path,dict(pending=0,resolved=4),upload)
        receipt=storage.load(windows.cold_receipt(path))
        assert not path.exists()
        assert b''.join(stored[k] for k in json.loads(stored[receipt['receipt']])['pages'])==before


def test_physical_reclaim_and_future_incremental(tmp_path):
    from opportunity_lab.kalshi_wallet_profitability import Research
    path=tmp_path/storage.TABLES['observations'][0]
    with closing(Research(tmp_path).db) as db:
        db.execute('INSERT INTO decisions VALUES(1,zeroblob(6000000))')
        db.execute('DELETE FROM decisions')
        db.execute('INSERT INTO decisions VALUES(2,?)',('important',))
    size=path.stat().st_size
    storage.compact_research(tmp_path)
    assert path.stat().st_size<size
    with closing(sqlite3.connect(path,isolation_level=None)) as db:
        assert db.execute('SELECT detail FROM decisions').fetchone()==('important',)
        db.execute('INSERT INTO decisions VALUES(3,zeroblob(6000000))')
        db.execute('DELETE FROM decisions WHERE at=3')
    size=path.stat().st_size
    storage.trim(tmp_path)
    assert path.stat().st_size<size


def verified(request):
    raw=zlib.decompress(base64.b64decode(request['body']))
    return dict(verified=hashlib.sha256(raw).hexdigest(),bytes=len(raw))


def test_demo_retention_guards_and_replay(tmp_path):
    d=tmp_path/'ranked-wallet-copy-v1'
    d.mkdir()
    with closing(sqlite3.connect(d/'journal.sqlite3',isolation_level=None)) as j, closing(sqlite3.connect(d/'signals.sqlite3',isolation_level=None)) as db:
        j.executescript("CREATE TABLE journal_scope(environment);INSERT INTO journal_scope VALUES('live')")
        db.executescript('''CREATE TABLE signals(id TEXT PRIMARY KEY,at,side,trade,state,mapping);
            CREATE TABLE buy_attempts(signal_id TEXT PRIMARY KEY);
            CREATE TABLE submission_failures(signal_id TEXT PRIMARY KEY);
            INSERT INTO buy_attempts VALUES('attempt');
            INSERT INTO submission_failures VALUES('failure');''')
        for k in ('filled','submission_unresolved','observed','submitting','ioc_no_fill','stale'):
            db.execute("INSERT INTO signals VALUES(?,1,'BUY','{}',?,NULL)",(k,k))
        for k in ('attempt','failure','mapped','fresh'):
            db.execute("INSERT INTO signals VALUES(?,?,'BUY','{}','stale',?)",(k,799999 if k=='fresh' else 1,'{}' if k=='mapped' else None))
        old=sorted(storage.signal_counts(db))
        with pytest.raises(ValueError,match='demo_required'):
            storage.rotate(tmp_path,'signals',800000,verified)
        j.execute("update journal_scope set environment='demo'")
        def race(request):
            db.execute("update signals set state='observed' where id='stale'")
            return verified(request)
        with pytest.raises(ValueError,match='archive_source_changed'):
            storage.rotate(tmp_path,'signals',800000,race)
        assert not db.execute('select * from hermes_batches').fetchall()
        db.execute("update signals set state='stale' where id='stale'")
        assert storage.rotate(tmp_path,'signals',800000,verified)
        assert storage.rotate(tmp_path,'signals',800000,verified)==0
        assert old==sorted(storage.signal_counts(db))
        assert db.execute('select count(*) from signals').fetchone()==(9,)
        assert storage.archived_through(db,'signals')==1


def test_sports_archive_excludes_active_games(tmp_path):
    from opportunity_lab.sports_persistent_passive_worker import open_db
    f=tmp_path/storage.SPORTS
    f.parent.mkdir()
    with closing(open_db(f)) as db:
        with db:
            for i in (0,1):
                db.execute('INSERT INTO games(slug,active) VALUES(?,?)',(str(i),i))
                db.execute('INSERT INTO observations VALUES(?,?,?,?,?)',(i,str(i),'2020-01-01','test','x'*500))
                db.execute('INSERT INTO decisions VALUES(?,?)',(i,'decision'))
        assert storage.sports_history(tmp_path,time.time(),post=verified)
        assert not storage.sports_history(tmp_path,time.time(),post=verified)
        assert db.execute('select detail from observations where id=1').fetchone()==('x'*500,)
        assert db.execute('select count(*) from observations').fetchone()==(2,)
        assert storage.inventory(tmp_path)['sports']['rows']==1


def test_fixed_disk_past_day_80(tmp_path):
    from opportunity_lab.kalshi_wallet_profitability import Research
    with closing(Research(tmp_path).db) as db:
        for day in range(1,121):
            now=day*86400
            db.execute('INSERT INTO observations VALUES(?,?,?,?,?)',(str(day),'w',now,'late','x'*600))
            storage.rotate(tmp_path,'observations',now,verified)
        assert db.execute('select count(*) from observations').fetchone()==(8,)
        assert storage.inventory(tmp_path)['observations']['rows']==112
        assert db.execute('select sum(n) from hermes_totals').fetchone()==(112,)
        assert storage.rotate(tmp_path,'observations',now,verified,days=2)
        assert db.execute('select count(*) from observations').fetchone()==(3,)
