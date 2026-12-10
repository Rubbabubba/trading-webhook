from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
from pathlib import Path
import sqlite3
from unittest.mock import patch

from opportunity_lab import kalshi_wallet_targeted_control as capture


def test_targeted_roster_uses_correct_series_horizon_parent_and_price_across_pages():
    now = 1800000000
    def market(parent, hours, ask):
        return dict(event_ticker='KXNBAGAME-'+parent, ticker='KXNBAGAME-'+parent+'-A',
                    market_type='binary', yes_ask_dollars=ask, no_ask_dollars='0.90',
                    expected_expiration_time=datetime.fromtimestamp(now+hours*3600+600,timezone.utc).isoformat())
    pages = [{'cursor':'next','markets':[market('OWN',2,'0.52'),market('LATE',6,'0.52')]},
             {'markets':[market('USED',2,'0.52'),market('WRONGPRICE',2,'0.41'),market('GOOD',2,'0.53')]}]
    def read(url,params):
        assert url == capture.DEMO+'/markets' and params['series_ticker']=='KXNBAGAME'
        assert params.get('cursor') == (None if len(pages)==2 else 'next')
        return (pages.pop(0),)
    wallet = dict(series='KXNBAGAME',parent='NBA:OWN',ask_cents='52',received_at=now,expected_settlement=now+8000)
    audit = {}
    rows=capture.shortlist(wallet,{'NBA:USED'},read,lambda:now,audit)
    assert [r[:3] for r in rows] == [(Decimal(1),'KXNBAGAME-GOOD-A','yes')]
    assert audit['same_parent'] == [['KXNBAGAME-OWN-A','']]
    assert audit['used_parent'] == [['KXNBAGAME-USED-A','']]
    assert audit['outside_settlement_hour'] == [['KXNBAGAME-LATE-A','']]
    assert ['KXNBAGAME-WRONGPRICE-A','yes'] in audit['outside_five_cent_bin']
    assert audit['pages'] == 2 and audit['roster_truncated'] is False


def test_low_space_creates_no_trial_and_sends_no_requests(tmp_path):
    with patch.object(capture.shutil,'disk_usage') as usage:
        usage.return_value.free=capture.trial.FREE_FLOOR+capture.trial.MAX_BYTES-1
        capture.run(tmp_path)
    assert list(tmp_path.iterdir())==[]


def test_registration_bytes_and_new_archive_are_distinct():
    p=Path(capture.__file__).resolve().parents[1]/'configs'/capture.REGISTER/'registration.json'
    assert sha256(p.read_bytes().replace(b'\r\n',b'\n')).hexdigest()==capture.HASH
    assert capture.DIRECTORY!=capture.trial.DIRECTORY


def test_terminal_archive_requires_full_reserve_and_is_never_reopened(tmp_path):
    original = tmp_path / capture.DIRECTORY
    original.mkdir()
    db = capture.trial.open_archive(original)
    db.execute("INSERT INTO cursors VALUES('capacity_stop',1)")
    db.execute("INSERT INTO cursors VALUES('submit_quotes',5)")
    db.close()
    source = original / 'quotes.sqlite3'
    frozen_digest = sha256(source.read_bytes()).digest()

    total_required = capture.trial.FREE_FLOOR + capture.trial.MAX_BYTES
    with patch.object(capture.shutil, 'disk_usage') as usage:
        usage.return_value.free = total_required - 1
        capture.run(tmp_path)
    assert not (tmp_path / capture.SUCCESSOR).exists()

    wallet = tmp_path / 'ranked-wallet-copy-v1'
    wallet.mkdir()
    journal = sqlite3.connect(wallet / 'journal.sqlite3')
    journal.execute('CREATE TABLE journal_scope (environment TEXT)')
    journal.execute("INSERT INTO journal_scope VALUES ('demo')")
    journal.execute('CREATE TABLE submission_quotes (detail TEXT)')
    journal.execute("INSERT INTO submission_quotes (rowid,detail) VALUES (7,'{}')")
    journal.commit()
    journal.close()
    with (patch.object(capture.shutil, 'disk_usage') as usage,
          patch.object(capture.trial, 'run_tick', return_value={'state': 'capacity_stop'}) as tick):
        usage.return_value.free = total_required
        capture.run(tmp_path)
    assert tick.call_args.kwargs['targeted_directory'] == capture.SUCCESSOR
    assert sha256(source.read_bytes()).digest() == frozen_digest
    with sqlite3.connect(tmp_path / capture.SUCCESSOR / 'quotes.sqlite3') as db:
        assert dict(db.execute('SELECT name,value FROM cursors'))['first_submission_cursor'] == 7
