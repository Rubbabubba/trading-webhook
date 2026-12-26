"""Continuously mirror ranked Polymarket wallet trades on Kalshi Demo."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from fractions import Fraction
import base64
import json
import os
from pathlib import Path
import re
import sqlite3
import time

from .kalshi_binary_accounting import reconcile_positions
from .kalshi_binary_broker import BinaryDemoBroker
from .kalshi_binary_journal import BinaryJournal
from .kalshi_demo_broker import BrokerError, DemoClient
from .kalshi_process_lock import acquire
from .kalshi_wallet_monitor import DEMO, WALLET, price_book, public_get, read_fee, read_quote, read_trades, trade_key
from .kalshi_wallet_sports import discover


DIRECTORY = "ranked-wallet-copy-v1"
LEADERBOARD = "https://data-api.polymarket.com/v2/leaderboard"
SIGNAL_SECONDS = 90
MAX_OPEN = 5
MAX_DAILY_BUYS = 10
MAX_DEMO_SUBMISSIONS = 50


def client_order_id(key):
    if not isinstance(key, str) or not re.fullmatch(r'[0-9a-f]{64}', key):
        raise ValueError('invalid_wallet_signal_key')
    return 'wallet-copy-' + base64.urlsafe_b64encode(bytes.fromhex(key)).decode('ascii').rstrip('=')


def signal_key(client_id):
    if not isinstance(client_id, str) or not client_id.startswith('wallet-copy-'):
        raise ValueError('invalid_wallet_client_order_id')
    suffix = client_id[len('wallet-copy-'):]
    if re.fullmatch(r'[0-9a-f]{64}', suffix):
        return suffix
    if re.fullmatch(r'[A-Za-z0-9_-]{43}', suffix):
        key = base64.urlsafe_b64decode(suffix + '=').hex()
        if client_order_id(key) == client_id:
            return key
    raise ValueError('invalid_wallet_client_order_id')


def open_journal(root):
    return BinaryJournal(root / DIRECTORY / "journal.sqlite3", order_limit_cents=105,
                         capital_limit_cents=500, daily_loss_cents=500)


class SharedDemoInventory:
    """Keep the maker's submission hold while accounting for owned wallet fills."""

    def __init__(self, baseline, root):
        self.baseline = baseline
        self.root = root
        self.receipt_sha256 = baseline.receipt_sha256

    @property
    def positions(self):
        if not (self.root / DIRECTORY / "journal.sqlite3").is_file():
            return self.baseline.positions
        journal = open_journal(self.root)
        try:
            wallet_positions = journal.accounting()["positions"]
        finally:
            journal.close()
        if self.baseline.positions.keys() & wallet_positions.keys():
            raise ValueError("demo_inventory_overlap")
        normalized = {}
        for ticker, quantity in wallet_positions.items():
            if type(quantity) is int:
                normalized[ticker] = quantity
            elif type(quantity) is Fraction and quantity.denominator == 1:
                normalized[ticker] = quantity.numerator
            else:
                raise ValueError("invalid_wallet_inventory_quantity")
        return self.baseline.positions | normalized

    def reconcile(self, accounting, rows):
        if accounting["positions"]:
            raise ValueError("maker_inventory_not_flat_during_test_inventory_hold")
        reconcile_positions({"positions": self.positions}, rows)


def day(timestamp):
    return datetime.fromtimestamp(timestamp, timezone.utc).date().isoformat()


def ranked_wallets(read):
    wallets = []
    for category in ("OVERALL", "SPORTS"):
        page = read(LEADERBOARD, {"category": category, "time_period": "WEEK",
                                  "order_by": "PNL", "limit": 4})[0]
        rows = page["data"]
        cohort = [row["user_id"].lower() for row in rows]
        if len(cohort) != 4 or len(set(cohort)) != 4 or any(not WALLET.fullmatch(w) for w in cohort):
            raise ValueError("invalid_wallet_leaderboard")
        previous_rank = None
        for index, row in enumerate(rows, 1):
            rank = int(row["rank"])
            if rank != index:
                previous_pnl = Decimal(str(rows[index - 2].get("pnl", "NaN"))) if index > 1 else Decimal("NaN")
                pnl = Decimal(str(row.get("pnl", "NaN")))
                if rank != previous_rank or not (pnl.is_finite() and previous_pnl.is_finite()
                                                  and pnl == previous_pnl):
                    raise ValueError("invalid_wallet_leaderboard")
            previous_rank = rank
        wallets.extend(cohort)
    return list(dict.fromkeys(wallets))


def executable(trade, mapping, quote):
    bid, ask, bid_depth, ask_depth = price_book(quote, mapping["side"])
    buying = trade["side"] == "BUY"
    price, depth = (ask, ask_depth) if buying else (bid, bid_depth)
    source = Decimal(str(trade["price"]))
    if not source.is_finite() or not 0 < source < 1:
        raise ValueError("invalid_source_price")
    exact_cents = Decimal(price.numerator) * 100 / price.denominator
    cents = int(exact_cents.to_integral_value(rounding=ROUND_CEILING if buying else ROUND_FLOOR))
    if (not 1 <= cents <= 99 or abs(price - Fraction(source)) > Fraction(5, 100)
            or abs(Decimal(cents) / 100 - source) > Decimal(".05")):
        raise ValueError("outside_five_cent_band")
    if depth < 1:
        raise ValueError("insufficient_wallet_copy_depth")
    return cents


def source_identity(trade):
    return tuple(trade[key] for key in ("proxy_wallet", "condition_id", "token_id"))


def error_code(exc):
    if isinstance(exc, ValueError) and re.fullmatch(r"[a-z0-9_]{1,80}", str(exc)):
        return str(exc)
    status = getattr(exc, "status", None) or getattr(exc, "code", None)
    return f"http_{status}" if type(status) is int else type(exc).__name__


class WalletCopy:
    market_base = DEMO
    max_submissions = MAX_DEMO_SUBMISSIONS

    def filled_buys(self,since):
        return self.db.execute("SELECT count(*) FROM signals s LEFT JOIN buy_attempts a ON a.signal_id=s.id WHERE s.side='BUY' AND s.state='filled' AND coalesce(a.attempted_at,s.at)>=?",(since,)).fetchone()[0]

    def entry_admission(self,since):
        if self.filled_buys(since)>=MAX_DAILY_BUYS:return 'daily_filled_entry_limit'
        if self.buy_attempts(since)>=self.max_submissions:return 'daily_attempt_limit'
        if self.market_base==DEMO:
            last=self.db.execute("SELECT max(a.attempted_at) FROM buy_attempts a JOIN signals s ON s.id=a.signal_id WHERE s.state IN ('ioc_no_fill','quarantined_zero_fill')").fetchone()[0]
            if last is not None and self.clock()-last<60:return 'submission_cooldown'
        return None

    def excluded_tickers(self):
        receipt = json.loads((self.root / "separate-demo-test-inventory-v1.json").read_bytes())
        return {entry['ticker'] for entry in receipt['positions']}

    def quote(self, mapping):
        return read_quote(mapping, self.market_base, self.read)

    def buy_attempts(self, since):
        # Admission is keyed to this worker's attempt, not the copied wallet's
        # earlier trade. Legacy rows retain their original day if no journal
        # submission receipt exists; no uncertain attempt is forgiven.
        return self.db.execute("SELECT count(*) FROM signals s LEFT JOIN buy_attempts a "
            "ON a.signal_id=s.id WHERE s.side='BUY' AND coalesce(a.attempted_at,s.at)>=? "
            "AND s.state IN ('filled','ioc_no_fill','submitting','submission_unresolved',"
            "'quarantined_zero_fill')", (since,)).fetchone()[0]

    def lifecycle(self):
        """No broker request, control mutation, or reinterpretation of historic fills."""
        from .kalshi_execution_risk import display
        state=self.journal.accounting();records=self.journal.records()
        since=datetime.fromisoformat(day(self.clock())).replace(tzinfo=timezone.utc).timestamp()
        attempts=self.buy_attempts(since);admission=self.entry_admission(since)
        unresolved=sum(r['state']!='terminal' for r in records)
        sells=[r for r in records if r['intent']['action']=='sell']
        from .kalshi_research_storage import sell_count
        filled_sells=sum(bool(r['filled']) for r in sells)
        positions=len(state['positions'])
        return {'state':'pending_reconciliation' if unresolved else 'reconciled',
                'budget_session_utc':day(self.clock()),'pnl_session_central':state['day'],
                'buy_attempts_today':attempts,'remaining_buy_attempts':max(0,self.max_submissions-attempts),
                'max_daily_buys':self.max_submissions,'max_open_positions':MAX_OPEN,
                'filled_buys_today':self.filled_buys(since),'max_daily_filled_buys':MAX_DAILY_BUYS,
                'admission':'pending_reconciliation' if unresolved else 'open_position_limit' if positions>=MAX_OPEN else
                            admission or 'admitted',
                'entries_filled':sum(r['intent']['action']=='buy' and bool(r['filled']) for r in records),
                'exits_filled':filled_sells,
                'sell_attempts':len(sells),
                'sell_signals_observed':sell_count(self.db),
                'sell_admission':'pending_reconciliation' if unresolved else 'eligible_owned_sells_only',
                'sell_verification':('awaiting_broker_resolution' if any(r['state']!='terminal' for r in sells) else
                    'broker_fill_verified' if filled_sells else 'eligible_sell_attempt_unfilled' if sells else
                    'awaiting_matching_owned_wallet_sell'),
                'settlements':self.journal.db.execute('SELECT count(*) FROM settlements').fetchone()[0],
                'unresolved_orders':unresolved,
                **{out:display(state[key]) for out,key in (
                    ('realized_net_usd','realized'),('daily_realized_net_usd','daily_realized'),
                    ('fees_usd','fees'),('open_basis_usd','open_basis'),('pending_reserves_usd','pending_reserves'))}}

    def __init__(self, root, db, broker, *, read=public_get, clock=time.time):
        self.root, self.db, self.broker, self.read, self.clock = root, db, broker, read, clock
        self.journal = broker.journal
        self.next_settlement = 0
        self.startup_recovered = False
        db.executescript("""
            CREATE TABLE IF NOT EXISTS cohort(day TEXT PRIMARY KEY, wallets TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS start(id INTEGER PRIMARY KEY, at INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS signals(id TEXT PRIMARY KEY, at INTEGER NOT NULL,
              side TEXT NOT NULL, trade TEXT NOT NULL, state TEXT NOT NULL, mapping TEXT);
            CREATE INDEX IF NOT EXISTS signals_by_day ON signals(side, at);
            CREATE TABLE IF NOT EXISTS uncertain_checks(client_id TEXT PRIMARY KEY, evidence TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS submission_failures(
              signal_id TEXT PRIMARY KEY, observed_at INTEGER NOT NULL, detail TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS buy_attempts(
              signal_id TEXT PRIMARY KEY, attempted_at INTEGER NOT NULL);
        """)
        # Submission quotes survive both settlement and zero-fill quarantine.
        # Backfill only those durable receipts, without changing a signal or
        # economic journal. Future attempts record their own start clock.
        if self.journal.db.execute("SELECT 1 FROM sqlite_master WHERE name='submission_quotes'").fetchone():
            for client_id, detail in self.journal.db.execute('SELECT client_id,detail FROM submission_quotes'):
                if not client_id.startswith('wallet-copy-'):
                    continue
                observed = json.loads(detail).get('observed_at')
                if type(observed) in (int, float) and 0 <= observed < 1e12:
                    db.execute('INSERT OR IGNORE INTO buy_attempts VALUES(?,?)',
                               (signal_key(client_id), int(observed)))
        db.execute("INSERT OR IGNORE INTO start VALUES(1, ?)", (int(clock()) + 1,))
        self.started = db.execute("SELECT at FROM start WHERE id=1").fetchone()[0]

    def active_owners(self, accounting):
        owners = {}
        for record in self.journal.records():
            ticker = record["payload"]["ticker"]
            if ticker not in accounting["positions"] or record["intent"]["action"] != "buy" or not record["filled"]:
                continue
            row = self.db.execute("SELECT trade,mapping FROM signals WHERE id=?",
                                  (signal_key(record["payload"]["client_order_id"]),)).fetchone()
            if row is None or row[1] is None:
                raise ValueError("wallet_fill_owner_missing")
            owners[ticker] = tuple(json.loads(item) for item in row)
        if set(owners) != accounting["positions"].keys():
            raise ValueError("wallet_fill_owner_missing")
        return owners

    def recover(self):
        if not self.startup_recovered:
            for (client_id,) in self.journal.db.execute('SELECT id FROM uncertain_quarantine'):
                self.record_quarantined_signal(client_id)
        for record in self.journal.records():
            client_id = record["payload"]["client_order_id"]
            if record.get('intent', {}).get('order_mode') == 'external_broker_close':
                row = self.journal.db.execute('SELECT detail FROM broker_evidence WHERE client_id=?',
                                              (client_id,)).fetchone()
                detail = json.loads(row[0]) if row else {}
                order = detail.get('order') or {}
                if (self.journal.environment != 'demo' or record['state'] != 'terminal'
                        or record['intent']['action'] != 'sell' or not record['filled']
                        or detail.get('origin') != 'external_broker_close'
                        or order.get('status') != 'executed' or order.get('client_order_id') != client_id
                        or order.get('order_id') != record['broker_id']):
                    raise ValueError('invalid_external_demo_close')
                # The close remains in portfolio accounting. Its broker client
                # ID did not come from a wallet signal and cannot update one.
                continue
            if record["state"] == "terminal" and self.startup_recovered:
                continue
            if record["state"] == "reserved":
                self.journal.abandon_reserved(client_id)
                state = "interrupted_before_submission"
            elif record["state"] != "terminal":
                try:
                    record = self.broker.refresh(client_id)
                except ValueError as error:
                    if str(error) != 'submission_unresolved' or not self.quarantine_unmatched_entry(record):
                        raise
                    self.record_quarantined_signal(client_id)
                    continue
                if record["state"] != "terminal":
                    raise ValueError("wallet_ioc_unresolved")
                state = "filled" if record["filled"] else "ioc_no_fill"
            else:
                state = "filled" if record["filled"] else "ioc_no_fill"
            self.db.execute("UPDATE signals SET state=? WHERE id=? AND state IN ('submitting','submission_unresolved')",
                            (state, signal_key(client_id)))
        self.db.execute("UPDATE signals SET state='interrupted_before_submission' WHERE state='submitting'")
        self.startup_recovered = True
        if self.journal.accounting()["positions"] and self.clock() >= self.next_settlement:
            self.broker.reconcile_settlements()
            self.next_settlement = self.clock() + 60

    def record_quarantined_signal(self, client_id):
        self.db.execute("UPDATE signals SET state='quarantined_zero_fill' WHERE id=? "
                        "AND state IN ('submitting','submission_unresolved')", (signal_key(client_id),))

    def quarantine_unmatched_entry(self, record):
        payload, intent = record['payload'], record['intent']
        client_id, ticker = payload['client_order_id'], payload['ticker']
        if (record['state'] != 'uncertain' or record['broker_id'] is not None or record['filled']
                or not client_id.startswith('wallet-copy-') or intent.get('order_mode') != 'ioc'
                or intent.get('action') != 'buy' or intent.get('count') != 1):
            return False
        signal = self.db.execute('SELECT side,state,mapping FROM signals WHERE id=?',
                                 (signal_key(client_id),)).fetchone()
        quote = self.journal.db.execute('SELECT detail FROM submission_quotes WHERE client_id=?', (client_id,)).fetchone()
        submitted = json.loads(quote[0]).get('observed_at') if quote else None
        if (not signal or signal[0] != 'BUY' or signal[1] not in ('submitting','submission_unresolved')
                or json.loads(signal[2] or '{}').get('ticker') != ticker
                or type(submitted) not in (int,float) or self.clock() - submitted < 300):
            return False
        prior = self.db.execute('SELECT evidence FROM uncertain_checks WHERE client_id=?', (client_id,)).fetchone()
        previous = json.loads(prior[0]) if prior else None
        if previous and self.clock() - previous['observed_at'] < 60:
            return False
        client = self.broker.client
        current = client.pages('/portfolio/orders','orders',ticker=ticker,subaccount=0)
        archived = client.pages('/historical/orders','orders',ticker=ticker)
        fills = client.pages('/portfolio/fills','fills',ticker=ticker,subaccount=0)
        archived_fills = client.pages('/historical/fills','fills',ticker=ticker)
        positions = client.pages('/portfolio/positions','market_positions',subaccount=0,count_filter='position')
        resting = client.pages('/portfolio/orders','orders',subaccount=0,status='resting')
        known = {row['broker_id'] for row in self.journal.records() if row['broker_id']}
        counts = dict(current_exact_orders=sum(row.get('client_order_id') == client_id for row in current),
                      historical_exact_orders=sum(row.get('client_order_id') == client_id for row in archived),
                      ticker_unattributed_current_fills=sum(row.get('order_id') not in known for row in fills),
                      ticker_unattributed_historical_fills=sum(row.get('order_id') not in known for row in archived_fills),
                      ticker_positions=sum(row.get('ticker') == ticker for row in positions),
                      all_positions=len(positions), all_resting_orders=len(resting))
        if any(counts.values()):
            self.db.execute('DELETE FROM uncertain_checks WHERE client_id=?', (client_id,))
            return False
        proof = dict(counts, environment='demo', observed_at=self.clock())
        if not previous or proof['observed_at'] - previous['observed_at'] > 180:
            self.db.execute('INSERT INTO uncertain_checks VALUES(?,?) ON CONFLICT(client_id) DO UPDATE SET '
                            'evidence=excluded.evidence', (client_id, json.dumps(proof)))
            return False
        self.journal.quarantine_uncertain_zero_fill(client_id, dict(proof, negative_observations=[previous, proof]))
        self.db.execute('DELETE FROM uncertain_checks WHERE client_id=?', (client_id,))
        return True

    def require_demo_hold(self):
        status = json.loads((self.root / "status.json").read_bytes())
        if (status.get("environment") != "demo" or status.get("production_execution_enabled") is not False
                or status.get("new_submissions_enabled") is not False or status.get("phase") != "running"
                or status.get("wallet_copy_inventory_ledger") is not True
                or not 0 <= self.clock() - datetime.fromisoformat(status["at"]).timestamp() <= 180):
            raise ValueError("shared_demo_hold_unverified")

    def execute(self, key, trade, cohort, owners, accounting):
        buying = trade["side"] == "BUY"
        if buying:
            if trade["proxy_wallet"] not in cohort:
                return "wallet_outside_current_cohort"
            since = datetime.fromisoformat(day(self.clock())).replace(tzinfo=timezone.utc).timestamp()
            buys = self.buy_attempts(since)
            if len(owners) >= MAX_OPEN:return "demo_entry_limit"
            admission=self.entry_admission(since)
            if admission:return admission
            nhl = str(trade.get("event_slug") or "").startswith("nhl-")
            mapping = discover(trade, self.market_base, self.read,
                               **({"research_nhl": True} if nhl else {}))
            if mapping['ticker'] in self.excluded_tickers():
                return "legacy_demo_inventory_market"
            if (mapping["ticker"] in owners
                    or any(source_identity(entry) == source_identity(trade) for entry, _ in owners.values())):
                return "wallet_market_already_held"
            previous = accounting["outcomes"].get(mapping["ticker"])
            if previous is not None and previous != mapping["side"]:
                return "opposite_outcome_previously_tested"
        else:
            match = [(entry, mapping) for entry, mapping in owners.values()
                     if source_identity(entry) == source_identity(trade) and entry["timestamp"] <= trade["timestamp"]]
            if not match:
                return "no_owned_contract_for_wallet_sell"
            (_, mapping), = match
        self.require_demo_hold()
        quote = self.quote(mapping)
        price = executable(trade, mapping, quote)
        if buying and self.market_base == DEMO:
            from .kalshi_wallet_targeted_control import offer
            offer(client_order_id(key),quote)
        fee = read_fee(quote, self.market_base, self.read)
        # Reserve the modeled fee at its maximum across any improvement to the limit.
        reserve = int((Decimal("1.75") * Decimal(fee["fee_multiplier"])).to_integral_value(rounding=ROUND_CEILING))
        client_id = client_order_id(key)
        snapshot = self.broker.snapshot()
        self.db.execute("UPDATE signals SET state='submitting',mapping=? WHERE id=?",
                        (json.dumps(mapping), key))
        self.journal.reserve(client_id, mapping["ticker"], 1, price, reserve, outcome=mapping["side"],
                             action=trade["side"].lower(), account_snapshot=snapshot)
        if buying:
            self.db.execute('INSERT OR IGNORE INTO buy_attempts VALUES(?,?)', (key, int(self.clock())))

        def fresh_quote(_):
            self.require_demo_hold()
            frame = self.quote(mapping)
            fresh = executable(trade, mapping, frame)
            if (fresh > price if buying else fresh < price):
                raise ValueError("wallet_quote_moved")
            if self.clock() - trade["timestamp"] > SIGNAL_SECONDS:
                raise ValueError("wallet_signal_expired")
            fresh_fee = read_fee(frame, self.market_base, self.read)
            fresh_reserve = int((Decimal('1.75') * Decimal(fresh_fee['fee_multiplier'])).to_integral_value(rounding=ROUND_CEILING))
            if fresh_reserve > reserve:raise ValueError('wallet_fee_changed_replan_required')
            return dict(frame, wallet_signal_id=key, fee_basis=fresh_fee)

        try:
            result = self.broker.submit(client_id, quote_provider=fresh_quote)
        except Exception as error:
            if self.journal.get(client_id)["state"] != "reserved":
                detail = {'reason':error_code(error)}
                if isinstance(error, BrokerError):
                    detail['broker_code'] = error.diagnostics.get('code')
                self.db.execute('INSERT OR IGNORE INTO submission_failures VALUES(?,?,?)',
                                (key, int(self.clock()), json.dumps(detail)))
                return "submission_unresolved"
            self.journal.abandon_reserved(client_id)
            raise
        if result["state"] != "terminal":
            return "submission_unresolved"
        return "filled" if result["filled"] else "ioc_no_fill"

    def current_cohort(self,today):
        # Prioritize research-qualified wallets for actual Demo execution proof.
        # Existing owned wallets remain polled by tick even after selection changes.
        try:
            from .kalshi_wallet_profitability import read_report,DIRECTORY as RESEARCH
            selected=read_report(self.root/RESEARCH/'status.json',datetime.fromtimestamp(self.clock(),timezone.utc))['selected_wallets']
            if selected:return selected
        except (OSError,ValueError,KeyError,TypeError):pass
        saved=self.db.execute('SELECT wallets FROM cohort WHERE day=?',(today,)).fetchone()
        if saved:return json.loads(saved[0])
        wallets=ranked_wallets(self.read)
        self.db.execute('INSERT INTO cohort VALUES(?,?)',(today,json.dumps(wallets)))
        return wallets

    def tick(self):
        now = self.clock()
        today = day(now)
        cohort = self.current_cohort(today)
        execution_error = None
        try:
            self.recover()
            self.require_demo_hold()
        except Exception as exc:
            execution_error = error_code(exc)
        try:
            accounting = self.journal.accounting()
            owners = self.active_owners(accounting)
        except Exception as exc:
            execution_error = execution_error or error_code(exc)
            owners = {}
        wallets = sorted(set(cohort) | {entry["proxy_wallet"] for entry, _ in owners.values()})
        from .kalshi_research_storage import archived_through,signal_counts
        archive_cutoff=archived_through(self.db,'signals') if self.market_base==DEMO else -1
        source_errors = {}
        with ThreadPoolExecutor(max_workers=8) as pool:
            tasks = {wallet: pool.submit(read_trades, wallet, max(self.started, now - SIGNAL_SECONDS), self.read)
                     for wallet in wallets}
            for wallet, task in tasks.items():
                try:
                    trades = task.result()
                except Exception as exc:
                    source_errors[wallet] = error_code(exc)
                    continue
                for trade in trades:
                    if trade["timestamp"]>archive_cutoff and self.started <= trade["timestamp"] <= self.clock() + 5:
                        self.db.execute("INSERT OR IGNORE INTO signals VALUES(?,?,?,?,'observed',NULL)",
                                        (trade_key(trade), trade["timestamp"], trade["side"], json.dumps(trade)))
        self.db.execute("UPDATE signals SET state='stale' WHERE state='observed' AND at<?",
                        (self.clock() - SIGNAL_SECONDS,))
        if not execution_error:
            rows = self.db.execute(
                "SELECT id,trade FROM signals WHERE state='observed' AND at<=? ORDER BY at,side,rowid",
                (self.clock(),)).fetchall()
            for key, detail in rows:
                trade = json.loads(detail)
                if self.clock() - trade["timestamp"] > SIGNAL_SECONDS:
                    state = "stale"
                else:
                    try:
                        state = self.execute(key, trade, cohort, owners, accounting)
                    except Exception as exc:
                        state = error_code(exc)
                if state == "shared_demo_hold_unverified" or state == "FileNotFoundError":
                    execution_error = state
                    break
                self.db.execute("UPDATE signals SET state=? WHERE id=?", (state, key))
                if state == "submission_unresolved":
                    execution_error = state
                    break
                if state == "filled":
                    accounting = self.journal.accounting()
                    owners = self.active_owners(accounting)
        failure = self.db.execute('SELECT observed_at,detail FROM submission_failures '
                                  'ORDER BY observed_at DESC, rowid DESC LIMIT 1').fetchone()
        try:lifecycle=self.lifecycle()
        except Exception:lifecycle={'state':'unavailable','admission':'unavailable'}
        return {
            "ranked_wallets": len(cohort), "wallets_polled": len(wallets),
            "source_errors": list(source_errors.values()), "execution_error": execution_error,
            "last_submission_failure": dict(json.loads(failure[1]), observed_at=failure[0]) if failure else None,
            "open_positions": None if execution_error == "missing_accounting_evidence" else len(owners),
            "lifecycle":lifecycle,
            "signals": {f"{side.lower()}:{state}": count for side, state, count in signal_counts(self.db)},
        }


def write_health(path, *, log=True, **data):
    health = dict(at=datetime.now(timezone.utc).isoformat(), environment="demo", **data)
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(health) + "\n")
    temp.replace(path)
    if log:
        print(json.dumps(dict(event="ranked_wallet_copy", **health)), flush=True)


def run(data_root):
    root = Path(data_root)
    directory = root / DIRECTORY
    directory.mkdir(parents=True, exist_ok=True)
    with acquire(directory / "worker.lock"):
        db = sqlite3.connect(directory / "signals.sqlite3", isolation_level=None)
        journal = open_journal(root)
        try:
            client = DemoClient(os.environ["KALSHI_DEMO_API_KEY_ID"], os.environ["KALSHI_DEMO_PRIVATE_KEY_PATH"])
            earlier = [root / "journal.sqlite3"]
            legacy = root / "wallet-demo-one-contract-v1" / "journal.sqlite3"
            if legacy.is_file():
                earlier.append(legacy)
            worker = WalletCopy(root, db, BinaryDemoBroker(journal, client, unresolved_journals=earlier))
            last_logged = 0
            while True:
                try:
                    health = worker.tick()
                except Exception as exc:
                    health = {"error": error_code(exc)}
                log = time.monotonic() - last_logged >= 60
                write_health(directory / "status.json", log=log, **health)
                if log:
                    last_logged = time.monotonic()
                time.sleep(8)
        finally:
            journal.close()
            db.close()


def supervise(data_root):
    while True:
        try:
            run(data_root)
        except Exception as exc:
            print(json.dumps({"event": "ranked_wallet_copy_restart", "error": error_code(exc)}), flush=True)
            time.sleep(30)
