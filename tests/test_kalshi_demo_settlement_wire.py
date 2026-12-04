import json
import sqlite3
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import Mock

from opportunity_lab.kalshi_binary_broker import BinaryDemoBroker, same_demo_settlement


class DemoSettlementWireTests(TestCase):
    def setUp(self):
        self.db=sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.execute('CREATE TABLE settlements(ticker TEXT PRIMARY KEY,detail TEXT NOT NULL)')
        self.original={'ticker':'old','event_ticker':'event','market_result':'yes',
                       'revenue':100,'value':100,'fee_cost':'0.0200','yes_count_fp':'1.00'}
        self.raw=json.dumps(self.original)
        self.db.execute('INSERT INTO settlements VALUES(?,?)',('old',self.raw))
        self.record=Mock()
        self.broker=SimpleNamespace(journal=SimpleNamespace(
            db=self.db, environment='demo', records=lambda: [{'payload':{'ticker':t}} for t in ('old','new')],
            accounting=lambda: {'positions':{'new':1}}, record_settlement=self.record))

    def test_added_money_aliases_allow_new_current_settlement_without_touching_retained_raw(self):
        page=[{**self.original,'revenue_dollars':'1.0000','value_dollars':'1.0000'}, {'ticker':'new'}]
        self.broker.client=SimpleNamespace(pages=lambda *args,**kwargs:page)
        outcome=BinaryDemoBroker.reconcile_settlements(self.broker)
        self.assertEqual(outcome['reconciled_settlements'],1)
        self.record.assert_called_once_with({'ticker':'new'})
        self.assertEqual(self.db.execute('SELECT detail FROM settlements').fetchone()[0],self.raw)

    def test_demo_fee_economics_original_fields_and_missing_alias_are_distinguished(self):
        for change in ({'revenue_dollars':'1.0001'},{'value_dollars':'NaN'},{'value_dollars':1},
                       {'fee_cost':'0.0100'},{'market_result':'no'},{'unknown_extension':'1.00'}):
            with self.subTest(change=change):
                self.assertFalse(same_demo_settlement(self.original,{**self.original,**change}))
        missing=self.original.copy()
        del missing['fee_cost']
        self.assertFalse(same_demo_settlement(self.original,missing))
        self.assertTrue(same_demo_settlement(self.original,{**self.original,'revenue_dollars':'1.0000'}))

    def test_live_and_true_demo_accounting_changes_still_fail_before_new_settlements(self):
        for environment, extra in (('live',{'value_dollars':'1.0000'}),('demo',{'revenue_dollars':'1.0100'})):
            self.broker.journal.environment=environment
            self.broker.client=SimpleNamespace(pages=lambda *args,**kwargs:
                                               [{**self.original,**extra},{'ticker':'new'}])
            with self.assertRaisesRegex(ValueError,'settlement_history_changed'):
                BinaryDemoBroker.reconcile_settlements(self.broker)
        self.record.assert_not_called()
