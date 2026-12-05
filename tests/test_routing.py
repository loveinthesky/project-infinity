import tempfile
import unittest
from pathlib import Path
from project_infinity.ledger import ledger, meter, route, start, watchdog
from project_infinity.handoff import packet

class RoutingTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'state.sqlite'
        self.candidate = dict(provider='fictional', instance='sandbox', model='example',
            effort='low', billing='subscription', capability=2, windows=['week', 'short'], cost_rank=1)

    def decide(self, db, **kw):
        return route(db, kw.pop('task', 'task'), 2, [self.candidate], kw.pop('now', 11),
                     1000, 1000, **kw)

    def observe(self, db):
        for window in ['week', 'short']:
            meter(db, 'fictional', 'sandbox', window, 10, 1000, 3000, 'native')

    def test_unknown_and_missing_fail_closed(self):
        with ledger(self.path) as db:
            self.assertEqual(self.decide(db)['decision'], 'replan-no-eligible-quota')
            self.observe(db)
            meter(db, 'fictional', 'sandbox', 'short', 11, None, None, 'unknown')
            self.assertEqual(self.decide(db)['decision'], 'replan-no-eligible-quota')

    def test_reservations_duplicate_and_budget(self):
        with ledger(self.path) as db:
            self.observe(db)
            self.assertTrue(self.decide(db, reserve_slot=True)['reserved'])
            self.assertEqual(self.decide(db)['decision'], 'duplicate-task')
            self.assertEqual(self.decide(db, task='second', reserve_slot=True)['decision'], 'shadow-candidate')
            self.assertEqual(self.decide(db, task='third')['decision'], 'replan-no-eligible-quota')

    def test_stale_future_and_reset(self):
        with ledger(self.path) as db:
            self.observe(db)
            for now in [9, 400, 1000]:
                self.assertEqual(self.decide(db, now=now)['decision'], 'replan-no-eligible-quota')

    def test_paid_and_insufficient_capability(self):
        with ledger(self.path) as db:
            self.observe(db)
            for key, value in [('billing','paid'), ('capability',1), ('effort','high')]:
                old = self.candidate[key]
                self.candidate[key] = value
                self.assertEqual(self.decide(db)['decision'], 'replan-no-eligible-quota')
                self.candidate[key] = old

    def test_packet_bound(self):
        self.assertEqual(packet('reviewer','test',['pass'],['fixture'])['task'], 'test')
        with self.assertRaises(ValueError):
            packet('reviewer', 'x'*1001, [], [])
        with self.assertRaises(ValueError):
            packet('reviewer', 'test', ['x'*1000]*20, [])
        with self.assertRaises(ValueError):
            packet('reviewer', 'test', iter(['pass']), [])

    def test_deadline_expires_before_idle(self):
        with ledger(self.path) as db:
            start(db, 'run', 'task', 'local', 'sandbox', 'software', 'low', 'local', 0)
            self.assertEqual(watchdog(db, 'run', 20, 100, 10), 'review-stall')
            self.assertEqual(watchdog(db, 'run', 5, 100, 10), 'continue')
            self.assertEqual(watchdog(db, 'run', 100, 100, 200), 'review-stall')
