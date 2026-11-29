"""Acceptance for the budgeted compact wait graph: segments plus witness pointers."""
import json

from lockorder.graph import Meter, cycles, legacy_edges

from .support import LockCase

LONG_BUDGET = 50_000
DENSE_BUDGET = 20_000


class CompactWaitGraph(LockCase):
    def long_queue(self):
        """One old writer, a thousand queued readers, interleaved writers, two upgraders."""
        self.call('resource', resource='ledger', value='genesis')
        self.call('resource', resource='misc', value='elsewhere')
        self.start('u1', 0)
        self.start('u2', 0)
        self.start('w-old', 3)
        self.req('u1', 'ledger', 'S')
        self.req('u2', 'ledger', 'S')
        self.assertEqual(self.req('w-old', 'ledger', 'X')['status'], 'lock_waiting')
        reader = None
        for number in range(1000):
            tx = f'r{number:04}'
            self.start(tx, 7)
            outcome = self.req(tx, 'ledger', 'S')
            if number == 7:
                reader = outcome
        for number in range(3):
            self.start(f'x{number}', 5)
            self.req(f'x{number}', 'ledger', 'X')
        self.upgrade_one = self.req('u1', 'ledger', 'X')
        self.upgrade_two = self.req('u2', 'ledger', 'X')
        return reader

    def test_complete_evidence_fits_budget_and_probing_shrinks(self):
        reader = self.long_queue()
        # Fairness: the earlier writer blocks a later shared reader; fellow readers do not.
        self.assertEqual(reader['blockers'], [{'tx': 'w-old', 'basis': 'queue'}])
        # Upgrader self-hold exception: u1 waits on u2's held share, never on itself.
        upgrade_blockers = {(entry['tx'], entry['basis']) for entry in self.upgrade_one['blockers']}
        self.assertIn(('u2', 'held'), upgrade_blockers)
        self.assertIn(('w-old', 'queue'), upgrade_blockers)
        self.assertNotIn(('u1', 'held'), upgrade_blockers)
        self.assertNotIn(('u1', 'queue'), upgrade_blockers)

        oracle_meter = Meter(None)
        oracle = legacy_edges(self.conn, oracle_meter)

        compact = self.call('scan', scan='g-compact', budget=LONG_BUDGET, mode='compact')
        self.assertEqual(compact['status'], 'graph_captured')
        pairs = self.call('scan', scan='g-pairs', budget=LONG_BUDGET, mode='pairs')
        self.assertEqual(pairs['status'], 'graph_captured')

        # Both modes prove the identical complete cycle covering every one of the 1006 waiters.
        self.assertEqual(compact['cycles'], cycles(oracle))
        self.assertEqual(pairs['cycles'], compact['cycles'])
        self.assertEqual(len(compact['cycles'][0]), 1006)
        # The compact proof expands to the untruncated edge set; nothing is summarized away.
        expanded = [dict(zip(('waiter', 'blocker', 'ticket', 'resource', 'basis'), edge)) for edge in oracle]
        self.assertEqual(compact['edges'], expanded)
        self.assertEqual(pairs['edges'], expanded)

        # The budget meter reflects real records, cross-checked against independent counts.
        budget = compact['budget']
        self.assertEqual(budget['limit'], LONG_BUDGET)
        self.assertLessEqual(budget['checked'] + budget['stored'], LONG_BUDGET)
        waiting = self.conn.execute("SELECT COUNT(*) FROM lock_requests WHERE state='waiting'").fetchone()[0]
        held = self.conn.execute('SELECT COUNT(*) FROM held_locks WHERE resource IN '
                                 "(SELECT DISTINCT resource FROM lock_requests WHERE state='waiting')").fetchone()[0]
        self.assertEqual(budget['checked'], waiting + held)
        archived = self.conn.execute("SELECT body FROM graph_records WHERE scan='g-compact'").fetchall()
        facts = sum(1 + len(json.loads(body).get('members') or json.loads(body).get('txs') or ())
                    for (body,) in archived)
        self.assertEqual(facts, budget['stored'])
        self.assertEqual(pairs['budget']['stored'], len(oracle))
        self.assertLess(budget['stored'], pairs['budget']['stored'])
        # Deterministic operation counts: the old per-ticket probing is orders of magnitude worse.
        self.assertGreater(oracle_meter.checked, 100_000)
        self.assertGreater(oracle_meter.checked, 50 * (budget['checked'] + budget['stored']))

        # Every stored witness is a real blocking edge of the complete graph.
        oracle_triples = {(waiter, blocker, ticket) for waiter, blocker, ticket, *_ in oracle}
        for record in compact['records']:
            if record['kind'] in ('queue', 'held'):
                self.assertIn((record['waiter'], record['witness']['tx'], record['ticket']), oracle_triples)
        # Auxiliary segment and holder nodes are proof devices, never abortable members.
        txs = {row[0] for row in self.conn.execute('SELECT tx FROM transactions')}
        for component in compact['cycles']:
            self.assertTrue(set(component) <= txs)
        # No transaction waits on itself; the mutual upgrade is witnessed in both directions.
        self.assertFalse(any(waiter == blocker for waiter, blocker, *_ in oracle))
        edge_pairs = {(waiter, blocker, basis) for waiter, blocker, _, _, basis in oracle}
        self.assertIn(('u1', 'u2', 'held'), edge_pairs)
        self.assertIn(('u2', 'u1', 'held'), edge_pairs)
        self.assertIn(('u2', 'u1', 'queue'), edge_pairs)
        self.assertIn(('r0007', 'w-old', 'queue'), edge_pairs)
        self.assertNotIn(('r0008', 'r0007', 'queue'), edge_pairs)

    def test_unrelated_grant_preserves_then_withdraw_invalidates_evidence(self):
        self.long_queue()
        first = self.call('scan', scan='g1', budget=LONG_BUDGET)
        # An open scan never locks out writes: an unrelated grant proceeds and changes nothing.
        self.start('other', 1)
        self.assertEqual(self.req('other', 'misc', 'S')['status'], 'lock_granted')
        second = self.call('scan', scan='g2', budget=LONG_BUDGET)
        self.assertEqual(first['fingerprint'], second['fingerprint'])
        self.assertEqual(first['cycles'], second['cycles'])
        # Withdrawing the focal old writer grants the queued readers and ages both scans.
        withdrawn = self.call('withdraw', tx='w-old', owner='w-old', ticket='w-old-ledger-X')
        self.assertEqual(len(withdrawn['regranted']), 1000)
        self.assertEqual({grant['mode'] for grant in withdrawn['regranted']}, {'S'})
        for scan in ('g1', 'g2'):
            verdict = self.resolve(f'stale-{scan}', scan=scan, focus='w-old')
            self.assertEqual(verdict['status'], 'stale_wait_graph')
        # The outdated evidence aborted nobody; no cached cycle nodes were reused.
        self.assertEqual(self.rows("SELECT tx FROM transactions WHERE state='aborted'"), [])
        self.assertEqual(self.rows('SELECT resolution FROM resolutions'), [('stale-g1',), ('stale-g2',)])

    def test_resolution_aborts_upgraders_and_survivors_publish_writes(self):
        self.long_queue()
        self.call('withdraw', tx='w-old', owner='w-old', ticket='w-old-ledger-X')
        self.scope('lead', 'u1')
        self.scope('lead', 'u2')
        third = self.call('scan', scan='g3', budget=LONG_BUDGET)
        self.assertEqual(third['cycles'], [['u1', 'u2', 'x0', 'x1', 'x2']])
        first = self.resolve('r1', scan='g3', focus='u1')
        self.assertEqual(first['status'], 'victim_aborted')
        self.assertEqual(first['victim'], 'u2')
        # The consumed scan aged with the abort and cannot roll back a second transaction.
        self.assertEqual(self.resolve('r1b', scan='g3', focus='u1')['status'], 'stale_wait_graph')
        fourth = self.call('scan', scan='g4', budget=LONG_BUDGET)
        self.assertEqual(fourth['cycles'], [['u1', 'x0', 'x1', 'x2']])
        self.assertEqual(self.resolve('r2', scan='g4', focus='u1')['victim'], 'u1')
        # A complete observation may now honestly report no cycle.
        self.assertEqual(self.call('scan', scan='g5', budget=LONG_BUDGET)['cycles'], [])
        # Readers commit; the last release grants the oldest surviving writer.
        granted = None
        for number in range(1000):
            tx = f'r{number:04}'
            granted = self.call('finish', tx=tx, owner=tx)
        self.assertEqual([grant['tx'] for grant in granted['regranted']], ['x0'])
        # Each surviving writer stages and publishes a real write, passing the lock along.
        for number in range(3):
            tx = f'x{number}'
            self.assertEqual(self.call('write', tx=tx, owner=tx, resource='ledger',
                                       value=f'revision-{number}')['status'], 'write_staged')
            out = self.call('finish', tx=tx, owner=tx)
            self.assertEqual(out['published'], [dict(resource='ledger', version=number + 1,
                                                     value=f'revision-{number}')])
            if number < 2:
                self.assertEqual([grant['tx'] for grant in out['regranted']], [f'x{number + 1}'])
        self.assertEqual(self.rows("SELECT value, version FROM resources WHERE resource='ledger'"),
                         [('revision-2', 3)])

    def test_dense_graph_exceeds_pair_budget_but_compact_proof_disposes(self):
        self.call('resource', resource='dense', value='genesis')
        self.start('u1', 9)
        self.start('u2', 9)
        self.req('u1', 'dense', 'S')
        self.req('u2', 'dense', 'S')
        self.start('w-old', 0)
        self.req('w-old', 'dense', 'X')
        for block in range(5):
            for index in range(30):
                tx = f's{block}-{index:02}'
                self.start(tx, 5)
                self.req(tx, 'dense', 'S')
            for index in range(30):
                tx = f'x{block}-{index:02}'
                self.start(tx, 5)
                self.req(tx, 'dense', 'X')
        self.req('u1', 'dense', 'X')
        self.req('u2', 'dense', 'X')

        oracle = legacy_edges(self.conn, Meter(None))
        self.assertGreater(len(oracle), DENSE_BUDGET)

        # Per-edge evidence cannot fit the budget: the scan refuses without disposing anything.
        pairs = self.call('scan', scan='dense-pairs', budget=DENSE_BUDGET, mode='pairs')
        self.assertEqual(pairs['status'], 'graph_budget_exceeded')
        self.assertGreater(pairs['checked'] + pairs['stored'], pairs['limit'])
        self.assertEqual(self.rows('SELECT scan FROM graph_scans'), [])
        self.assertEqual(self.resolve('doomed', scan='dense-pairs', focus='u1')['status'],
                         'unknown_graph_scan')
        self.assertEqual(self.rows('SELECT resolution FROM resolutions'), [])

        # The same dependencies fit a compact segment proof, which may dispose for real.
        compact = self.call('scan', scan='dense-compact', budget=DENSE_BUDGET, mode='compact')
        self.assertEqual(compact['status'], 'graph_captured')
        self.assertLessEqual(compact['budget']['checked'] + compact['budget']['stored'], DENSE_BUDGET)
        self.assertEqual(compact['cycles'], cycles(oracle))
        self.assertEqual(len(compact['cycles'][0]), 303)
        self.scope('lead', 'w-old')
        verdict = self.resolve('dense-resolve', scan='dense-compact', focus='u1')
        self.assertEqual(verdict['status'], 'victim_aborted')
        self.assertEqual(verdict['victim'], 'w-old')
        # Disposal is real: the first reader cohort survives with granted shared locks.
        self.assertEqual(len(verdict['regranted']), 30)
        self.assertEqual({grant['tx'] for grant in verdict['regranted']},
                         {f's0-{index:02}' for index in range(30)})
        self.assertEqual({grant['mode'] for grant in verdict['regranted']}, {'S'})
        self.assertEqual(len(self.rows("SELECT tx FROM held_locks WHERE resource='dense' AND tx LIKE 's0-%'")), 30)
        self.audited()
