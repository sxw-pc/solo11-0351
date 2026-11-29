"""Predicate occupancy: half-open range reads, positioned slots and upgrades.

The chosen protection contract is *predicate interval locking*, not next-key
gap locking.  A range read on [lo, hi) installs an S predicate whose boundary
is exactly that half-open interval:

* a concurrent point write at a position inside [lo, hi) waits, so an empty
  interval cannot acquire a phantom member before the reader settles;
* a point write exactly at hi (or beyond) is outside the predicate and is
  granted immediately.  A next-key/gap implementation would instead hold the
  whole adjacent gap and make that writer wait until settlement; this codebase
  deliberately chooses the tighter boundary and the tests below pin it.

Every positioned insert, move and delete goes through the same point X lock
protocol as the predicate, so a plain point writer can never bypass a scanner.
"""
from contextlib import closing

from lockorder.evidence import audit
from lockorder.service import submit
from lockorder.store import connect

from .support import LockCase


class PredicateCase(LockCase):
    def begin_both(self, first='T', second='U'):
        self.start(first)
        self.start(second)

    def read(self, tx, namespace, lo, hi, ticket=None):
        return self.call('read_range', tx=tx, owner=tx, namespace=namespace,
                         lo=lo, hi=hi, ticket=ticket or f'{tx}-read-{lo}-{hi}')

    def point(self, tx, namespace, position, mode='X', ticket=None):
        return self.call('acquire_position', tx=tx, owner=tx, namespace=namespace,
                         position=position, mode=mode, ticket=ticket or f'{tx}-p{position}-{mode}')

    def place(self, tx, namespace, position, value):
        return self.call('place', tx=tx, owner=tx, namespace=namespace,
                         position=position, value=value)

    def state(self, ticket):
        row = self.conn.execute('SELECT state FROM lock_requests WHERE ticket=?', (ticket,)).fetchone()
        return row['state'] if row else None


class EmptyIntervalOccupancy(PredicateCase):
    def test_reader_blocks_insert_inside_empty_interval_until_settlement(self):
        self.begin_both()
        result = self.read('T', 'bins', 10, 20)
        self.assertEqual(result['status'], 'range_read')
        self.assertEqual(result['members'], [])
        # Every integer key in the empty half-open interval is an explicit
        # missing-key judgement, 20 is excluded and 10 is included.
        self.assertEqual(result['missing'], list(range(10, 20)))

        ticket = 'U-p15-X'
        blocked = self.point('U', 'bins', 15, ticket=ticket)
        self.assertEqual(blocked['status'], 'lock_waiting')
        self.assertEqual(blocked['blockers'], [{'tx': 'T', 'basis': 'held'}])
        # The point write cannot stage while it is waiting.
        self.assertEqual(self.place('U', 'bins', 15, 'crate')['status'], 'transaction_waiting')

        # T commits a write derived from the "nobody occupies [10,20)" read.
        # Serial order is well defined: T precedes U, and U only acquires after.
        commit = self.call('finish', tx='T', owner='T')
        self.assertEqual(commit['status'], 'transaction_committed')
        self.assertEqual(self.state(ticket), 'granted')

        # The waiting point writer now really advances instead of being marked
        # protected in a receipt while still blocked.
        self.assertEqual(self.place('U', 'bins', 15, 'crate')['status'], 'position_staged')
        published = self.call('finish', tx='U', owner='U')['published']
        self.assertEqual(published, [dict(namespace='bins', position=15, version=1,
                                          value='crate', op='insert')])
        self.audited()

    def test_concurrent_inserts_into_same_slot_serialize_through_one_point_lock(self):
        self.begin_both()
        first = self.point('T', 'bins', 7)
        self.assertEqual(first['status'], 'lock_granted')
        second = self.point('U', 'bins', 7, ticket='U-p7-X')
        self.assertEqual(second['status'], 'lock_waiting')
        self.place('T', 'bins', 7, 'first')
        self.assertEqual(self.call('finish', tx='T', owner='T')['regranted'][0]['tx'], 'U')
        # The loser never sees a free slot: the row now exists and is occupied.
        attempt = self.place('U', 'bins', 7, 'second')
        self.assertEqual(attempt['status'], 'position_occupied')
        self.audited()

    def test_aborted_insert_releases_the_slot_and_the_predicate(self):
        self.begin_both()
        self.read('T', 'bins', 0, 4)
        self.assertEqual(self.point('U', 'bins', 2, ticket='U-p2-X')['status'], 'lock_waiting')
        # T aborts: its predicate protection is released and U genuinely advances.
        aftermath = self.call('finish', tx='T', owner='T', commit=False)
        self.assertEqual(aftermath['status'], 'transaction_aborted')
        self.assertEqual([r['tx'] for r in aftermath['regranted']], ['U'])
        self.assertEqual(self.place('U', 'bins', 2, 'late')['status'], 'position_staged')
        self.assertEqual(self.conn.execute('SELECT count(*) FROM range_holds').fetchone()[0], 0)
        self.audited()

    def test_predicate_revalidation_refuses_a_phantom_even_if_locks_are_tampered(self):
        # Defence in depth on top of strict 2PL: a committed member appearing in
        # a previously read interval without a compatible lock must fail commit
        # rather than publish an unserializable result.
        self.start('T')
        self.read('T', 'ghost', 0, 5)
        self.conn.execute("INSERT INTO positions VALUES ('ghost', 2, 'phantom', 0, NULL, NULL)")
        self.conn.execute("INSERT INTO position_revisions VALUES "
                          "('ghost', 2, 1, 'T', NULL, 'phantom', 'insert')")
        refused = self.call('finish', tx='T', owner='T')
        self.assertEqual(refused['status'], 'predicate_violation')
        # Refusal is not a settlement: the transaction and its locks survive.
        self.assertEqual(self.conn.execute(
            "SELECT state FROM transactions WHERE tx='T'").fetchone()[0], 'active')
        self.assertEqual(self.conn.execute(
            "SELECT count(*) FROM range_holds WHERE tx='T'").fetchone()[0], 1)


class RangeBoundaryContract(PredicateCase):
    def setUp(self):
        super().setUp()
        self.seed_committed(5, 'five')
        self.seed_committed(25, 'twenty-five')

    def seed_committed(self, position, value):
        tx = f'seed-{position}'
        self.start(tx)
        self.point(tx, 'bins', position, ticket=f'seed-p{position}')
        self.place(tx, 'bins', position, value)
        self.call('finish', tx=tx, owner=tx)

    def test_read_contains_only_committed_members_and_records_revisions(self):
        self.start('T')
        # Half-open [5,25) includes 5 but excludes the committed slot at 25.
        result = self.read('T', 'bins', 5, 25)
        self.assertEqual([m['position'] for m in result['members']], [5])
        self.assertEqual([m['version'] for m in result['members']], [1])
        recorded = self.conn.execute(
            "SELECT position, version FROM predicate_read_versions WHERE tx='T' ORDER BY position").fetchall()
        self.assertEqual([tuple(row) for row in recorded], [(5, 1)])
        # And [5,26) then sees both members without re-reading the revisions twice.
        wider = self.read('T', 'bins', 5, 26, ticket='T-read-wide')
        self.assertEqual([m['position'] for m in wider['members']], [5, 25])

    def test_half_open_boundary_hi_is_not_protected(self):
        self.begin_both()
        self.read('T', 'bins', 10, 20)
        # Positions 20 and 22 are outside [10,20): the predicate must not block
        # them.  This is the documented difference from whole-gap protection.
        for position, ticket in ((20, 'U-p20'), (22, 'U-p22')):
            granted = self.point('U', 'bins', position, ticket=ticket)
            self.assertEqual(granted['status'], 'lock_granted', position)
            self.call('withdraw', tx='U', owner='U', ticket=ticket)
        # Position 10 (lo) is inside and protected.
        self.assertEqual(self.point('U', 'bins', 10, ticket='U-p10')['status'], 'lock_waiting')

    def test_predicate_vs_predicate_and_namespace_isolation(self):
        self.begin_both()
        # Disjoint predicates coexist even inside one namespace.
        self.assertEqual(self.read('T', 'bins', 10, 20)['lock']['status'], 'lock_granted')
        self.assertEqual(self.read('U', 'bins', 20, 30, ticket='U-read-20-30')['lock']['status'],
                         'lock_granted')
        # Overlapping predicates: S vs S is compatible, X range upgrade conflicts.
        self.start('V')
        self.assertEqual(self.read('V', 'bins', 15, 25, ticket='V-read')['lock']['status'], 'lock_granted')
        upgrade = self.call('acquire_range', tx='V', owner='V', namespace='bins',
                            lo=15, hi=25, mode='X', ticket='V-up')
        self.assertEqual(upgrade['status'], 'lock_waiting')
        self.assertIn({'tx': 'T', 'basis': 'held'}, upgrade['blockers'])
        # Another namespace with the same coordinates never conflicts.
        self.start('W')
        foreign = self.point('W', 'other', 15, ticket='W-p15')
        self.assertEqual(foreign['status'], 'lock_granted')

    def test_range_width_is_bounded_and_bounds_are_validated(self):
        self.start('T')
        too_wide = self.read('T', 'bins', 0, 1_000_001, ticket='too-wide')
        self.assertEqual(too_wide['status'], 'range_too_wide')
        # A rejected read installs no predicate and leaves no wait behind.
        self.assertEqual(self.conn.execute('SELECT count(*) FROM range_holds').fetchone()[0], 0)
        self.assertEqual(self.call('acquire_range', tx='T', owner='T', namespace='bins',
                                   lo=5, hi=5, mode='S', ticket='empty')['status'], 'bad_range_bounds')
        self.assertEqual(self.read('T', 'bins', 0, 1_000_000, ticket='at-limit')['status'], 'range_read')

    def test_conservative_protection_is_released_at_settlement_not_held_forever(self):
        self.begin_both()
        self.read('T', 'bins', 10, 20)
        self.assertEqual(self.point('U', 'bins', 15, ticket='U-p15')['status'], 'lock_waiting')
        self.call('finish', tx='T', owner='T')
        # After settlement the interval is open again: a fresh writer succeeds
        # and the old wait has been granted rather than permanently refused.
        self.assertEqual(self.state('U-p15'), 'granted')
        self.assertEqual(self.place('U', 'bins', 15, 'now')['status'], 'position_staged')
        self.call('finish', tx='U', owner='U')
        self.start('later')
        self.assertEqual(self.point('later', 'bins', 15, ticket='later-p15')['status'],
                         'lock_granted')


class UpgradeCycleAndHandOff(PredicateCase):
    def test_shared_to_exclusive_upgrade_keeps_shared_lock_while_waiting(self):
        self.begin_both()
        self.point('T', 'bins', 15, mode='S', ticket='T-s15')
        self.point('U', 'bins', 15, mode='S', ticket='U-s15')
        upgrade_t = self.point('T', 'bins', 15, mode='X', ticket='T-up')
        self.assertEqual(upgrade_t['status'], 'lock_waiting')
        self.assertEqual(upgrade_t['blockers'], [{'tx': 'U', 'basis': 'held'}])
        # The original S protection is retained, not dropped during the wait.
        self.assertEqual(self.conn.execute(
            "SELECT mode FROM position_holds WHERE tx='T' AND position=15").fetchone()[0], 'S')

    def test_real_wait_cycle_and_withdraw_only_cancels_the_waiting_part(self):
        self.begin_both()
        self.point('T', 'bins', 15, mode='S', ticket='T-s15')
        self.point('U', 'bins', 15, mode='S', ticket='U-s15')
        self.point('T', 'bins', 15, mode='X', ticket='T-up')
        upgrade_u = self.point('U', 'bins', 15, mode='X', ticket='U-up')
        self.assertEqual(upgrade_u['status'], 'lock_waiting')
        graph = self.call('scan', scan='cycle')
        self.assertEqual(graph['cycles'], [['T', 'U']])

        # U withdraws only its upgrade request. Its S protection must remain a
        # real blocker, so T's upgrade keeps waiting and the cycle dissolves.
        withdrawn = self.call('withdraw', tx='U', owner='U', ticket='U-up')
        self.assertEqual(withdrawn['regranted'], [])
        self.assertEqual(self.conn.execute(
            "SELECT mode FROM position_holds WHERE tx='U' AND position=15").fetchone()[0], 'S')
        self.assertEqual(self.state('T-up'), 'waiting')
        self.assertEqual(self.call('scan', scan='after')['cycles'], [])
        # Once U settles and drops S, T's upgrade is granted for real.
        self.call('finish', tx='U', owner='U')
        self.assertEqual(self.state('T-up'), 'granted')
        self.audited()

    def test_range_protection_cycle_abort_hands_the_point_write_forward(self):
        # The requested topology: U holds an S predicate covering T's point,
        # T queues an X point write, and U's X upgrade queues behind T. The
        # deadlock resolver aborts the range holder; its released protection
        # must make the surviving point write actually progress.
        self.start('T', importance=8)
        self.start('U', importance=1)
        self.read('U', 'bins', 0, 100, ticket='U-range')
        point_write = self.point('T', 'bins', 15, ticket='T-p15')
        self.assertEqual(point_write['status'], 'lock_waiting')
        self.assertEqual(point_write['blockers'], [{'tx': 'U', 'basis': 'held'}])
        upgrade = self.call('acquire_range', tx='U', owner='U', namespace='bins',
                            lo=0, hi=100, mode='X', ticket='U-up')
        self.assertEqual(upgrade['status'], 'lock_waiting')
        self.assertEqual(upgrade['blockers'], [{'tx': 'T', 'basis': 'queue'}])
        self.assertEqual(self.call('scan', scan='g')['cycles'], [['T', 'U']])

        self.scope('lead', 'U')
        resolution = self.resolve('r', 'g', 'T', 'lead')
        self.assertEqual(resolution['victim'], 'U')
        # The exact formerly waiting point ticket is granted in the aftermath.
        self.assertEqual(resolution['regranted'],
                         [dict(ticket='T-p15', tx='T', namespace='bins', position=15, mode='X')])
        self.assertEqual(self.conn.execute(
            "SELECT mode FROM position_holds WHERE tx='T' AND position=15").fetchone()[0], 'X')
        self.assertEqual(self.conn.execute('SELECT count(*) FROM range_holds').fetchone()[0], 0)
        # Real forward progress: the point write stages and commits.
        self.assertEqual(self.place('T', 'bins', 15, 'delivered')['status'], 'position_staged')
        committed = self.call('finish', tx='T', owner='T')
        self.assertEqual(committed['published'],
                         [dict(namespace='bins', position=15, version=1,
                               value='delivered', op='insert')])
        self.audited()

    def test_blocking_edges_track_position_and_range_domains(self):
        self.begin_both()
        self.read('U', 'bins', 0, 100, ticket='U-range')
        self.point('T', 'bins', 15, ticket='T-p15')
        graph = self.call('scan', scan='g')
        self.assertEqual([(e['waiter'], e['blocker'], e['resource'], e['basis']) for e in graph['edges']],
                         [('T', 'U', 'pos:bins:15', 'held')])


class PositionedWritesUseTheSameProtocol(PredicateCase):
    def test_insert_move_and_delete_all_require_exclusive_point_locks(self):
        self.start('seed')
        self.point('seed', 'bins', 1, ticket='seed-p1')
        self.place('seed', 'bins', 1, 'original')
        self.call('finish', tx='seed', owner='seed')

        self.start('T')
        # No lock at all: every positioned mutation is refused at admission.
        self.assertEqual(self.place('T', 'bins', 9, 'x')['status'], 'exclusive_position_lock_required')
        self.assertEqual(self.call('remove_position', tx='T', owner='T',
                                   namespace='bins', position=1)['status'],
                         'exclusive_position_lock_required')
        self.assertEqual(self.call('move_position', tx='T', owner='T', namespace='bins',
                                   source=1, target=2, value='m')['status'],
                         'exclusive_position_lock_required')
        # A shared lock is never enough to mutate.
        self.point('T', 'bins', 1, mode='S', ticket='T-s1')
        self.assertEqual(self.call('remove_position', tx='T', owner='T',
                                   namespace='bins', position=1)['status'],
                         'exclusive_position_lock_required')

    def test_move_holds_both_edges_and_publishes_move_out_and_move_in(self):
        self.start('T')
        self.point('T', 'bins', 1, ticket='T-p1')
        self.place('T', 'bins', 1, 'original')
        self.point('T', 'bins', 3, ticket='T-p3')
        staged = self.call('move_position', tx='T', owner='T', namespace='bins',
                           source=1, target=3, value='relocated')
        self.assertEqual(staged['status'], 'position_staged')
        settled = self.call('finish', tx='T', owner='T')
        self.assertEqual([(p['position'], p['op']) for p in settled['published']],
                         [(1, 'move_out'), (3, 'move_in')])
        self.assertEqual([tuple(row) for row in self.conn.execute(
            'SELECT position, value FROM positions ORDER BY position')], [(3, 'relocated')])

    def test_unique_position_rejects_move_into_an_occupied_slot(self):
        self.start('T')
        for position in (1, 2):
            self.point('T', 'bins', position, ticket=f'T-p{position}')
        self.place('T', 'bins', 1, 'a')
        self.place('T', 'bins', 2, 'b')
        refused = self.call('move_position', tx='T', owner='T', namespace='bins',
                            source=1, target=2, value='collision')
        self.assertEqual(refused['status'], 'position_occupied')

    def test_own_intents_are_visible_inside_the_writing_transaction(self):
        self.start('T')
        self.point('T', 'bins', 12, ticket='T-p12')
        self.place('T', 'bins', 12, 'mine')
        view = self.read('T', 'bins', 10, 20, ticket='T-read')
        self.assertEqual([(m['position'], m['value'], m['own_intent']) for m in view['members']],
                         [(12, 'mine', True)])

    def test_abort_restores_a_slot_recreated_after_an_own_delete(self):
        self.start('seed')
        self.point('seed', 'bins', 5, ticket='seed-p5')
        self.place('seed', 'bins', 5, 'original')
        self.call('finish', tx='seed', owner='seed')
        self.start('T')
        self.point('T', 'bins', 5, ticket='T-p5')
        self.assertEqual(self.call('remove_position', tx='T', owner='T',
                                   namespace='bins', position=5)['status'], 'position_staged')
        self.assertEqual(self.place('T', 'bins', 5, 'replacement')['status'], 'position_staged')
        self.call('finish', tx='T', owner='T', commit=False)
        self.assertEqual([tuple(row) for row in self.conn.execute(
            'SELECT position, value, version, deleting_tx FROM positions')],
            [(5, 'original', 1, None)])

    def test_abort_restores_a_committed_slot_used_as_a_move_target_after_delete(self):
        self.start('seed1')
        self.point('seed1', 'bins', 1, ticket='seed1-p1')
        self.place('seed1', 'bins', 1, 'source-value')
        self.call('finish', tx='seed1', owner='seed1')
        self.start('seed2')
        self.point('seed2', 'bins', 2, ticket='seed2-p2')
        self.place('seed2', 'bins', 2, 'target-value')
        self.call('finish', tx='seed2', owner='seed2')
        self.start('T')
        for position in (1, 2):
            self.point('T', 'bins', position, ticket=f'T-p{position}')
        self.assertEqual(self.call('remove_position', tx='T', owner='T',
                                   namespace='bins', position=2)['status'], 'position_staged')
        self.assertEqual(self.call('move_position', tx='T', owner='T', namespace='bins',
                                   source=1, target=2, value='moved')['status'], 'position_staged')
        self.call('finish', tx='T', owner='T', commit=False)
        self.assertEqual([tuple(row) for row in self.conn.execute(
            'SELECT position, value, version FROM positions ORDER BY position')],
            [(1, 'source-value', 1), (2, 'target-value', 1)])
        self.audited()


class PlainLocksAndReadOnlyAudit(PredicateCase):
    def test_original_resource_locks_remain_byte_compatible(self):
        # The pre-predicate flow from test_contracts keeps its exact receipts.
        self.call('resource', resource='x', value='v')
        for tx in 'abc':
            self.start(tx)
        self.assertEqual(self.req('a', 'x')['status'], 'lock_granted')
        shared = self.req('b', 'x', 'S')
        self.assertEqual(shared['status'], 'lock_waiting')
        writer = self.req('c', 'x')
        self.assertEqual(writer['blockers'],
                         [{'tx': 'a', 'basis': 'held'}, {'tx': 'b', 'basis': 'queue'}])
        finish = self.call('finish', tx='a', owner='a')
        self.assertEqual([r['tx'] for r in finish['regranted']], ['b'])
        b_finish = self.call('finish', tx='b', owner='b')
        self.assertEqual([r['tx'] for r in b_finish['regranted']], ['c'])
        self.assertEqual(self.state('c-x-X'), 'granted')
        self.call('finish', tx='c', owner='c')

    def test_mixed_plain_and_positioned_workload_replays_identically(self):
        self.call('resource', resource='ledger', value='open')
        self.start('T')
        self.req('T', 'ledger')
        self.call('write', tx='T', owner='T', resource='ledger', value='closed')
        self.point('T', 'bins', 4, ticket='T-p4')
        self.place('T', 'bins', 4, 'slotted')
        self.read('T', 'bins', 0, 10, ticket='T-read')
        self.call('finish', tx='T', owner='T')
        self.audited()

    def test_snapshot_and_audit_open_positioned_state_read_only(self):
        self.start('T')
        self.point('T', 'bins', 8, ticket='T-p8')
        self.place('T', 'bins', 8, 'kept')
        self.read('T', 'bins', 0, 10, ticket='T-read')
        self.call('finish', tx='T', owner='T')
        before = self.path.read_bytes()
        with closing(connect(self.path, readonly=True)) as conn:
            report = audit(conn)
        self.assertTrue(report['verified'], report)
        self.assertEqual(report['replayed_commands'], self.calls)
        self.assertEqual(self.path.read_bytes(), before)
        # The audit projection knows every new durable table.
        with closing(connect(self.path, readonly=True)) as conn:
            positions = [tuple(row) for row in conn.execute(
                'SELECT namespace, position, value, version FROM positions')]
        self.assertEqual(positions, [('bins', 8, 'kept', 1)])
