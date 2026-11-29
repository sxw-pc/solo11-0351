"""External block allocation, generational reclaim receipts and recovery.

Covers the four required result groups:

1. rollback after a real external allocation forms a recoverable reclaim
   responsibility instead of treating the local abort as a free slot;
2. a helper process killed between the two SQLite files (external reclaim
   durable, local completion missing) is reconciled on reopen;
3. slot reuse under a new generation is immune to the old generation's receipt;
4. after recovery a successor transaction really allocates and publishes.
"""
from contextlib import closing

from lockorder.blocks import BlockProcessKilled, attach_block_adapter
from lockorder.evidence import audit
from lockorder.service import submit
from lockorder.store import connect, initialize
from lockorder.wire import Rejected

from .support import LockCase


class ExternalBlockReclaim(LockCase):
    def setUp(self):
        super().setUp()
        self.block_path = self.temp / 'blocks.sqlite'
        self.blocks = attach_block_adapter(self.conn, self.block_path)
        self.calls = 0

    def call(self, operation, **args):
        self.calls += 1
        return submit(self.conn, f'call-{self.calls}', operation, args)

    def fresh(self):
        """Reopen both files the way a replacement helper process would."""
        conn = connect(self.path)
        initialize(conn)
        adapter = attach_block_adapter(conn, self.block_path)
        return conn, adapter

    def block_rows(self, sql, conn=None):
        target = conn or self.conn
        return [tuple(row) for row in target.execute(sql)]

    def slot_state(self, adapter=None):
        target = adapter or self.blocks
        return [(row['slot'], row['generation'], row['state'], row['owner_tx'])
                for row in target.conn.execute('SELECT * FROM block_slots ORDER BY slot')]

    def start_holder(self, tx, resource='bucket'):
        self.call('resource', resource=resource, value='empty')
        self.call('begin', tx=tx, owner=tx, team='team-' + tx, importance=1)
        self.call('acquire', tx=tx, owner=tx, resource=resource, mode='X',
                  ticket=f'{tx}-{resource}-X')
        allocated = self.call('block_allocate', tx=tx, owner=tx)
        self.call('write', tx=tx, owner=tx, resource=resource, value=f'data-{tx}')
        return allocated

    # Group 1: allocated-then-rollback under both disposal orders.
    def test_abort_after_allocation_creates_recoverable_debt_and_frees_slot_under_reclaim_first(self):
        self.call('block_open', capacity=1)
        allocated = self.start_holder('t')
        self.assertEqual(allocated['status'], 'block_allocated')
        self.assertEqual(allocated['slot'], 0)
        self.assertEqual(allocated['generation'], 1)
        self.assertEqual(self.slot_state(), [(0, 1, 'occupied', 't')])
        # Capacity is exhausted while the original generation owns the slot.
        self.call('begin', tx='u', owner='u', team='team-u', importance=1)
        self.assertEqual(self.call('block_allocate', tx='u', owner='u')['status'],
                         'block_capacity_exhausted')
        aborted = self.call('finish', tx='t', owner='t', commit=False)
        self.assertEqual(aborted['status'], 'transaction_aborted')
        # The external reclaim really happened and was recorded as a debt.
        self.assertEqual(aborted['block']['reclaims'][0]['status'], 'physical_reclaim')
        self.assertEqual(self.slot_state(), [(0, 2, 'free', None)])
        debts = self.block_rows(
            "SELECT tx,slot,generation,state,physical,cause FROM block_reclaim_debts")
        self.assertEqual(debts, [('t', 0, 1, 'done', 1, 'owner:t')])
        # Repeated recovery is idempotent and invents no second physical reclaim.
        again = self.call('block_recover')
        self.assertEqual((again['settled'], again['adopted'], again['blocked']), ([], [], []))
        events = self.block_rows(
            'SELECT slot,generation,physical FROM reclaim_events', self.blocks.conn)
        self.assertEqual(events, [(0, 1, 1)])
        self.audited()

    def test_retain_debt_releases_locks_but_keeps_slot_unusable_until_recovery(self):
        self.call('block_open', capacity=1)
        allocated = self.start_holder('t')
        receipt = allocated['alloc_receipt']
        # With the allocator unreachable, retain_debt releases the victim's
        # locks while keeping the still-occupied slot as a local reclaim debt.
        self.call('block_gateway', available=False)
        aborted = self.call('finish', tx='t', owner='t', commit=False, block_mode='retain_debt')
        self.assertEqual(aborted['status'], 'transaction_aborted')
        # Locks moved immediately...
        self.assertEqual(self.block_rows('SELECT tx FROM held_locks'), [])
        # ...but the external slot is still occupied behind a pending debt.
        self.assertEqual(self.slot_state(), [(0, 1, 'occupied', 't')])
        self.assertEqual(self.block_rows(
            "SELECT state,physical FROM block_reclaim_debts"), [('pending', 0)])
        self.call('block_gateway', available=True)
        self.call('begin', tx='u', owner='u', team='team-u')
        self.call('acquire', tx='u', owner='u', resource='bucket', mode='X',
                  ticket='u-bucket-X')
        # U owns the lock now, but the block allocator still refuses it.
        self.assertEqual(self.call('block_allocate', tx='u', owner='u')['status'],
                         'block_capacity_exhausted')
        recovered = self.call('block_recover')
        self.assertEqual(recovered['settled'][0]['outcome'], 'physical_reclaim')
        self.assertEqual(self.slot_state(), [(0, 2, 'free', None)])
        # The late delivery of the original receipt after completion changes nothing.
        late = self.call('block_reclaim_present', alloc_receipt=receipt)
        self.assertEqual(late['status'], 'already_reclaimed')
        self.assertEqual(late['physical'], 0)
        self.audited()

    # Group 2: interruption between the two SQLite files.
    def test_helper_killed_after_external_reclaim_is_reconciled_on_reopen(self):
        self.call('block_open', capacity=1)
        allocated = self.start_holder('t')
        receipt = allocated['alloc_receipt']
        self.call('resource', resource='other', value='empty')
        self.call('begin', tx='u', owner='u', team='team-u', importance=1)
        self.call('acquire', tx='u', owner='u', resource='other', mode='X',
                  ticket='u-other-X')
        self.call('acquire', tx='t', owner='t', resource='other', mode='X',
                  ticket='t-other-X')
        self.call('acquire', tx='u', owner='u', resource='bucket', mode='X',
                  ticket='u-bucket-X')
        self.assertEqual(self.call('scan', scan='g')['cycles'], [['t', 'u']])
        self.call('authorize', principal='lead', team='team-t')
        # A replacement process drives the resolution; arm the simulated crash
        # after the adapter's physical reclaim commits.
        conn2, adapter2 = self.fresh()
        adapter2.arm_kill()
        with self.assertRaises(BlockProcessKilled):
            submit(conn2, 'kill-resolve', 'resolve',
                   dict(resolution='kill', scan='g', focus='t', principal='lead',
                        block_mode='reclaim_first'))
        # Adapter file: reclaim generation 1 is durable, slot free at generation 2.
        self.assertEqual(self.slot_state(adapter2), [(0, 2, 'free', None)])
        # Catalog file: the local transaction never recorded completion.
        self.assertEqual([tuple(row) for row in conn2.execute(
            "SELECT state FROM transactions WHERE tx='t'")], [('active',)])
        self.assertEqual([tuple(row) for row in conn2.execute(
            "SELECT state FROM block_holds")], [('held',)])
        self.assertEqual([tuple(row) for row in conn2.execute(
            'SELECT count(*) FROM block_reclaim_debts')], [(0,)])
        # The killed command was not journaled.
        self.assertEqual([tuple(row) for row in conn2.execute(
            "SELECT count(*) FROM command_journal WHERE operation='resolve'")], [(0,)])
        adapter2.close()
        conn2.close()

        # Reopen both files: recovery recognizes the original generation was
        # reclaimed externally and adopts the responsibility locally.
        conn3, adapter3 = self.fresh()
        recovered = submit(conn3, 'recover-1', 'block_recover', {})
        self.assertEqual(recovered['adopted'],
                         [dict(hold_id=allocated['hold_id'], tx='t', slot=0, generation=1)])
        self.assertEqual(recovered['settled'], [])
        self.assertEqual([tuple(row) for row in conn3.execute(
            "SELECT state,physical,cause FROM block_reclaim_debts")],
                         [('done', 0, 'reconcile:orphan')])
        self.assertEqual([tuple(row) for row in conn3.execute(
            "SELECT state FROM transactions WHERE tx='t'")], [('aborted',)])
        # The victim's locks were released when the orphan was adopted.
        self.assertEqual([tuple(row) for row in conn3.execute(
            "SELECT DISTINCT tx FROM held_locks ORDER BY tx")], [('u',)])
        # The adapter's own truth is unchanged: no fabricated second reclaim.
        self.assertEqual([tuple(row) for row in adapter3.conn.execute(
            'SELECT slot,generation,physical FROM reclaim_events')], [(0, 1, 1)])
        # Repeated reopen/recovery is a no-op.
        again = submit(conn3, 'recover-2', 'block_recover', {})
        self.assertEqual((again['settled'], again['adopted']), ([], []))
        adapter3.close()
        conn3.close()

        # Group 3 lives inside this same timeline: U's new allocation must be
        # generation 2, and T's old receipt cannot harm it. The adapter already
        # holds generation 1's physical reclaim event, so a redelivery is an
        # idempotent already_reclaimed that touches nothing.
        conn4, adapter4 = self.fresh()
        u_alloc = submit(conn4, 'u-alloc', 'block_allocate', dict(tx='u', owner='u'))
        self.assertEqual(u_alloc['status'], 'block_allocated')
        self.assertEqual((u_alloc['slot'], u_alloc['generation']), (0, 2))
        self.assertNotEqual(u_alloc['alloc_receipt'], receipt)
        late = submit(conn4, 'late-receipt', 'block_reclaim_present',
                      dict(alloc_receipt=receipt))
        self.assertEqual(late['status'], 'already_reclaimed')
        self.assertEqual(late['physical'], 0)
        # U still holds the slot; the old receipt did not free it.
        self.assertEqual(self.slot_state(adapter4), [(0, 2, 'occupied', 'u')])

        # Group 4: successor really publishes against the new generation.
        submit(conn4, 'u-write', 'write',
               dict(tx='u', owner='u', resource='bucket', value='data-u'))
        submit(conn4, 'u-pub', 'block_publish',
               dict(tx='u', owner='u', resource='bucket'))
        committed = submit(conn4, 'u-finish', 'finish',
                           dict(tx='u', owner='u', commit=True))
        self.assertEqual(committed['status'], 'transaction_committed')
        self.assertEqual([tuple(row) for row in conn4.execute(
            'SELECT resource,version,value FROM resources ORDER BY resource')],
                         [('bucket', 1, 'data-u'), ('other', 0, 'empty')])
        self.assertEqual([tuple(row) for row in conn4.execute(
            'SELECT tx,slot,generation FROM block_publications')], [('u', 0, 2)])
        # Commit reclaims under the same contract; the slot frees at generation 3.
        self.assertEqual(self.slot_state(adapter4), [(0, 3, 'free', None)])
        adapter4.close()
        conn4.close()

    def test_deadlock_resolve_retain_debt_keeps_slot_when_allocator_unavailable(self):
        self.call('block_open', capacity=1)
        self.start_holder('t')
        self.call('resource', resource='other', value='empty')
        self.call('begin', tx='u', owner='u', team='team-u', importance=1)
        self.call('acquire', tx='u', owner='u', resource='other', mode='X',
                  ticket='u-other-X')
        self.call('acquire', tx='t', owner='t', resource='other', mode='X',
                  ticket='t-other-X')
        self.call('acquire', tx='u', owner='u', resource='bucket', mode='X',
                  ticket='u-bucket-X')
        self.call('scan', scan='g')
        self.call('authorize', principal='lead', team='team-t')
        # Allocator outage: retain_debt still lets the victim's locks move.
        self.call('block_gateway', available=False)
        decision = self.call('resolve', resolution='r', scan='g', focus='t',
                             principal='lead', block_mode='retain_debt')
        self.assertEqual(decision['status'], 'victim_aborted')
        self.assertEqual(decision['victim'], 't')
        self.assertEqual(self.slot_state(), [(0, 1, 'occupied', 't')])
        self.assertEqual(self.block_rows(
            "SELECT state,physical FROM block_reclaim_debts"), [('pending', 0)])
        # U got the victim's lock but still cannot allocate the occupied slot.
        self.assertEqual([row[0] for row in self.block_rows(
            "SELECT tx FROM held_locks WHERE resource='bucket'")], ['u'])
        self.assertEqual(self.call('block_allocate', tx='u', owner='u')['status'],
                         'block_gateway_unavailable')
        # Recovery while the gateway is down reports the blocked debt.
        blocked = self.call('block_recover')
        self.assertEqual(blocked['blocked'][0]['reason'], 'block_gateway_unavailable')
        # Gateway restored: the same debt is physically settled once.
        self.call('block_gateway', available=True)
        recovered = self.call('block_recover')
        self.assertEqual(recovered['settled'][0]['outcome'], 'physical_reclaim')
        self.assertEqual(self.slot_state(), [(0, 2, 'free', None)])
        self.audited()

    def test_reclaim_first_refuses_while_gateway_down_and_never_drops_local_intent(self):
        self.call('block_open', capacity=1)
        self.start_holder('t')
        self.call('block_gateway', available=False)
        rejected = self.call('finish', tx='t', owner='t', commit=False,
                             block_mode='reclaim_first')
        self.assertEqual(rejected['status'], 'block_gateway_unavailable')
        # Nothing local was discarded: the transaction, intent and hold survive.
        self.assertEqual(self.block_rows(
            "SELECT state FROM transactions"), [('active',)])
        self.assertEqual(self.block_rows(
            "SELECT state FROM write_intents"), [('staged',)])
        self.assertEqual(self.block_rows(
            "SELECT state FROM block_holds"), [('held',)])
        self.assertEqual(self.block_rows(
            "SELECT count(*) FROM block_reclaim_debts"), [(0,)])
        self.assertEqual(self.slot_state(), [(0, 1, 'occupied', 't')])
        # An independent command on another transaction still settles normally.
        self.call('resource', resource='solo', value='v')
        self.call('begin', tx='w', owner='w', team='team-w')
        self.call('acquire', tx='w', owner='w', resource='solo', mode='X',
                  ticket='w-solo-X')
        self.call('write', tx='w', owner='w', resource='solo', value='done')
        self.assertEqual(self.call('finish', tx='w', owner='w')['status'],
                         'transaction_committed')
        # Restore the gateway and complete the blocked rollback.
        self.call('block_gateway', available=True)
        self.assertEqual(self.call('finish', tx='t', owner='t', commit=False)['status'],
                         'transaction_aborted')
        self.assertEqual(self.slot_state(), [(0, 2, 'free', None)])
        self.audited()

    def test_external_failure_cannot_roll_back_another_independent_command(self):
        self.call('block_open', capacity=1)
        self.start_holder('t')
        # Take the allocator down, then leave a pending reclaim debt.
        self.call('block_gateway', available=False)
        self.assertEqual(
            self.call('finish', tx='t', owner='t', commit=False, block_mode='retain_debt')['status'],
            'transaction_aborted')
        failed = self.call('block_recover')
        self.assertEqual(failed['blocked'][0]['reason'], 'block_gateway_unavailable')
        # The journal still carries the failed command...
        self.assertEqual(self.block_rows(
            "SELECT count(*) FROM command_journal WHERE operation='block_recover'"), [(1,)])
        # ...and an unrelated, already-succeeded command remains untouched.
        self.call('resource', resource='solo', value='v')
        self.call('begin', tx='w', owner='w', team='team-w')
        self.call('acquire', tx='w', owner='w', resource='solo', mode='X',
                  ticket='w-solo-X')
        self.call('write', tx='w', owner='w', resource='solo', value='v')
        committed = self.call('finish', tx='w', owner='w')
        self.assertEqual(committed['published'],
                         [dict(resource='solo', version=1, value='v')])
        self.assertEqual(self.block_rows(
            "SELECT resource,revision,tx FROM committed_writes"), [('solo', 1, 'w')])
        self.call('block_gateway', available=True)
        self.audited()

    def test_publish_requires_live_generation_and_rejects_duplicate_allocation(self):
        self.call('block_open', capacity=1)
        self.start_holder('t')
        # One transaction cannot hold two blocks.
        self.assertEqual(self.call('block_allocate', tx='t', owner='t')['status'],
                         'block_already_held')
        # A transaction without a block cannot stage a block publication.
        self.call('resource', resource='plain', value='v')
        self.call('begin', tx='w', owner='w', team='team-w')
        self.call('acquire', tx='w', owner='w', resource='plain', mode='X',
                  ticket='w-plain-X')
        self.assertEqual(
            self.call('block_publish', tx='w', owner='w', resource='plain')['status'],
            'block_hold_required')
        # Reclaim t's slot so the only capacity becomes available again.
        self.call('finish', tx='t', owner='t', commit=False)
        # A block publication must ride a staged write: with the block-publish
        # intent staged but no write staged, commit is refused before any
        # resource revision is materialized.
        self.call('begin', tx='v', owner='v', team='team-v')
        self.call('resource', resource='lonely', value='v')
        self.call('acquire', tx='v', owner='v', resource='lonely', mode='X',
                  ticket='v-lonely-X')
        v_alloc = self.call('block_allocate', tx='v', owner='v')
        self.assertEqual(v_alloc['status'], 'block_allocated')
        self.call('block_publish', tx='v', owner='v', resource='lonely')
        rejected = self.call('finish', tx='v', owner='v', commit=True)
        self.assertEqual(rejected['status'], 'block_publish_without_write')
        # The rejection is atomic: no resource revision was materialized and v
        # stays active, so it can recover by staging the missing write.
        self.assertEqual(self.block_rows("SELECT version FROM resources WHERE resource='lonely'"),
                         [(0,)])
        self.assertEqual(self.block_rows("SELECT state FROM transactions WHERE tx='v'"),
                         [('active',)])
        # Stage the write and complete the commit normally.
        self.call('write', tx='v', owner='v', resource='lonely', value='filled')
        done = self.call('finish', tx='v', owner='v', commit=True)
        self.assertEqual(done['block']['reclaims'][0]['slot'], v_alloc['slot'])
        self.assertEqual(self.block_rows(
            'SELECT slot,generation FROM block_publications'),
                         [(v_alloc['slot'], v_alloc['generation'])])
        self.audited()

    def test_unknown_receipt_is_refused_and_block_commands_require_adapter(self):
        self.call('block_open', capacity=1)
        self.assertEqual(
            self.call('block_reclaim_present', alloc_receipt='nope1234')['status'],
            'unknown_block_receipt')
        with closing(connect(self.path)) as bare:
            initialize(bare)
            # No adapter attached to this connection: block commands are refused
            # before any business validation runs.
            result = submit(bare, 'no-adapter', 'block_recover', {})
            self.assertEqual(result['status'], 'block_adapter_not_attached')

    def test_full_block_lifecycle_audit_detects_tampering_of_block_tables(self):
        self.call('block_open', capacity=1)
        self.call('block_gateway', available=True)
        self.start_holder('t')
        self.call('block_publish', tx='t', owner='t', resource='bucket')
        self.call('finish', tx='t', owner='t', commit=True)
        self.call('block_recover')
        self.assertTrue(audit(self.conn)['verified'])
        import sqlite3
        for table in ('block_holds', 'block_reclaim_debts', 'block_publications',
                      'block_registry', 'block_gate'):
            with self.subTest(table=table):
                probe = self.temp / (table + '.sqlite')
                with closing(sqlite3.connect(probe)) as database:
                    self.conn.backup(database)
                    database.execute(f'DELETE FROM "{table}"')
                    database.commit()
                with closing(connect(probe)) as tampered:
                    self.assertFalse(audit(tampered)['verified'])

    def test_retain_debt_with_live_gateway_reclaims_but_still_orders_locks_first(self):
        self.call('block_open', capacity=1)
        self.start_holder('t')
        # Gateway up: retain_debt still releases the locks, and the debt is
        # born done because the physical reclaim succeeded in the same command.
        out = self.call('finish', tx='t', owner='t', commit=False, block_mode='retain_debt')
        self.assertEqual(out['block']['retain_debt'], True)
        self.assertEqual(self.block_rows('SELECT tx FROM held_locks'), [])
        self.assertEqual(self.block_rows(
            "SELECT state,physical FROM block_reclaim_debts"), [('done', 1)])
        self.assertEqual(self.slot_state(), [(0, 2, 'free', None)])
        # Recovery has nothing left to settle.
        self.assertEqual(self.call('block_recover')['settled'], [])
        self.audited()

    def test_stale_receipt_against_reused_slot_never_frees_later_generation(self):
        self.call('block_open', capacity=1)
        first = self.start_holder('t')
        # Generation 1 is reclaimed normally; the slot is free at generation 2.
        self.call('finish', tx='t', owner='t', commit=False)
        self.assertEqual(self.slot_state(), [(0, 2, 'free', None)])
        # A successor allocates generation 2 and occupies the only slot.
        self.call('begin', tx='u', owner='u', team='team-u')
        second = self.call('block_allocate', tx='u', owner='u')
        self.assertEqual((second['slot'], second['generation']), (0, 2))
        # Drop generation 1's reclaim event to model a genuinely late in-flight
        # receipt: the slot is now on a later generation with no shortcut event.
        self.blocks.conn.execute('DELETE FROM reclaim_events WHERE slot=0 AND generation=1')
        self.blocks.conn.commit()
        stale = self.call('block_reclaim_present', alloc_receipt=first['alloc_receipt'])
        self.assertEqual(stale['status'], 'stale_receipt')
        self.assertEqual(stale['physical'], 0)
        self.assertEqual(stale['current_generation'], 2)
        # The later generation is untouched: U still owns the occupied slot,
        # and no fabricated physical reclaim event was written.
        self.assertEqual(self.slot_state(), [(0, 2, 'occupied', 'u')])
        self.assertEqual(self.block_rows(
            'SELECT slot,generation,physical FROM reclaim_events', self.blocks.conn), [])
        # The legitimate generation-2 reclaim still works exactly once.
        done = self.call('block_reclaim_present', alloc_receipt=second['alloc_receipt'])
        self.assertEqual(done['status'], 'physical_reclaim')
        self.assertEqual(done['physical'], 1)
        self.assertEqual(self.slot_state(), [(0, 3, 'free', None)])
        duplicate = self.call('block_reclaim_present', alloc_receipt=second['alloc_receipt'])
        self.assertEqual(duplicate['status'], 'already_reclaimed')
        self.assertEqual(duplicate['physical'], 0)
        self.assertEqual(self.block_rows(
            'SELECT count(*) FROM reclaim_events', self.blocks.conn), [(1,)])

    def test_recovery_repeated_after_restart_never_double_reclaims(self):
        self.call('block_open', capacity=1)
        allocated = self.start_holder('t')
        # retain_debt leaves a pending debt across a simulated process restart.
        self.call('block_gateway', available=False)
        self.call('finish', tx='t', owner='t', commit=False, block_mode='retain_debt')
        self.call('block_gateway', available=True)
        conn2, adapter2 = self.fresh()
        first = submit(conn2, 'r1', 'block_recover', {})
        self.assertEqual(first['settled'][0]['outcome'], 'physical_reclaim')
        second = submit(conn2, 'r2', 'block_recover', {})
        self.assertEqual(second['settled'], [])
        # Exactly one physical event exists for generation 1.
        self.assertEqual([tuple(row) for row in adapter2.conn.execute(
            'SELECT slot,generation,physical FROM reclaim_events')],
                         [(0, allocated['generation'], 1)])
        # A successor reuses the slot under generation 2, then its own debt
        # settles independently without touching generation 1's records.
        submit(conn2, 'u-begin', 'begin',
               dict(tx='u', owner='u', team='team-u', importance=1))
        u = submit(conn2, 'u-alloc', 'block_allocate', dict(tx='u', owner='u'))
        self.assertEqual((u['slot'], u['generation']), (0, 2))
        # Generation 1's single physical event is untouched by the new holder.
        self.assertEqual([tuple(row) for row in adapter2.conn.execute(
            'SELECT slot,generation,physical FROM reclaim_events ORDER BY generation')],
                         [(0, allocated['generation'], 1)])
        # Reclaiming generation 2 adds a distinct event and never double counts.
        u_reclaim = submit(conn2, 'u-reclaim', 'block_reclaim_present',
                           dict(alloc_receipt=u['alloc_receipt']))
        self.assertEqual(u_reclaim['status'], 'physical_reclaim')
        self.assertEqual([tuple(row) for row in adapter2.conn.execute(
            'SELECT slot,generation,physical FROM reclaim_events ORDER BY generation')],
                         [(0, 1, 1), (0, 2, 1)])
        adapter2.close()
        conn2.close()
