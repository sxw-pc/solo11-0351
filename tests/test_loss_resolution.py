from .support import LockCase


class LossResolution(LockCase):
    def weigh(self, resource, weight):
        return self.call('weigh', resource=resource, weight=weight)

    def plan(self, resolution='rp', scan='g', focus='hub', principal='lead'):
        return self.call('resolve_group', resolution=resolution, scan=scan, focus=focus, principal=principal)

    def shared_hub(self, tag='', guarded_hub=False):
        """Two cycles sharing one transaction: hub<->low1 and hub<->low2.

        Aborting the hub loses 9 (staged write on r1 weighted 9); aborting each
        low loses 5. Repeated least-importance greedy spends 10, the bounded
        whole-component plan spends 9.
        """
        hub, low1, low2 = 'hub' + tag, 'low1' + tag, 'low2' + tag
        r1, r2, w1, w2 = 'r1' + tag, 'r2' + tag, 'w1' + tag, 'w2' + tag
        for resource in (r1, r2, w1, w2):
            self.call('resource', resource=resource, value='initial-' + resource)
        self.start(hub, 9, guarded_hub)
        self.start(low1, 5)
        self.start(low2, 5)
        self.req(hub, r1)
        self.req(low1, r2, 'S')
        self.req(low1, w1)
        self.req(low2, r2, 'S')
        self.req(low2, w2)
        self.call('write', tx=hub, owner=hub, resource=r1, value='hub-r1')
        self.call('write', tx=low1, owner=low1, resource=w1, value='low1-w1')
        self.call('write', tx=low2, owner=low2, resource=w2, value='low2-w2')
        self.weigh(r1, 9)
        self.weigh(w1, 5)
        self.weigh(w2, 5)
        self.req(low1, r1)
        self.req(low2, r1)
        self.req(hub, r2)
        return hub, low1, low2, r1, r2, w1, w2

    def test_shared_victim_plan_beats_repeated_greedy(self):
        hub, low1, low2, r1, r2, w1, w2 = self.shared_hub()
        self.assertEqual(self.call('scan', scan='g')['cycles'], [[hub, low1, low2]])
        for tx in (hub, low1, low2):
            self.scope('lead', tx)
        decision = self.plan()
        self.assertEqual(decision['status'], 'component_cleared')
        self.assertEqual(decision['victims'], [{'tx': hub, 'loss': 9}])
        self.assertEqual(decision['quoted_loss'], 9)
        self.assertEqual(decision['executed'], [hub])
        self.assertEqual(decision['remaining'], [])
        # The abort really transferred r1 to the oldest queued waiter.
        self.assertEqual([row['tx'] for row in decision['regranted']], [low1])
        self.assertEqual(self.rows(f"SELECT tx, mode FROM held_locks WHERE resource='{r1}'"), [(low1, 'X')])
        # The younger queue member still waits behind the transferred holder.
        self.assertEqual(self.rows(f"SELECT tx, state FROM lock_requests WHERE resource='{r1}' AND state='waiting'"),
                         [(low2, 'waiting')])
        # The survivor publishes its own revisions with the transferred lock.
        self.call('write', tx=low1, owner=low1, resource=r1, value='low1-r1')
        done = self.call('finish', tx=low1, owner=low1)
        self.assertEqual(done['published'], [dict(resource=r1, version=1, value='low1-r1'),
                                             dict(resource=w1, version=1, value='low1-w1')])
        self.assertEqual([row['tx'] for row in done['regranted']], [low2])
        self.call('write', tx=low2, owner=low2, resource=r1, value='low2-r1')
        self.assertEqual(self.call('finish', tx=low2, owner=low2)['published'],
                         [dict(resource=r1, version=2, value='low2-r1'),
                          dict(resource=w2, version=1, value='low2-w2')])
        self.assertEqual(self.rows(f"SELECT state FROM transactions WHERE tx='{hub}'"), [('aborted',)])
        self.audited()

    def test_repeated_greedy_resolution_loses_more(self):
        hub, low1, low2, r1, r2, w1, w2 = self.shared_hub()
        self.call('scan', scan='g')
        for tx in (hub, low1, low2):
            self.scope('lead', tx)
        first = self.resolve('greedy-1', focus=hub)
        self.assertEqual(first['victim'], low2)
        self.assertEqual(self.call('scan', scan='g2')['cycles'], [[hub, low1]])
        second = self.resolve('greedy-2', scan='g2', focus=hub)
        self.assertEqual(second['victim'], low1)
        # Greedy aborted both lows (loss 5 + 5 = 10) and spared the 9-loss hub.
        self.assertEqual(self.rows("SELECT tx FROM transactions WHERE state='aborted' ORDER BY tx"),
                         [(low1,), (low2,)])
        self.assertEqual(self.rows(f"SELECT state FROM transactions WHERE tx='{hub}'"), [('active',)])
        self.audited()

    def test_evaluation_and_execution_use_real_queue_transfers(self):
        for resource in ('r1', 'r3'):
            self.call('resource', resource=resource, value='initial-' + resource)
        self.start('vic', 4)
        self.start('sur', 6)
        self.start('out')
        self.req('vic', 'r1')
        self.req('sur', 'r3')
        self.call('write', tx='vic', owner='vic', resource='r1', value='vic-r1')
        self.call('write', tx='sur', owner='sur', resource='r3', value='sur-r3')
        self.weigh('r1', 4)
        self.weigh('r3', 6)
        self.req('sur', 'r1')
        self.req('out', 'r1')
        self.req('vic', 'r3')
        self.assertEqual(self.call('scan', scan='g')['cycles'], [['sur', 'vic']])
        self.scope('lead', 'vic')
        self.scope('lead', 'sur')
        decision = self.plan(resolution='rp', focus='vic')
        # Cheapest clearing victim is vic (loss 4 < 6); its death really grants sur's wait.
        self.assertEqual(decision['victims'], [{'tx': 'vic', 'loss': 4}])
        self.assertEqual([row['tx'] for row in decision['regranted']], ['sur'])
        self.assertEqual(self.rows("SELECT tx, mode FROM held_locks WHERE resource='r1'"), [('sur', 'X')])
        # The outsider is not promoted ahead of the older queue member.
        self.assertEqual(self.rows("SELECT state FROM lock_requests WHERE tx='out'"), [('waiting',)])
        # The grant receipt names the resolution as its cause.
        self.assertEqual(self.rows("SELECT state, cause FROM lock_transitions WHERE ticket='sur-r1-X' ORDER BY number"),
                         [('waiting', 'acquire'), ('granted', 'resolution:rp')])
        # The survivor stages and commits its own revision on the transferred resource.
        self.call('write', tx='sur', owner='sur', resource='r1', value='sur-r1')
        done = self.call('finish', tx='sur', owner='sur')
        self.assertEqual(done['published'], [dict(resource='r1', version=1, value='sur-r1'),
                                             dict(resource='r3', version=1, value='sur-r3')])
        self.assertEqual([row['tx'] for row in done['regranted']], ['out'])
        self.audited()

    def test_guard_scope_changes_the_optimal_plan(self):
        hub, low1, low2, r1, r2, w1, w2 = self.shared_hub(guarded_hub=True)
        self.call('scan', scan='ga')
        for tx in (hub, low1, low2):
            self.scope('lead', tx)
        first = self.plan('plan-a', scan='ga')
        # The guarded hub is off limits, so the plan must sacrifice both lows for 10.
        self.assertEqual(first['status'], 'plan_step_executed')
        self.assertEqual(first['victims'], [{'tx': low2, 'loss': 5}, {'tx': low1, 'loss': 5}])
        self.assertEqual(first['quoted_loss'], 10)
        self.assertEqual(first['executed'], [low2])
        # Trial aborts from planning left no residue on the survivors.
        self.assertEqual(self.rows(f"SELECT state FROM lock_requests WHERE tx='{low1}' AND resource='{r1}'"),
                         [('waiting',)])
        second = self.plan('plan-a', scan='ga')
        self.assertEqual(second['status'], 'component_cleared')
        self.assertEqual(second['executed'], [low2, low1])
        # The guarded survivor really received its queued lock during the second abort.
        self.assertEqual([row['tx'] for row in second['regranted']], [hub])
        self.assertEqual(self.rows(f"SELECT state FROM transactions WHERE tx='{hub}'"), [('active',)])
        # With the guarded capability the same shape costs 9 instead of 10.
        hub_b, low1_b, low2_b, r1_b, r2_b, w1_b, w2_b = self.shared_hub(tag='b', guarded_hub=True)
        self.call('scan', scan='gb')
        self.scope('lead', hub_b, allow_guarded=True)
        self.scope('lead', low1_b)
        self.scope('lead', low2_b)
        decision = self.plan('plan-b', scan='gb', focus=hub_b)
        self.assertEqual(decision['status'], 'component_cleared')
        self.assertEqual(decision['victims'], [{'tx': hub_b, 'loss': 9}])
        self.assertEqual(decision['quoted_loss'], 9)
        self.audited()

    def test_revocation_after_first_step_halts_without_undoing_it(self):
        hub, low1, low2, r1, r2, w1, w2 = self.shared_hub(guarded_hub=True)
        self.start('next')
        self.req('next', w2)
        self.call('scan', scan='g')
        for tx in (hub, low1, low2):
            self.scope('lead', tx)
        first = self.plan('rp')
        self.assertEqual(first['status'], 'plan_step_executed')
        self.assertEqual(first['executed'], [low2])
        # The first step's queue transfer is already durable.
        self.assertEqual([row['tx'] for row in first['regranted']], ['next'])
        # Revoke the second victim's team grant before its step runs.
        self.scope('lead', low1, enabled=False)
        halted = self.plan('rp')
        self.assertEqual(halted['status'], 'plan_halted_unauthorized')
        self.assertEqual(halted['executed'], [low2])
        self.assertEqual(halted['remaining'], [low1])
        self.assertEqual([row['tx'] for row in halted['regranted']], ['next'])
        # The completed step is not rolled back: low2 stays aborted and next keeps w2.
        self.assertEqual(self.rows(f"SELECT tx, state FROM transactions WHERE tx IN ('{hub}','{low1}','{low2}') ORDER BY tx"),
                         [(hub, 'active'), (low1, 'active'), (low2, 'aborted')])
        self.assertEqual(self.rows(f"SELECT tx FROM held_locks WHERE resource='{w2}'"), [('next',)])
        # The recorded terminal outcome is stable under the same resolution id.
        self.assertEqual(self.plan('rp')['status'], 'plan_halted_unauthorized')
        # The leftover cycle is still real and still unresolved.
        self.assertEqual(self.call('scan', scan='after')['cycles'], [[hub, low1]])
        self.audited()

    def test_cost_change_after_first_step_invalidates_the_quote(self):
        hub, low1, low2, r1, r2, w1, w2 = self.shared_hub(guarded_hub=True)
        self.call('scan', scan='g')
        for tx in (hub, low1, low2):
            self.scope('lead', tx)
        first = self.plan('rp')
        self.assertEqual(first['executed'], [low2])
        self.weigh(w1, 7)
        halted = self.plan('rp')
        self.assertEqual(halted['status'], 'plan_halted_quote_stale')
        self.assertEqual(halted['executed'], [low2])
        self.assertEqual(self.rows(f"SELECT state FROM transactions WHERE tx='{low1}'"), [('active',)])
        self.audited()

    def test_oversized_component_and_missing_authority_are_refused_cleanly(self):
        txs = [f't{i}' for i in range(13)]
        for i in range(13):
            self.call('resource', resource=f'ring{i}', value='v')
        for tx in txs:
            self.start(tx)
        for i, tx in enumerate(txs):
            self.req(tx, f'ring{i}')
        for i, tx in enumerate(txs):
            self.req(tx, f'ring{(i + 1) % 13}')
        scan = self.call('scan', scan='ring')
        self.assertEqual(len(scan['cycles']), 1)
        self.assertEqual(len(scan['cycles'][0]), 13)
        self.scope('lead', 't0')
        too_big = self.plan('too-big', scan='ring', focus='t0')
        self.assertEqual(too_big['status'], 'component_too_large')
        self.assertEqual(len(too_big['component']), 13)
        # Business is untouched: all locks held, all waits pending, everyone active.
        self.assertEqual(self.rows('SELECT count(*) FROM held_locks'), [(13,)])
        self.assertEqual(self.rows("SELECT count(*) FROM lock_requests WHERE state='waiting'"), [(13,)])
        self.assertEqual(self.rows("SELECT count(*) FROM transactions WHERE state<>'active'"), [(0,)])
        # A small component without any grant is likewise refused without victims.
        self.two_way()
        self.assertEqual(self.plan('no-auth', focus='a')['status'], 'no_authorized_plan')
        self.assertEqual(self.rows("SELECT count(*) FROM transactions WHERE state<>'active'"), [(0,)])
        # A stale scan and an unknown scan change nothing either.
        self.call('withdraw', tx='b', owner='b', ticket='b-x-X')
        self.assertEqual(self.plan('stale', focus='a')['status'], 'stale_wait_graph')
        self.assertEqual(self.plan('unknown', scan='nope', focus='a')['status'], 'unknown_graph_scan')
        self.assertEqual(self.rows("SELECT count(*) FROM transactions WHERE state='aborted'"), [(0,)])
        self.audited()
