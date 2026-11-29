from contextlib import closing

from lockorder.evidence import audit
from lockorder.service import submit
from lockorder.store import connect

from .support import LockCase


class LeaseCase(LockCase):
    """Shared fixtures for coordination-clock lease scenarios."""

    def keeper(self, principal='keeper', role='advance', enabled=True):
        return self.call('authorize_clock', principal=principal, role=role, enabled=enabled)

    def leasehold(self, tx='T', term=5):
        self.call('begin', tx=tx, owner=tx, team='team-' + tx, lease_term=term)

    def held(self, tx, resource):
        return self.rows(f"SELECT lease_term, lease_deadline, lease_generation FROM held_locks "
                         f"WHERE tx='{tx}' AND resource='{resource}'")

    def state(self, tx):
        return tuple(self.conn.execute('SELECT state, lease_state FROM transactions WHERE tx=?', (tx,)).fetchone())


class Boundary(LeaseCase):
    def test_lease_boundary_fences_writes_and_publication_before_any_event(self):
        self.call('resource', resource='a', value='a0')
        self.leasehold('T', 5)
        self.keeper()
        self.req('T', 'a')
        self.call('write', tx='T', owner='T', resource='a', value='staged')
        # Advance exactly to the deadline; no reap has run yet.
        self.assertEqual(self.call('tick', through=5, principal='keeper')['now'], 5)
        self.assertEqual(self.call('write', tx='T', owner='T', resource='a', value='too-late')['status'],
                         'lease_expired')
        self.assertEqual(self.call('finish', tx='T', owner='T')['status'], 'lease_expired')
        self.assertEqual(self.call('finish', tx='T', owner='T', commit=False)['status'], 'lease_expired')
        self.assertEqual(self.rows('SELECT value, version FROM resources'), [('a0', 0)])
        self.assertEqual(self.rows("SELECT state FROM write_intents"), [('staged',)])
        self.audited()

    def test_clock_is_monotonic_and_only_granted_principals_may_advance(self):
        self.call('resource', resource='a', value='a0')
        self.leasehold('T', 3)
        self.req('T', 'a')
        self.assertEqual(self.call('tick', through=1, principal='keeper')['status'], 'unauthorized_advance')
        self.keeper()
        self.assertEqual(self.call('tick', through=4, principal='keeper')['now'], 4)
        self.assertEqual(self.call('tick', through=2, principal='keeper')['status'], 'clock_regression')
        self.keeper(enabled=False)
        self.assertEqual(self.call('tick', through=9, principal='keeper')['status'], 'unauthorized_advance')
        # Revocation cannot rewind what already elapsed.
        self.assertEqual(self.rows('SELECT now FROM lease_clock'), [(4,)])
        self.assertNotEqual(self.call('reap', tx='T', event='e', principal='keeper',
                                      disposition='rollback')['status'], 'lease_expired')
        self.audited()

    def test_term_less_transaction_is_untouched_by_clock(self):
        self.call('resource', resource='a', value='a0')
        self.start('plain')
        self.keeper()
        self.req('plain', 'a')
        self.call('write', tx='plain', owner='plain', resource='a', value='plain-value')
        self.call('tick', through=10 ** 6, principal='keeper')
        self.call('finish', tx='plain', owner='plain')
        self.assertEqual(self.rows('SELECT value, version FROM resources'), [('plain-value', 1)])
        self.assertEqual(self.rows('SELECT lease_state FROM transactions'), [(None,)])
        self.audited()

    def test_fenced_waiter_is_never_granted_a_lock(self):
        self.call('resource', resource='a', value='a0')
        self.call('resource', resource='b', value='b0')
        self.leasehold('T', 5)
        self.start('H')
        self.start('U')
        self.req('H', 'b')
        self.req('T', 'a')
        self.assertEqual(self.req('T', 'b')['status'], 'lock_waiting')
        self.assertEqual(self.req('U', 'a')['status'], 'lock_waiting')
        self.call('write', tx='T', owner='T', resource='a', value='a-T')
        self.keeper()
        self.call('tick', through=5, principal='keeper')
        # T is expired but still holds a.  H releasing b must not grant b to T:
        # a drained request for a fenced transaction stays waiting.
        self.assertEqual(self.call('finish', tx='H', owner='H')['regranted'], [])
        self.assertEqual(self.rows("SELECT ticket, state FROM lock_requests "
                                   "WHERE ticket IN ('T-b-X','U-a-X') ORDER BY ticket"),
                         [('T-b-X', 'waiting'), ('U-a-X', 'waiting')])
        # The expiry event cancels T's wait, releases a and hands it to U.
        outcome = self.call('reap', tx='T', event='gone', principal='keeper', disposition='rollback')
        self.assertEqual([grant['tx'] for grant in outcome['regranted']], ['U'])
        self.assertEqual(self.rows("SELECT state FROM lock_requests WHERE ticket='T-b-X'"), [('cancelled',)])
        self.call('write', tx='U', owner='U', resource='a', value='a-U')
        self.assertEqual(self.call('finish', tx='U', owner='U')['published'],
                         [dict(resource='a', version=1, value='a-U')])
        self.assertEqual(self.rows('SELECT value, version FROM resources ORDER BY resource'),
                         [('a-U', 1), ('b0', 0)])
        self.audited()


class Recovery(LeaseCase):
    def test_lost_holder_staged_values_are_discarded_and_queue_moves(self):
        self.call('resource', resource='a', value='a0')
        self.call('resource', resource='b', value='b0')
        self.leasehold('T', 5)
        self.start('U')
        self.req('T', 'a')
        self.req('T', 'b')
        self.call('write', tx='T', owner='T', resource='a', value='a-T')
        self.call('write', tx='T', owner='T', resource='b', value='b-T')
        self.assertEqual(self.req('U', 'a')['status'], 'lock_waiting')
        self.keeper()
        self.assertEqual(self.call('tick', through=5, principal='keeper')['now'], 5)
        outcome = self.call('reap', tx='T', event='lost', principal='keeper', disposition='rollback')
        self.assertEqual(outcome['status'], 'lease_expired')
        self.assertEqual(outcome['released'], ['a', 'b'])
        self.assertEqual([grant['tx'] for grant in outcome['regranted']], ['U'])
        self.assertEqual(self.state('T'), ('aborted', 'expired'))
        self.assertEqual(self.rows("SELECT state FROM write_intents WHERE tx='T'"),
                         [('discarded',), ('discarded',)])
        self.assertEqual(self.rows('SELECT value, version FROM resources ORDER BY resource'),
                         [('a0', 0), ('b0', 0)])
        self.call('write', tx='U', owner='U', resource='a', value='a-U')
        self.assertEqual(self.call('finish', tx='U', owner='U')['published'],
                         [dict(resource='a', version=1, value='a-U')])
        self.audited()

    def test_quarantine_keeps_successor_waiting_until_explicit_confirmation(self):
        self.call('resource', resource='a', value='a0')
        self.call('resource', resource='b', value='b0')
        self.call('begin', tx='T', owner='T', team='team-T', lease_term=30)
        self.start('U')
        self.req('T', 'a')
        self.call('write', tx='T', owner='T', resource='a', value='a-T')
        # A per-acquire shorter term on b makes only that one lock expire.
        self.req('T', 'b', lease_term=3)
        self.assertEqual(self.req('U', 'a')['status'], 'lock_waiting')
        self.keeper()
        self.keeper('warden', 'confirm')
        # b (deadline 3) has lapsed while a (deadline 30) is still live.
        self.call('tick', through=5, principal='keeper')
        self.assertEqual(self.call('finish', tx='T', owner='T')['status'], 'lease_expired')
        outcome = self.call('reap', tx='T', event='held', principal='keeper', disposition='quarantine')
        self.assertEqual(outcome['status'], 'lease_quarantined')
        self.assertEqual(outcome['isolated'], ['a', 'b'])
        self.assertEqual(outcome['regranted'], [])
        # Still fenced: U cannot write and the queue has not moved.
        self.assertEqual(self.call('write', tx='T', owner='T', resource='a', value='late')['status'],
                         'lease_expired')
        self.assertEqual(self.rows("SELECT state FROM lock_requests WHERE tx='U'"), [('waiting',)])
        self.assertEqual(self.call('confirm', event='held', principal='keeper')['status'],
                         'unauthorized_confirm')
        self.assertEqual(self.call('confirm', event='held', principal='warden')['regranted'][0]['tx'], 'U')
        self.assertEqual(self.call('confirm', event='held', principal='warden')['status'],
                         'lease_already_confirmed')
        self.assertEqual(self.rows("SELECT state FROM lock_isolations ORDER BY key"),
                         [('released',), ('released',)])
        self.assertEqual(self.state('T'), ('aborted', 'released'))
        self.assertEqual(self.call('write', tx='T', owner='T', resource='a', value='late')['status'],
                         'transaction_terminal')
        self.audited()

    def test_partial_expiry_blocks_the_whole_commit(self):
        self.call('resource', resource='a', value='a0')
        self.call('resource', resource='b', value='b0')
        self.call('begin', tx='T', owner='T', team='team-T', lease_term=50)
        self.req('T', 'a')
        self.req('T', 'b', lease_term=2)
        self.call('write', tx='T', owner='T', resource='a', value='a-T')
        self.call('write', tx='T', owner='T', resource='b', value='b-T')
        self.keeper()
        # b expires but a is still live; the commit must not go through.
        self.call('tick', through=2, principal='keeper')
        self.assertEqual(self.call('finish', tx='T', owner='T')['status'], 'lease_expired')
        self.assertEqual(self.rows('SELECT value, version FROM resources ORDER BY resource'),
                         [('a0', 0), ('b0', 0)])
        self.assertEqual(self.rows("SELECT state FROM write_intents ORDER BY resource"),
                         [('staged',), ('staged',)])
        self.assertEqual(self.state('T'), ('active', None))
        self.audited()

    def test_hold_and_wait_expiry_cancels_the_wait_and_moves_both_queues(self):
        for resource in 'abc':
            self.call('resource', resource=resource, value=resource + '0')
        self.leasehold('T', 5)
        for tx in ('H', 'X', 'Y'):
            self.start(tx)
        self.req('H', 'b')
        self.req('T', 'a')
        self.assertEqual(self.req('T', 'b')['status'], 'lock_waiting')
        self.assertEqual(self.req('X', 'b')['status'], 'lock_waiting')
        self.assertEqual(self.req('Y', 'a')['status'], 'lock_waiting')
        self.call('write', tx='T', owner='T', resource='a', value='a-T')
        self.keeper()
        self.keeper('warden', 'confirm')
        self.call('tick', through=5, principal='keeper')
        outcome = self.call('reap', tx='T', event='mix', principal='keeper', disposition='quarantine')
        self.assertEqual(outcome['status'], 'lease_quarantined')
        # T's own wait is cancelled; X still waits on H's live b, Y on isolation.
        self.assertEqual(self.rows("SELECT ticket, state FROM lock_requests ORDER BY ticket"),
                         [('H-b-X', 'granted'), ('T-a-X', 'granted'), ('T-b-X', 'cancelled'),
                          ('X-b-X', 'waiting'), ('Y-a-X', 'waiting')])
        confirmed = self.call('confirm', event='mix', principal='warden')
        self.assertEqual([grant['ticket'] for grant in confirmed['regranted']], ['Y-a-X'])
        self.call('write', tx='Y', owner='Y', resource='a', value='a-Y')
        self.assertEqual(self.call('finish', tx='Y', owner='Y')['published'],
                         [dict(resource='a', version=1, value='a-Y')])
        self.audited()


class RenewalAndExpiry(LeaseCase):
    def test_renew_before_boundary_moves_deadline_and_generation(self):
        self.call('resource', resource='a', value='a0')
        self.leasehold('T', 5)
        self.keeper()
        self.req('T', 'a')
        self.call('write', tx='T', owner='T', resource='a', value='a-T')
        self.call('tick', through=4, principal='keeper')
        renewed = self.call('renew', tx='T', owner='T', term=10)
        self.assertEqual(renewed['status'], 'lease_renewed')
        self.assertEqual(renewed['generation'], 2)
        self.assertEqual(renewed['deadline'], 14)
        self.assertEqual(self.held('T', 'a'), [(10, 14, 2)])
        self.call('tick', through=14, principal='keeper')
        self.assertEqual(self.call('renew', tx='T', owner='T')['status'], 'lease_expired')
        self.assertEqual(self.held('T', 'a'), [(10, 14, 2)])
        self.audited()

    def test_renewal_after_expiry_cannot_revive_the_generation(self):
        self.call('resource', resource='a', value='a0')
        self.leasehold('T', 5)
        self.keeper()
        self.req('T', 'a')
        self.call('write', tx='T', owner='T', resource='a', value='a-T')
        self.call('tick', through=5, principal='keeper')
        self.assertEqual(self.call('renew', tx='T', owner='T')['status'], 'lease_expired')
        self.call('reap', tx='T', event='gone', principal='keeper', disposition='quarantine')
        self.assertEqual(self.call('renew', tx='T', owner='T')['status'], 'lease_expired')
        # Confirm, then a post-confirmation heartbeat is still refused.
        self.keeper('warden', 'confirm')
        self.call('confirm', event='gone', principal='warden')
        self.assertEqual(self.call('renew', tx='T', owner='T')['status'], 'transaction_terminal')
        self.assertEqual(self.rows("SELECT state FROM write_intents WHERE tx='T'"), [('discarded',)])
        self.assertEqual(self.rows('SELECT value, version FROM resources'), [('a0', 0)])
        self.audited()

    def test_expiry_and_renewal_race_is_decided_by_the_persisted_clock(self):
        self.call('resource', resource='a', value='a0')
        self.leasehold('T', 5)
        self.keeper()
        self.keeper('warden', 'confirm')
        self.req('T', 'a')
        self.call('write', tx='T', owner='T', resource='a', value='a-T')
        # Renewal that wins before the boundary takes effect.
        self.call('tick', through=3, principal='keeper')
        self.assertEqual(self.call('renew', tx='T', owner='T', term=5)['generation'], 2)
        # Driving expiry at that same clock value is impossible: the renewal
        # already left the generation live.
        self.assertEqual(self.call('reap', tx='T', event='early', principal='keeper',
                                   disposition='rollback')['status'], 'lease_not_expired')
        # Both an expiry and a renewal arrive together at the renewed boundary.
        # Whichever serializes first decides; the clock, not arrival order, wins.
        expiry = ('reap', dict(tx='T', event='at-edge', principal='keeper',
                               disposition='quarantine', through=8))
        renewal = ('renew', dict(tx='T', owner='T', term=5))
        results = {'reap': self.call(expiry[0], **expiry[1]),
                   'renew': self.call(renewal[0], **renewal[1])}
        self.assertIn(results['reap']['status'], ('lease_quarantined', 'lease_expired'))
        self.assertIn(results['renew']['status'], ('lease_renewed', 'lease_expired', 'lease_expired'))
        if results['renew']['status'] == 'lease_renewed':
            # Renewal won the serialization; expiry must then observe a live
            # generation and refuse to fire against it.
            self.assertEqual(results['reap']['status'], 'lease_not_expired')
            self.call('tick', through=13, principal='keeper')
            self.assertEqual(self.call('reap', tx='T', event='at-edge', principal='keeper',
                                       disposition='quarantine')['status'], 'lease_quarantined')
        else:
            self.assertEqual(results['reap']['status'], 'lease_quarantined')
        self.assertEqual(self.call('confirm', event='at-edge', principal='warden')['status'],
                         'lease_confirmed')
        self.assertEqual(self.call('renew', tx='T', owner='T')['status'], 'transaction_terminal')
        self.assertEqual(self.call('write', tx='T', owner='T', resource='a', value='late')['status'],
                         'transaction_terminal')
        self.assertEqual(self.rows('SELECT value, version FROM resources'), [('a0', 0)])
        self.audited()

    def test_concurrent_renewal_and_expiry_across_connections(self):
        from concurrent.futures import ThreadPoolExecutor
        from threading import Barrier

        self.call('resource', resource='a', value='a0')
        self.leasehold('T', 5)
        self.keeper()
        self.keeper('warden', 'confirm')
        self.req('T', 'a')
        self.call('write', tx='T', owner='T', resource='a', value='a-T')
        self.call('tick', through=5, principal='keeper')
        before = self.calls
        barrier = Barrier(2)

        def race(request_id, operation, arguments):
            barrier.wait(5)
            with closing(connect(self.path)) as conn:
                return request_id, submit(conn, request_id, operation, arguments)

        jobs = [
            ('renew-race', 'renew', dict(tx='T', owner='T', term=9)),
            ('reap-race', 'reap', dict(tx='T', event='race', principal='keeper',
                                       disposition='rollback')),
        ]
        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = dict(future.result() for future in [pool.submit(race, *job) for job in jobs])
        self.calls += 2
        # The clock is already at the boundary, so the expiry fires and the
        # renewal is refused whichever order they serialize in; it can never
        # revive the spent generation.
        self.assertEqual(outcomes['reap-race']['status'], 'lease_expired')
        self.assertIn(outcomes['renew-race']['status'], ('lease_expired', 'transaction_terminal'))
        self.assertNotEqual(outcomes['renew-race'].get('generation'), 2)
        self.assertEqual(self.state('T'), ('aborted', 'expired'))
        self.assertEqual(self.rows('SELECT value, version FROM resources'), [('a0', 0)])
        with closing(connect(self.path, readonly=True)) as readonly:
            report = audit(readonly)
        self.assertTrue(report['verified'], report)
        self.assertEqual(report['replayed_commands'], self.calls)
        self.assertGreater(self.calls, before)


class LateWrites(LeaseCase):
    def _handoff(self, disposition):
        self.call('resource', resource='a', value='a0')
        self.call('resource', resource='b', value='b0')
        self.leasehold('T', 5)
        self.start('U')
        self.req('T', 'a')
        self.req('T', 'b')
        self.call('write', tx='T', owner='T', resource='a', value='a-T')
        self.call('write', tx='T', owner='T', resource='b', value='b-T')
        self.req('U', 'a')
        self.keeper()
        self.keeper('warden', 'confirm')
        self.call('tick', through=5, principal='keeper')
        outcome = self.call('reap', tx='T', event='handoff', principal='keeper', disposition=disposition)
        if disposition == 'quarantine':
            self.assertEqual(outcome['status'], 'lease_quarantined')
            self.assertEqual(self.call('confirm', event='handoff', principal='warden')['regranted'][0]['tx'], 'U')
        else:
            self.assertEqual([grant['tx'] for grant in outcome['regranted']], ['U'])
        self.call('write', tx='U', owner='U', resource='a', value='a-U')
        self.assertEqual(self.call('finish', tx='U', owner='U')['published'],
                         [dict(resource='a', version=1, value='a-U')])

    def _assert_no_late_revision(self, disposition):
        self._handoff(disposition)
        # Reconnected old holder replays heartbeat, write and finish.
        for operation, arguments in [
            ('renew', dict(tx='T', owner='T')),
            ('write', dict(tx='T', owner='T', resource='a', value='a-late')),
            ('write', dict(tx='T', owner='T', resource='b', value='b-late')),
            ('finish', dict(tx='T', owner='T')),
        ]:
            with self.subTest(disposition=disposition, operation=operation):
                self.assertIn(self.call(operation, **arguments)['status'],
                              ('lease_expired', 'transaction_terminal'))
        self.assertEqual(self.rows('SELECT resource, tx, revision FROM committed_writes ORDER BY resource'),
                         [('a', 'U', 1)])
        self.assertEqual(self.rows('SELECT value, version FROM resources ORDER BY resource'),
                         [('a-U', 1), ('b0', 0)])
        self.audited()

    def test_rollback_handoff_leaves_no_late_revision(self):
        self._assert_no_late_revision('rollback')

    def test_quarantine_handoff_leaves_no_late_revision(self):
        self._assert_no_late_revision('quarantine')

    def test_restart_between_boundary_and_reap_keeps_fence_and_clock(self):
        self.call('resource', resource='a', value='a0')
        self.leasehold('T', 5)
        self.start('U')
        self.req('T', 'a')
        self.call('write', tx='T', owner='T', resource='a', value='a-T')
        self.req('U', 'a')
        self.keeper()
        self.keeper('warden', 'confirm')
        self.call('tick', through=9, principal='keeper')
        # Reopen the same persisted database; the clock and deadlines survive.
        with closing(connect(self.path)) as reborn:
            self.conn = reborn
            self.assertEqual(self.rows('SELECT now FROM lease_clock'), [(9,)])
            self.assertEqual(self.call('write', tx='T', owner='T', resource='a', value='late')['status'],
                             'lease_expired')
            self.call('reap', tx='T', event='after-restart', principal='keeper', disposition='rollback')
            self.assertEqual(self.call('finish', tx='U', owner='U')['status'], 'transaction_committed')
        with closing(connect(self.path, readonly=True)) as readonly:
            self.assertTrue(audit(readonly)['verified'])


class Authority(LeaseCase):
    def test_advance_and_confirm_are_separately_granted_and_revocable(self):
        self.call('resource', resource='a', value='a0')
        self.leasehold('T', 4)
        self.req('T', 'a')
        self.call('write', tx='T', owner='T', resource='a', value='a-T')
        self.keeper('keeper', 'advance', True)
        self.keeper('warden', 'confirm', True)
        self.call('tick', through=4, principal='keeper')
        self.call('reap', tx='T', event='iso', principal='keeper', disposition='quarantine')
        self.keeper('warden', 'confirm', False)
        self.assertEqual(self.call('confirm', event='iso', principal='warden')['status'], 'unauthorized_confirm')
        self.assertEqual(self.rows("SELECT state FROM lock_isolations ORDER BY key"), [('isolated',)])
        self.keeper('warden', 'confirm', True)
        self.assertEqual(self.call('confirm', event='iso', principal='warden')['status'], 'lease_confirmed')
        self.assertEqual(self.rows('SELECT value, version FROM resources'), [('a0', 0)])
        self.audited()

    def test_revoking_advance_never_rewinds_the_clock(self):
        self.call('resource', resource='a', value='a0')
        self.leasehold('T', 10)
        self.keeper()
        self.req('T', 'a')
        self.call('tick', through=7, principal='keeper')
        self.keeper(enabled=False)
        result = self.call('tick', through=4, principal='keeper')
        self.assertEqual(result['status'], 'clock_regression')
        self.assertEqual(self.rows('SELECT now FROM lease_clock'), [(7,)])
        self.assertEqual(self.call('reap', tx='T', event='not-yet', principal='keeper',
                                   disposition='rollback')['status'], 'unauthorized_expiry')
        self.audited()

    def test_deadlock_resolution_still_ignores_lease_authority(self):
        # Ordinary deadlock handling and its independent grants keep working.
        self.two_way()
        self.scope('lead', 'b', True)
        self.assertEqual(self.resolve()['victim'], 'b')
        self.assertEqual(self.rows("SELECT tx FROM transactions WHERE state='aborted'"), [('b',)])
        self.audited()
