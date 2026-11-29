from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier
import sqlite3
import unittest

from lockorder.evidence import audit
from lockorder.service import submit
from lockorder.store import connect

from .support import LockCase


class JointTicket(LockCase):
    def joint(self, tx, members, ticket=None):
        return self.call('joint_acquire', tx=tx, owner=tx, ticket=ticket or tx + '-J',
                         request=[dict(resource=resource, mode=mode) for resource, mode in members])

    def held(self, tx):
        return self.rows(f"SELECT resource,mode FROM held_locks WHERE tx='{tx}' ORDER BY resource")

    def test_complete_delivery_waits_for_every_member(self):
        for resource in ('a', 'b'):
            self.call('resource', resource=resource, value='initial-' + resource)
        self.start('u')
        self.start('t')
        self.req('u', 'a')
        waiting = self.joint('t', [('a', 'X'), ('b', 'X')])
        # b is free, but the ticket is indivisible: nothing is exposed while a is blocked.
        self.assertEqual(waiting['status'], 'joint_waiting')
        self.assertEqual(waiting['delivered'], [])
        self.assertEqual(self.held('t'), [])
        view = self.call('joint_status', tx='t', owner='t', ticket='t-J')
        self.assertEqual(view['status'], 'joint_waiting')
        self.assertEqual(view['delivered'], [])
        self.assertEqual(view['blockers'], [dict(resource='a', tx='u', basis='held')])
        self.assertEqual(self.call('write', tx='t', owner='t', resource='b', value='early')['status'],
                         'transaction_waiting')
        delivered = self.call('finish', tx='u', owner='u')
        self.assertEqual([item['status'] for item in delivered['regranted']], ['joint_granted'])
        self.assertEqual(self.held('t'), [('a', 'X'), ('b', 'X')])
        granted = self.call('joint_status', tx='t', owner='t', ticket='t-J')
        self.assertEqual(granted['status'], 'joint_granted')
        self.assertEqual(granted['delivered'], ['a', 'b'])
        self.call('write', tx='t', owner='t', resource='b', value='written')
        self.assertEqual(self.call('finish', tx='t', owner='t')['published'],
                         [dict(resource='b', version=1, value='written')])
        self.audited()

    def test_withdraw_joint_upgrade_keeps_prior_shared_lock_and_leaves_no_ghost(self):
        for resource in ('a', 'b'):
            self.call('resource', resource=resource, value='initial-' + resource)
        self.start('t')
        self.start('u')
        self.req('t', 'a', 'S')
        self.req('u', 'b', 'X')
        waiting = self.joint('t', [('a', 'X'), ('b', 'X')])
        self.assertEqual(waiting['status'], 'joint_waiting')
        # The upgrade to a exclusive is blocked by its own shared hold and b by u: still no half set.
        self.assertEqual(self.held('t'), [('a', 'S')])
        self.assertEqual(self.call('write', tx='t', owner='t', resource='a', value='denied')['status'],
                         'transaction_waiting')
        withdrawn = self.call('joint_withdraw', tx='t', owner='t', ticket='t-J')
        self.assertEqual(withdrawn['status'], 'joint_withdrawn')
        self.assertEqual(withdrawn['prior_locks_kept'], ['a'])
        # Only the new request disappears; the earlier shared lock is untouched.
        self.assertEqual(self.held('t'), [('a', 'S')])
        self.assertEqual(self.rows("SELECT ticket FROM lock_requests WHERE tx='t' AND state='waiting'"), [])
        self.assertEqual(self.call('joint_status', tx='t', owner='t', ticket='t-J')['status'],
                         'joint_withdrawn')
        self.call('finish', tx='u', owner='u')
        # No ghost queue entry from the withdrawn ticket remains to block the next reader.
        self.start('v')
        self.assertEqual(self.req('v', 'b', 'S')['status'], 'lock_granted')
        self.audited()

    def test_joint_queue_position_is_committed_for_free_peer(self):
        for resource in ('a', 'c'):
            self.call('resource', resource=resource, value='initial-' + resource)
        self.start('u')
        self.start('t')
        self.start('v')
        self.req('u', 'a')
        waiting = self.joint('t', [('a', 'X'), ('c', 'X')])
        self.assertEqual(waiting['status'], 'joint_waiting')
        self.assertEqual(self.held('t'), [])
        # This implementation registers every member at admission: v must queue behind t's c.
        behind = self.req('v', 'c')
        self.assertEqual(behind['status'], 'lock_waiting')
        self.assertEqual(behind['blockers'], [dict(tx='t', basis='queue')])
        self.call('finish', tx='u', owner='u')
        self.assertEqual(self.held('t'), [('a', 'X'), ('c', 'X')])
        self.assertEqual(self.req('v', 'c', ticket='v-c-again')['status'], 'transaction_already_waiting')
        self.call('finish', tx='t', owner='t')
        self.assertEqual(self.rows("SELECT tx FROM held_locks WHERE resource='c'"), [('v',)])
        self.audited()

    def test_joint_cycle_is_detected_and_victim_retransfers_whole_set(self):
        for resource in ('a', 'b'):
            self.call('resource', resource=resource, value='initial-' + resource)
        self.start('t', 5)
        self.start('u', 1)
        self.req('t', 'a', 'S')
        self.req('u', 'b', 'X')
        self.call('write', tx='u', owner='u', resource='b', value='discarded')
        self.joint('t', [('a', 'X'), ('b', 'X')])
        # u waits on t's shared a while holding b; t's joint ticket waits on b.
        self.req('u', 'a')
        captured = self.call('scan', scan='g')
        self.assertEqual(captured['cycles'], [['t', 'u']])
        self.assertEqual([(edge['waiter'], edge['blocker'], edge['resource'])
                          for edge in captured['edges'] if edge['waiter'] == 't'],
                         [('t', 'u', 'b')])
        self.scope('lead', 't')
        self.scope('lead', 'u')
        decision = self.resolve(focus='t')
        self.assertEqual(decision['victim'], 'u')
        # The survivor's whole ticket is granted, including b that the victim freed.
        self.assertEqual(self.held('t'), [('a', 'X'), ('b', 'X')])
        self.assertEqual(self.call('joint_status', tx='t', owner='t', ticket='t-J')['delivered'], ['a', 'b'])
        self.assertEqual(self.rows("SELECT tx,state FROM write_intents ORDER BY tx"),
                         [('u', 'discarded')])
        self.call('write', tx='t', owner='t', resource='b', value='after-cycle')
        self.call('write', tx='t', owner='t', resource='a', value='upgraded')
        self.assertEqual(self.call('finish', tx='t', owner='t')['published'], [
            dict(resource='a', version=1, value='upgraded'),
            dict(resource='b', version=1, value='after-cycle')])
        self.audited()

    def test_two_connections_race_for_one_joint_position_and_readonly_audit(self):
        for resource in ('a', 'b'):
            self.call('resource', resource=resource, value='initial-' + resource)
        self.start('u')
        self.start('t')
        self.req('u', 'a')
        barrier = Barrier(2)

        def attempt(identity):
            with closing(connect(self.path)) as conn:
                barrier.wait(5)
                return submit(conn, identity, 'joint_acquire', dict(
                    tx='t', owner='t', ticket=identity,
                    request=[dict(resource='a', mode='X'), dict(resource='b', mode='X')]))

        with ThreadPoolExecutor(max_workers=2) as pool:
            outcomes = sorted((result['status'] for result in pool.map(attempt, ('left', 'right'))))
        self.calls += 2
        # The same fixed set identity cannot claim two positions; the second sender is refused.
        self.assertEqual(outcomes, ['joint_already_used', 'joint_waiting'])
        self.assertEqual(self.rows('SELECT state FROM joint_tickets'), [('waiting',)])
        winner = self.rows('SELECT joint FROM joint_tickets')[0][0]
        self.assertIn(winner, ('left', 'right'))
        self.assertEqual(self.rows('SELECT ticket FROM lock_requests ORDER BY ticket'),
                         [(winner + '.a',), (winner + '.b',), ('u-a-X',)])
        before = self.path.read_bytes()
        with closing(connect(self.path, readonly=True)) as conn:
            self.assertTrue(audit(conn)['verified'])
            with self.assertRaises(sqlite3.OperationalError):
                conn.execute('DELETE FROM joint_tickets')
        self.assertEqual(self.path.read_bytes(), before)
        self.call('finish', tx='u', owner='u')
        self.assertEqual(self.held('t'), [('a', 'X'), ('b', 'X')])
        self.call('write', tx='t', owner='t', resource='a', value='raced')
        self.assertEqual(self.call('finish', tx='t', owner='t')['published'],
                         [dict(resource='a', version=1, value='raced')])
        self.audited()


class JointIdentity(LockCase):
    def test_set_identity_is_order_independent_and_rejects_bad_members(self):
        for resource in ('a', 'b'):
            self.call('resource', resource=resource, value='v-' + resource)
        self.start('t')
        self.start('u')
        self.req('u', 'a')
        first = self.call('joint_acquire', tx='t', owner='t', ticket='one',
                          request=[dict(resource='a', mode='X'), dict(resource='b', mode='X')])
        replay = self.call('joint_acquire', tx='t', owner='t', ticket='one',
                           request=[dict(resource='b', mode='X'), dict(resource='a', mode='X')])
        self.assertEqual(first['identity'], replay['identity'])
        self.assertEqual(replay['status'], 'joint_waiting')
        self.assertEqual(self.rows('SELECT joint,state FROM joint_tickets'), [('one', 'waiting')])
        self.assertEqual(self.rows('SELECT ticket,state FROM lock_requests ORDER BY sequence'),
                         [('u-a-X', 'granted'), ('one.a', 'waiting'), ('one.b', 'waiting')])
        for bad in ([dict(resource='a', mode='X'), dict(resource='a', mode='S')],
                    [dict(resource='a', mode='Z'), dict(resource='b', mode='X')],
                    [dict(resource='a', mode='X')]):
            with self.subTest(bad=bad):
                self.assertEqual(self.call('joint_acquire', tx='t', owner='t', ticket='bad',
                                           request=bad)['status'], 'duplicate_member' if len(bad) == 2 and
                                 bad[0]['resource'] == bad[1]['resource'] else
                                 ('invalid_lock_mode' if bad[0]['mode'] == 'Z' else 'invalid_joint_request'))
        self.assertEqual(self.rows("SELECT ticket FROM lock_requests WHERE ticket LIKE 'bad%'"), [])
        self.call('joint_withdraw', tx='t', owner='t', ticket='one')
        self.assertEqual(self.rows("SELECT ticket,state FROM lock_requests WHERE ticket LIKE 'one.%' ORDER BY ticket"),
                         [('one.a', 'withdrawn'), ('one.b', 'withdrawn')])
        # A withdrawn set leaves no ghost: the peer is immediately available to another transaction.
        self.assertEqual(self.call('acquire', tx='u', owner='u', resource='b', mode='S',
                                   ticket='u-b-S')['status'], 'lock_granted')
        # A withdrawn set can be requested again under a fresh ticket without resurrecting old rows.
        again = self.call('joint_acquire', tx='t', owner='t', ticket='two',
                          request=[dict(resource='a', mode='X'), dict(resource='b', mode='X')])
        self.assertEqual(again['status'], 'joint_waiting')
        self.assertEqual(self.rows("SELECT joint,state FROM joint_tickets ORDER BY sequence"),
                         [('one', 'withdrawn'), ('two', 'waiting')])
        self.audited()


if __name__ == '__main__':
    unittest.main()
